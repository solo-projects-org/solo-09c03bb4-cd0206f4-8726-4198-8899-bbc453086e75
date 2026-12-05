"""SQLite 持久化层。

每次核算只引用一份生效证据（evidence 表中 effective=1 的版本），
换报成功则原子地切换生效版本；换报冲突只登记尝试记录，不动生效证据。
"""
from __future__ import annotations

import json
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any

from .ranking import QuerySpec

SCHEMA = """
CREATE TABLE IF NOT EXISTS batches (
    batch_id        TEXT PRIMARY KEY,
    screen_size     INTEGER NOT NULL,
    branch_doc_ids  TEXT NOT NULL,
    all_docs        TEXT NOT NULL,
    created_at      REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS queries (
    batch_id   TEXT NOT NULL REFERENCES batches(batch_id),
    query_id   TEXT NOT NULL,
    position   INTEGER NOT NULL,
    candidates TEXT NOT NULL,
    PRIMARY KEY (batch_id, query_id)
);

CREATE TABLE IF NOT EXISTS evidence (
    batch_id     TEXT NOT NULL REFERENCES batches(batch_id),
    version      INTEGER NOT NULL,
    kind         TEXT NOT NULL CHECK (kind IN ('original', 'replacement')),
    intake_order TEXT,
    source       TEXT,
    note         TEXT,
    effective    INTEGER NOT NULL,
    created_at   REAL NOT NULL,
    PRIMARY KEY (batch_id, version)
);

CREATE TABLE IF NOT EXISTS computations (
    batch_id     TEXT NOT NULL REFERENCES batches(batch_id),
    evidence_v   INTEGER NOT NULL,
    bound        TEXT NOT NULL CHECK (bound IN ('min', 'max', 'exact')),
    hit_count    INTEGER NOT NULL,
    intake_order TEXT NOT NULL,
    per_query    TEXT NOT NULL,
    created_at   REAL NOT NULL,
    PRIMARY KEY (batch_id, evidence_v, bound)
);

CREATE TABLE IF NOT EXISTS replacement_attempts (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id    TEXT NOT NULL REFERENCES batches(batch_id),
    accepted    INTEGER NOT NULL,
    reason      TEXT,
    submitted_order TEXT,
    source      TEXT,
    note        TEXT,
    -- 成功换报关联的实际入库证据版号；旧库历史行迁移后为 NULL（未关联）
    evidence_version INTEGER,
    created_at  REAL NOT NULL
);

-- 旧成功记录（evidence_version IS NULL）的入库核对快照。
-- 按（入库顺序、来源、备注）归组，首次核对时写入，之后冻结：
-- 后续重报相同内容也不得改变旧组结论。
CREATE TABLE IF NOT EXISTS intake_reconciliation (
    batch_id        TEXT NOT NULL REFERENCES batches(batch_id),
    group_key       TEXT NOT NULL,
    record_count    INTEGER NOT NULL,
    status          TEXT NOT NULL CHECK (
                        status IN ('confirmed', 'pending', 'not_intaken')
                    ),
    matched_versions TEXT NOT NULL,
    intake_copies   INTEGER NOT NULL,
    source          TEXT,
    note            TEXT,
    created_at      REAL NOT NULL,
    PRIMARY KEY (batch_id, group_key)
);
"""


def connect(db_path: str | Path) -> sqlite3.Connection:
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    """建表并对旧 SQLite 卷做增量迁移（只增不改，保留原记录与字段）。"""
    conn.executescript(SCHEMA)
    existing_cols = {
        r["name"] for r in conn.execute("PRAGMA table_info(replacement_attempts)")
    }
    if "evidence_version" not in existing_cols:
        conn.execute(
            "ALTER TABLE replacement_attempts ADD COLUMN evidence_version INTEGER"
        )
    recon_cols = {
        r["name"] for r in conn.execute("PRAGMA table_info(intake_reconciliation)")
    }
    if recon_cols and "source" not in recon_cols:
        conn.execute("ALTER TABLE intake_reconciliation ADD COLUMN source TEXT")
    if recon_cols and "note" not in recon_cols:
        conn.execute("ALTER TABLE intake_reconciliation ADD COLUMN note TEXT")
    conn.commit()


# --------------------------------------------------------------------------- #
# 写入
# --------------------------------------------------------------------------- #
def insert_batch(
    conn: sqlite3.Connection,
    screen_size: int,
    branch_docs: frozenset[str],
    all_docs: list[str],
    queries: list[QuerySpec],
    min_result: dict,
    max_result: dict,
    per_query_min: dict[str, list[str]],
    per_query_max: dict[str, list[str]],
) -> str:
    """整批原始证据落库，并写入最小/最大两份核算（单个事务）。"""
    batch_id = uuid.uuid4().hex[:12]
    now = time.time()
    with conn:  # 事务：任何一步失败整体回滚
        conn.execute(
            "INSERT INTO batches VALUES (?, ?, ?, ?, ?)",
            (
                batch_id,
                screen_size,
                json.dumps(sorted(branch_docs), ensure_ascii=False),
                json.dumps(all_docs, ensure_ascii=False),
                now,
            ),
        )
        for pos, q in enumerate(queries):
            conn.execute(
                "INSERT INTO queries (batch_id, query_id, position, candidates) "
                "VALUES (?, ?, ?, ?)",
                (
                    batch_id,
                    q.query_id,
                    pos,
                    json.dumps([list(c) for c in q.candidates], ensure_ascii=False),
                ),
            )
        # 原始证据：未知全局顺序，intake_order 为 NULL，默认生效
        conn.execute(
            "INSERT INTO evidence (batch_id, version, kind, intake_order, source, "
            "note, effective, created_at) VALUES (?, 1, 'original', NULL, NULL, "
            "'原始检索证据：仅候选档号与整数分，同分顺序未知', 1, ?)",
            (batch_id, now),
        )
        _insert_computation(
            conn, batch_id, 1, "min", min_result, per_query_min, now
        )
        _insert_computation(
            conn, batch_id, 1, "max", max_result, per_query_max, now
        )
    return batch_id


def _insert_computation(conn, batch_id, evidence_v, bound, result, per_query, now):
    conn.execute(
        "INSERT INTO computations (batch_id, evidence_v, bound, hit_count, "
        "intake_order, per_query, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
        (
            batch_id,
            evidence_v,
            bound,
            result["hit_count"],
            json.dumps(result["intake_order"], ensure_ascii=False),
            json.dumps(per_query, ensure_ascii=False),
            now,
        ),
    )


def record_attempt(
    conn: sqlite3.Connection,
    batch_id: str,
    accepted: bool,
    reason: str | None,
    order: list[str] | None,
    source: str | None,
    note: str | None,
) -> None:
    conn.execute(
        "INSERT INTO replacement_attempts (batch_id, accepted, reason, "
        "submitted_order, source, note, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
        (
            batch_id,
            1 if accepted else 0,
            reason,
            json.dumps(order, ensure_ascii=False) if order is not None else None,
            source,
            note,
            time.time(),
        ),
    )
    conn.commit()


def apply_replacement(
    conn: sqlite3.Connection,
    batch_id: str,
    order: list[str],
    exact_count: int,
    per_query: dict[str, list[str]],
    source: str | None,
    note: str | None,
    attempt_reason: str,
) -> int:
    """换报成功：整笔单事务原子写入，返回 (尝试记录 id, 实际入库版号)。

    尝试记录（含实际 evidence_version）、证据版本切换、该版 exact 核算
    在同一事务内提交；任一步失败整体回滚，不会留下“声称成功却无证据”
    的尝试记录，调用方据此只能在提交成功后才向档案员返回成功。
    """
    now = time.time()
    with conn:  # 事务：任何一步失败整体回滚，不含任何中间 commit
        row = conn.execute(
            "SELECT COALESCE(MAX(version), 0) AS v FROM evidence WHERE batch_id = ?",
            (batch_id,),
        ).fetchone()
        new_version = row["v"] + 1
        cur = conn.execute(
            "INSERT INTO replacement_attempts (batch_id, accepted, reason, "
            "submitted_order, source, note, evidence_version, created_at) "
            "VALUES (?, 1, ?, ?, ?, ?, ?, ?)",
            (
                batch_id,
                attempt_reason,
                json.dumps(order, ensure_ascii=False),
                source,
                note,
                new_version,
                now,
            ),
        )
        attempt_id = cur.lastrowid
        conn.execute(
            "UPDATE evidence SET effective = 0 WHERE batch_id = ?", (batch_id,)
        )
        conn.execute(
            "INSERT INTO evidence (batch_id, version, kind, intake_order, source, "
            "note, effective, created_at) VALUES (?, ?, 'replacement', ?, ?, ?, 1, ?)",
            (batch_id, new_version, json.dumps(order, ensure_ascii=False),
             source, note, now),
        )
        _insert_computation(
            conn,
            batch_id,
            new_version,
            "exact",
            {"hit_count": exact_count, "intake_order": order},
            per_query,
            now,
        )
    return attempt_id, new_version


# --------------------------------------------------------------------------- #
# 旧成功记录的入库核对（按档号入库顺序、来源、备注归组）
# --------------------------------------------------------------------------- #
def reconcile_legacy_attempts(conn: sqlite3.Connection, batch_id: str) -> list[dict]:
    """对旧库未关联版号的成功换报记录做入库核对，返回冻结后的分组结论。

    核对对象：``replacement_attempts`` 中 accepted=1 且 evidence_version
    IS NULL 的旧成功记录（新版成功记录在同一事务里已关联实际版号，无需
    核对）。按（入库顺序、来源、备注）归组，与本批“尚未关联成功记录的
    已入库换报版本”核对：

    * 没有匹配版              -> not_intaken（未入库）；
    * 匹配版份数 >= 记录数     -> confirmed（确认均已入库）；
    * 只匹配到一部分          -> pending（待核），列匹配版号与入库份数。

    结论写入 ``intake_reconciliation`` 快照后即冻结：后续重报相同内容
    （新记录自带版号、新版本自带关联）不会改变旧组结论。
    """
    with conn:  # 核对快照与状态读取在同一事务内完成
        groups = conn.execute(
            "SELECT submitted_order, source, note, COUNT(*) AS n "
            "FROM replacement_attempts "
            "WHERE batch_id = ? AND accepted = 1 AND evidence_version IS NULL "
            "GROUP BY submitted_order, source, note",
            (batch_id,),
        ).fetchall()
        now = time.time()
        results: list[dict] = []
        for g in groups:
            group_key = json.dumps(
                [g["submitted_order"], g["source"], g["note"]],
                ensure_ascii=False,
            )
            # 已冻结的旧组结论直接沿用，不随新换报/重报改变
            snap = conn.execute(
                "SELECT * FROM intake_reconciliation "
                "WHERE batch_id = ? AND group_key = ?",
                (batch_id, group_key),
            ).fetchone()
            if snap is not None:
                results.append(_snapshot_to_dict(snap, g["submitted_order"]))
                continue

            record_count = g["n"]
            # 候选 = 本批已入库（有证据行且有核算行，即已提交的完整状态）、
            # 且尚未被任何成功记录或既有核对快照关联的换报版本
            orphan_versions = [
                r["version"]
                for r in conn.execute(
                    """
                    SELECT ev.version
                    FROM evidence ev
                    WHERE ev.batch_id = ?
                      AND ev.kind = 'replacement'
                      AND EXISTS (
                          SELECT 1 FROM computations c
                          WHERE c.batch_id = ev.batch_id
                            AND c.evidence_v = ev.version
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM replacement_attempts a
                          WHERE a.batch_id = ev.batch_id
                            AND a.evidence_version = ev.version
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM intake_reconciliation ir
                          WHERE ir.batch_id = ev.batch_id
                            -- matched_versions 形如 "[2, 3]"（整数无引号），
                            -- 去掉括号与空白后按逗号边界匹配，避免 1 误匹配 12
                            AND instr(
                                ',' || replace(replace(replace(
                                    ir.matched_versions, '[', ''
                                ), ']', ''), ' ', '') || ',',
                                ',' || ev.version || ','
                            ) > 0
                      )
                    ORDER BY ev.version
                    """,
                    (batch_id,),
                ).fetchall()
            ]
            matched = [
                v
                for v in orphan_versions
                if _evidence_matches_group(conn, batch_id, v, g)
            ]
            copies = len(matched)
            if copies == 0:
                status = "not_intaken"
            elif copies >= record_count:
                status = "confirmed"
            else:
                status = "pending"
            conn.execute(
                "INSERT INTO intake_reconciliation (batch_id, group_key, "
                "record_count, status, matched_versions, intake_copies, "
                "source, note, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    batch_id,
                    group_key,
                    record_count,
                    status,
                    json.dumps(matched),
                    copies,
                    g["source"],
                    g["note"],
                    now,
                ),
            )
            results.append(
                {
                    "group_key": group_key,
                    "submitted_order": json.loads(g["submitted_order"]),
                    "source": g["source"],
                    "note": g["note"],
                    "record_count": record_count,
                    "status": status,
                    "matched_versions": matched,
                    "intake_copies": copies,
                }
            )
    results.sort(key=lambda item: item["group_key"])
    return results


def _evidence_matches_group(conn, batch_id: str, version: int, group: sqlite3.Row) -> bool:
    ev = conn.execute(
        "SELECT intake_order, source, note FROM evidence "
        "WHERE batch_id = ? AND version = ?",
        (batch_id, version),
    ).fetchone()
    return (
        ev is not None
        and ev["intake_order"] == group["submitted_order"]
        and (ev["source"] is None) == (group["source"] is None)
        and (ev["source"] is None or ev["source"] == group["source"])
        and (ev["note"] is None) == (group["note"] is None)
        and (ev["note"] is None or ev["note"] == group["note"])
    )


def _snapshot_to_dict(snap: sqlite3.Row, submitted_order_json: str) -> dict:
    keys = snap.keys()
    return {
        "group_key": snap["group_key"],
        "submitted_order": json.loads(submitted_order_json),
        "status": snap["status"],
        "record_count": snap["record_count"],
        "matched_versions": json.loads(snap["matched_versions"]),
        "intake_copies": snap["intake_copies"],
        "source": snap["source"] if "source" in keys else None,
        "note": snap["note"] if "note" in keys else None,
    }


# --------------------------------------------------------------------------- #
# 读取
# --------------------------------------------------------------------------- #
def get_batch_row(conn: sqlite3.Connection, batch_id: str) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM batches WHERE batch_id = ?", (batch_id,)
    ).fetchone()


def load_queries(conn: sqlite3.Connection, batch_id: str) -> list[QuerySpec]:
    rows = conn.execute(
        "SELECT query_id, candidates FROM queries WHERE batch_id = ? "
        "ORDER BY position",
        (batch_id,),
    ).fetchall()
    return [
        QuerySpec(
            query_id=row["query_id"],
            candidates=tuple(tuple(x) for x in json.loads(row["candidates"])),
        )
        for row in rows
    ]


def get_effective_evidence(
    conn: sqlite3.Connection, batch_id: str
) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM evidence WHERE batch_id = ? AND effective = 1",
        (batch_id,),
    ).fetchone()


def list_evidence(conn: sqlite3.Connection, batch_id: str) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM evidence WHERE batch_id = ? ORDER BY version",
        (batch_id,),
    ).fetchall()


def list_computations(
    conn: sqlite3.Connection, batch_id: str, evidence_v: int
) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM computations WHERE batch_id = ? AND evidence_v = ? "
        "ORDER BY bound",
        (batch_id, evidence_v),
    ).fetchall()


def list_attempts(conn: sqlite3.Connection, batch_id: str) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM replacement_attempts WHERE batch_id = ? ORDER BY id",
        (batch_id,),
    ).fetchall()


def row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    return {k: row[k] for k in row.keys()}
