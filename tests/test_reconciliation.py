"""换报原子性与旧库入库核对的回归自测。

覆盖修复点：
1. 换报写入失败时整笔事务回滚——不产生“声称成功”的尝试记录、不切换
   生效证据，接口按上次生效证据出数；
2. 旧 SQLite 卷（无 evidence_version 列、历史成功记录未关联版号）可直接
   启动、查询与继续换报，原记录与接口字段保留；
3. 旧成功记录按（入库顺序、来源、备注）归组核对：未入库 / 确认均已入库
   / 待核三种结论，并列出匹配版号与入库份数；
4. 核对结论冻结：之后重报相同内容不改变旧组结论；新成功记录自带实际
   入库版号，不进入旧记录核对。
"""
from __future__ import annotations

import importlib
import json
import os
import sqlite3
import tempfile
import time

import pytest
from fastapi.testclient import TestClient


SAMPLE = {
    "screen_size": 2,
    "branch_doc_ids": ["A", "B"],
    "queries": [
        {"query_id": "q1", "candidates": [
            {"doc_id": "A", "score": 9},
            {"doc_id": "C", "score": 9},
            {"doc_id": "B", "score": 5},
        ]},
        {"query_id": "q2", "candidates": [
            {"doc_id": "B", "score": 7},
            {"doc_id": "C", "score": 7},
            {"doc_id": "D", "score": 7},
        ]},
        {"query_id": "q3", "candidates": [
            {"doc_id": "D", "score": 10},
            {"doc_id": "C", "score": 1},
        ]},
    ],
}
ORDER = ["D", "C", "B", "A"]


@pytest.fixture()
def client(monkeypatch):
    tmpdir = tempfile.mkdtemp()
    db_path = os.path.join(tmpdir, "test.db")
    monkeypatch.setenv("ARCHIVE_DB_PATH", db_path)
    import app.main as main
    importlib.reload(main)
    with TestClient(main.app) as c:
        yield c, main, db_path


@pytest.fixture()
def legacy_client(monkeypatch):
    """先按旧版表结构写好历史卷，再启动应用触发增量迁移。"""
    tmpdir = tempfile.mkdtemp()
    db_path = os.path.join(tmpdir, "legacy.db")
    batch_id = _build_legacy_database(db_path)
    monkeypatch.setenv("ARCHIVE_DB_PATH", db_path)
    import app.main as main
    importlib.reload(main)
    with TestClient(main.app) as c:
        yield c, main, db_path, batch_id


# --------------------------------------------------------------------------- #
# 1. 写入失败：整笔回滚，绝不留下 accepted=1 的成功记录
# --------------------------------------------------------------------------- #
def test_write_failure_rolls_back_and_keeps_last_effective(client, monkeypatch):
    c, main, _ = client
    batch_id = c.post("/batches", json=SAMPLE).json()["batch_id"]

    # 先做一次成功换报（v2），作为“上次生效证据”
    ok = c.post(
        f"/batches/{batch_id}/replacement",
        json={"intake_order": ORDER, "source": "台账2026", "note": "首次换报"},
    )
    assert ok.status_code == 200
    assert ok.json()["evidence_version"] == 2
    assert ok.json()["attempt_id"] >= 1

    real_execute = main._conn.execute
    calls = {"n": 0}

    class _FlakyConn:
        """连接包装器：在 evidence 新版本写入时注入一次磁盘级失败。"""

        def __init__(self, real):
            self._real = real

        def execute(self, sql, params=()):
            if "INSERT INTO evidence" in sql:
                calls["n"] += 1
                raise sqlite3.OperationalError("injected disk I/O error")
            return self._real.execute(sql, params)

        def __getattr__(self, name):
            return getattr(self._real, name)

        def __enter__(self):
            return self._real.__enter__()

        def __exit__(self, exc_type, exc, tb):
            return self._real.__exit__(exc_type, exc, tb)

    main._conn = _FlakyConn(main._conn)
    resp = c.post(
        f"/batches/{batch_id}/replacement",
        json={"intake_order": ["A", "B", "C", "D"], "source": "坏盘台账"},
    )
    main._conn = main._conn._real
    assert calls["n"] == 1

    # 接口如实报告失败，并按上次生效证据（v2）出数
    assert resp.status_code == 500
    body = resp.json()
    assert body["accepted"] is False
    assert "回滚" in body["reason"]
    assert body["effective_result"]["version"] == 2

    got = c.get(f"/batches/{batch_id}").json()
    # 生效证据仍是 v2，没有 v3
    assert got["effective_evidence"]["version"] == 2
    versions = [e["version"] for e in got["evidence_history"]]
    assert versions == [1, 2]
    # 不存在“声称成功”的尝试记录；唯一成功记录关联版号 2
    accepted = [a for a in got["replacement_attempts"] if a["accepted"]]
    assert len(accepted) == 1
    assert accepted[0]["evidence_version"] == 2
    assert all(a["accepted"] for a in accepted)

    # 回滚后服务仍可正常换报成功，新记录关联实际入库版号 3
    again = c.post(
        f"/batches/{batch_id}/replacement",
        json={"intake_order": ["A", "B", "C", "D"], "source": "台账2026",
              "note": "补报"},
    )
    assert again.status_code == 200
    assert again.json()["evidence_version"] == 3
    got2 = c.get(f"/batches/{batch_id}").json()
    assert got2["effective_evidence"]["version"] == 3
    last_attempt = got2["replacement_attempts"][-1]
    assert last_attempt["accepted"] is True
    assert last_attempt["evidence_version"] == 3


# --------------------------------------------------------------------------- #
# 2. 旧 SQLite 卷：手工构造旧版库结构与历史数据，验证迁移与核对
# --------------------------------------------------------------------------- #
def _build_legacy_database(path: str) -> str:
    """按修复前的表结构构造一个旧卷：无 evidence_version 列，成功尝试
    记录不关联版号，另含一条 409 退回记录。"""
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    now = time.time()
    conn.executescript(
        """
        CREATE TABLE batches (
            batch_id TEXT PRIMARY KEY, screen_size INTEGER NOT NULL,
            branch_doc_ids TEXT NOT NULL, all_docs TEXT NOT NULL,
            created_at REAL NOT NULL);
        CREATE TABLE queries (
            batch_id TEXT NOT NULL, query_id TEXT NOT NULL,
            position INTEGER NOT NULL, candidates TEXT NOT NULL,
            PRIMARY KEY (batch_id, query_id));
        CREATE TABLE evidence (
            batch_id TEXT NOT NULL, version INTEGER NOT NULL, kind TEXT NOT NULL,
            intake_order TEXT, source TEXT, note TEXT, effective INTEGER NOT NULL,
            created_at REAL NOT NULL, PRIMARY KEY (batch_id, version));
        CREATE TABLE computations (
            batch_id TEXT NOT NULL, evidence_v INTEGER NOT NULL, bound TEXT NOT NULL,
            hit_count INTEGER NOT NULL, intake_order TEXT NOT NULL,
            per_query TEXT NOT NULL, created_at REAL NOT NULL,
            PRIMARY KEY (batch_id, evidence_v, bound));
        CREATE TABLE replacement_attempts (
            id INTEGER PRIMARY KEY AUTOINCREMENT, batch_id TEXT NOT NULL,
            accepted INTEGER NOT NULL, reason TEXT, submitted_order TEXT,
            source TEXT, note TEXT, created_at REAL NOT NULL);
        """
    )
    bid = "legacybatch01"
    conn.execute(
        "INSERT INTO batches VALUES (?, ?, ?, ?, ?)",
        (bid, 2, json.dumps(["A", "B"]), json.dumps(["A", "B", "C", "D"]), now),
    )
    for pos, q in enumerate(SAMPLE["queries"]):
        conn.execute(
            "INSERT INTO queries (batch_id, query_id, position, candidates) "
            "VALUES (?, ?, ?, ?)",
            (bid, q["query_id"], pos,
             json.dumps([[x["doc_id"], x["score"]] for x in q["candidates"]])),
        )
    conn.execute(
        "INSERT INTO evidence VALUES (?, 1, 'original', NULL, NULL, ?, 0, ?)",
        (bid, "原始检索证据：仅候选档号与整数分，同分顺序未知", now),
    )

    def add_version(version, order, source, note, effective, hit_count):
        conn.execute(
            "INSERT INTO evidence VALUES (?, ?, 'replacement', ?, ?, ?, ?, ?)",
            (bid, version, json.dumps(order, ensure_ascii=False),
             source, note, effective, now),
        )
        per_query = {q["query_id"]: order[:2] for q in SAMPLE["queries"]}
        conn.execute(
            "INSERT INTO computations VALUES (?, ?, 'exact', ?, ?, ?, ?)",
            (bid, version, hit_count,
             json.dumps(order, ensure_ascii=False),
             json.dumps(per_query, ensure_ascii=False), now),
        )

    # 已入库的换报版本：v2/v3 与组 G1 同顺序+同来源+同备注；
    # v4 对应组 G2；v5 是没有任何旧成功记录匹配的孤儿版本（不影响核对）
    add_version(2, ORDER, "2026年台账", "整批换报", 0, 1)
    add_version(3, ORDER, "2026年台账", "整批换报", 0, 1)
    add_version(4, ["A", "B", "C", "D"], "季度台账", "补充说明", 0, 2)
    add_version(5, ["B", "A", "C", "D"], "无人认领的来源", "孤儿", 1, 0)

    def legacy_attempt(accepted, reason, order, source, note):
        conn.execute(
            "INSERT INTO replacement_attempts (batch_id, accepted, reason, "
            "submitted_order, source, note, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (bid, 1 if accepted else 0, reason,
             json.dumps(order, ensure_ascii=False) if order is not None else None,
             source, note, now),
        )

    # G1：3 条重复成功记录，匹配 2 个版 -> 待核
    for _ in range(3):
        legacy_attempt(True, "换报顺序通过校验，已切换为新生效证据",
                       ORDER, "2026年台账", "整批换报")
    # G2：1 条成功记录，匹配 1 个版 -> 确认均已入库
    legacy_attempt(True, "换报顺序通过校验，已切换为新生效证据",
                   ["A", "B", "C", "D"], "季度台账", "补充说明")
    # G3：2 条重复成功记录，无任何匹配版 -> 未入库
    for _ in range(2):
        legacy_attempt(True, "换报顺序通过校验，已切换为新生效证据",
                       ["C", "D", "A", "B"], "缺失台账", "查无此版")
    # 旧的 409 退回记录照常保留、可查
    legacy_attempt(False, "换报入库顺序不是本批涉及档号的全排列：缺少档号 ['D']",
                   ["A", "B", "C"], None, None)
    conn.commit()
    conn.close()
    return bid


def test_legacy_volume_reconciles_and_keeps_original_fields(legacy_client):
    c, main, db_path, batch_id = legacy_client

    # 旧列已通过增量迁移补齐，原字段/原记录都在
    cols = {r[1] for r in main._conn.execute("PRAGMA table_info(replacement_attempts)")}
    assert "evidence_version" in cols

    got = c.get(f"/batches/{batch_id}")
    assert got.status_code == 200
    detail = got.json()

    # 原接口字段保留
    assert detail["screen_size"] == 2
    assert detail["branch_doc_ids"] == ["A", "B"]
    assert detail["effective_evidence"]["version"] == 5
    assert [e["version"] for e in detail["evidence_history"]] == [1, 2, 3, 4, 5]
    attempts = detail["replacement_attempts"]
    assert len(attempts) == 7  # 6 条成功 + 1 条 409 退回
    rejected = [a for a in attempts if not a["accepted"]]
    assert len(rejected) == 1 and "全排列" in rejected[0]["reason"]
    # 旧成功记录仍未关联版号（保留原貌），但带 evidence_version 字段
    assert all(a["evidence_version"] is None for a in attempts if a["accepted"])

    recon = {g["group_key"]: g for g in detail["intake_reconciliation"]}
    assert len(recon) == 3
    g1 = next(g for g in recon.values() if g["submitted_order"] == ORDER)
    g2 = next(g for g in detail["intake_reconciliation"]
              if g["submitted_order"] == ["A", "B", "C", "D"])
    g3 = next(g for g in detail["intake_reconciliation"]
              if g["submitted_order"] == ["C", "D", "A", "B"])

    # G1：3 条记录只匹配 v2/v3 两个版 -> 待核，并列出版号与入库份数
    assert g1["record_count"] == 3
    assert g1["status"] == "pending"
    assert g1["status_label"] == "待核"
    assert g1["matched_versions"] == [2, 3]
    assert g1["intake_copies"] == 2

    # G2：记录数 == 匹配版数（1 == 1）-> 确认均已入库
    assert g2["record_count"] == 1
    assert g2["status"] == "confirmed"
    assert g2["status_label"] == "确认均已入库"
    assert g2["matched_versions"] == [4]
    assert g2["intake_copies"] == 1

    # G3：没有匹配版 -> 未入库
    assert g3["record_count"] == 2
    assert g3["status"] == "not_intaken"
    assert g3["status_label"] == "未入库"
    assert g3["matched_versions"] == []
    assert g3["intake_copies"] == 0


def test_reconciliation_frozen_after_repeat_report(legacy_client):
    c, main, db_path, batch_id = legacy_client
    first = c.get(f"/batches/{batch_id}").json()
    before = {g["group_key"]: (g["status"], g["matched_versions"])
              for g in first["intake_reconciliation"]}

    # 重报 G1 的相同内容（同顺序、同来源、同备注）：新记录在单事务内
    # 关联实际入库版号，不进入旧记录核对
    resp = c.post(
        f"/batches/{batch_id}/replacement",
        json={"intake_order": ORDER, "source": "2026年台账",
              "note": "整批换报"},
    )
    assert resp.status_code == 200
    new_version = resp.json()["evidence_version"]
    assert new_version == 6
    assert resp.json()["attempt_id"] >= 1

    detail = c.get(f"/batches/{batch_id}").json()
    # 新成功记录自带实际版号
    new_attempt = next(
        a for a in detail["replacement_attempts"]
        if a["evidence_version"] == new_version
    )
    assert new_attempt["accepted"] is True
    assert new_attempt["submitted_order"] == ORDER

    # 旧组核对结论原样冻结
    after = {g["group_key"]: (g["status"], g["matched_versions"])
             for g in detail["intake_reconciliation"]}
    assert after == before
    g1 = next(g for g in detail["intake_reconciliation"]
              if g["submitted_order"] == ORDER)
    assert g1["status"] == "pending"
    assert g1["matched_versions"] == [2, 3]

    # 再查一次，快照仍不变（持久化冻结）
    detail2 = c.get(f"/batches/{batch_id}").json()
    after2 = {g["group_key"]: (g["status"], g["matched_versions"])
              for g in detail2["intake_reconciliation"]}
    assert after2 == before


def test_legacy_volume_still_accepts_replacement_and_409_remains(legacy_client):
    c, main, db_path, batch_id = legacy_client

    # 旧卷上继续换报：409 退回照常登记、可查
    conflict = c.post(
        f"/batches/{batch_id}/replacement",
        json={"intake_order": ["A", "B", "C", "Z"]},
    )
    assert conflict.status_code == 409
    assert conflict.json()["effective_result"]["version"] == 5

    # 合法换报成功，关联实际版号
    ok = c.post(
        f"/batches/{batch_id}/replacement",
        json={"intake_order": ["A", "C", "B", "D"], "source": "新台账"},
    )
    assert ok.status_code == 200
    assert ok.json()["evidence_version"] == 6
    detail = c.get(f"/batches/{batch_id}").json()
    assert detail["effective_evidence"]["version"] == 6
    # 409 与新成功记录都在，字段齐全
    statuses = [(a["accepted"], a.get("evidence_version"))
                for a in detail["replacement_attempts"]]
    assert (False, None) in statuses
    assert (True, 6) in statuses


def test_new_database_has_no_legacy_reconciliation_groups(client):
    c, _, _ = client
    batch_id = c.post("/batches", json=SAMPLE).json()["batch_id"]
    c.post(f"/batches/{batch_id}/replacement",
           json={"intake_order": ORDER, "source": "台账"})
    detail = c.get(f"/batches/{batch_id}").json()
    # 新库成功记录都已关联版号，没有需要核对的旧组
    assert detail["intake_reconciliation"] == []
    assert detail["replacement_attempts"][0]["evidence_version"] == 2


def test_repeated_gets_are_idempotent_and_migration_reruns(legacy_client):
    c, main, db_path, batch_id = legacy_client
    first = c.get(f"/batches/{batch_id}").json()["intake_reconciliation"]

    # 再次触发 init_db（模拟服务重启）：增量迁移必须可重复执行
    main.db.init_db(main._conn)
    main.db.init_db(main._conn)

    # 连续查询，核对结论与快照行数都不变
    for _ in range(3):
        again = c.get(f"/batches/{batch_id}").json()["intake_reconciliation"]
        assert again == first
    snap_rows = main._conn.execute(
        "SELECT COUNT(*) AS n FROM intake_reconciliation"
    ).fetchone()["n"]
    assert snap_rows == 3


def test_pending_group_reports_versions_and_copies_for_ledger(legacy_client):
    c, _, _, batch_id = legacy_client
    detail = c.get(f"/batches/{batch_id}").json()
    pending = next(
        g for g in detail["intake_reconciliation"] if g["status"] == "pending"
    )
    # 待核组必须给档案员列出匹配版号与入库份数以便查台账
    assert pending["matched_versions"] == [2, 3]
    assert pending["intake_copies"] == 2
    assert pending["record_count"] == 3
    assert pending["intake_copies"] < pending["record_count"]
    assert pending["source"] == "2026年台账"
    assert pending["note"] == "整批换报"
