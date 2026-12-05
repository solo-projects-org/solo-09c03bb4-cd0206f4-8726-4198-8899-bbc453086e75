# 档案首屏命中核算服务

旧检索只保留了各次查询的**候选档号与整数分**，没有保留同分档号之间的先后
顺序。本服务基于这些证据，核算**某分馆的档案至少 / 至多出现在多少次查询的
首屏**，并各给出一份可复算的完整入库顺序；同时支持档案员按台账**整批换报**
入库顺序，换报冲突则退回并继续按原生效证据出数。

## 本次修复（v1.1.0）要点

旧版换报在事务内部混用了自带 `commit()` 的尝试记录写入：写入失败时证据与
核算被回滚，却留下一条 `accepted=1` 的“成功”尝试记录，接口也照样返回
成功。修复后：

1. **换报成功 = 单事务整笔提交**：成功尝试记录（含实际入库版号
   `evidence_version`）、证据版本原子切换、该版 `exact` 核算在同一事务内
   提交；任一步失败整体回滚，**不留下任何声称成功的记录**，接口返回
   HTTP 500 并按**上次生效证据**出数。
2. **成功记录关联实际入库版号**：`replacement_attempts` 新增
   `evidence_version` 列，新成功记录与证据版本、该版核算同事务写入；
   旧 SQLite 卷通过 `ALTER TABLE` 增量迁移，**原记录与原接口字段全部
   保留**，旧历史行的该字段为 `null`。
3. **旧成功记录入库核对**：对旧卷中未关联版号的成功尝试，按
   （档号入库顺序、来源、备注）归组，与本批**尚未关联成功记录的已入库
   换报版本**（有证据行且有核算行的完整提交状态）核对，结论写入
   `intake_reconciliation` 快照后**冻结**，后续重报相同内容也不改变：
   - 没有匹配版 → `not_intaken`（未入库）；
   - 匹配版份数 ≥ 组内记录数 → `confirmed`（确认均已入库）；
   - 只匹配到一部分 → `pending`（待核），列出匹配版号
     `matched_versions` 与入库份数 `intake_copies`，供查台账。
4. **查询只用已提交的完整状态**；原 409 退回记录照常登记、可查，响应
   字段不变。


## 业务规则与建模

1. 检索排序：高分优先；同一次查询内分数相同的档号，按**全馆同一份入库
   顺序**取舍；首屏只取前 `screen_size` 个。
2. 所有查询共用同一份入库顺序（涉及档号的一个全排列，档号总数 ≤ 14）。
3. 命中按“查询”计：同一次查询首屏内出现多个该分馆档号，仍只算 1 次。
4. 单批最多 50 次查询、至多涉及 14 个档号（入参强校验）。

### 核算思路（`app/ranking.py`）

- 对每个查询按分数分组，从高到低消费首屏名额：
  - 整组能进首屏的档号记为“高分入选档号”（结论与入库顺序无关）；
  - 遇到装不下的同分组即**跨线组**，组内只有 `s` 个名额，由入库顺序决定；
  - 跨线组内若无分馆档号，该查询结论同样与顺序无关。
- 对仍与顺序有关的查询，用**状态压缩 DP** 枚举 14 个档号的全排列
  （2^14 个子集）：一个跨线组在“组内已落位档号数恰好达到 `s`”的那一步
  完成判定，首屏 = 高分入选档号 + 组内前 `s` 个已落位档号。转换奖励只
  依赖子集掩码、与到达路径无关，子集 DP 严格成立，同时求出最小/最大界
  并通过父指针重建两份完整入库顺序。
- 每份 DP 结果都用独立的确定性复算（`count_hits`）交叉验证，不一致直接
  报错，保证返回的顺序一定能复算出所报数字。
- 自测中 DP 与“全排列暴力枚举”在 60 组随机场景上逐一对照（见
  `tests/test_ranking.py`）。

## 证据与换报（“每次核算只用同一份生效证据”）

SQLite 中每个批次保存证据版本链（`evidence` 表，同一时刻恰有一个
`effective=1`）：

- **v1 original**：只有候选档号与整数分，入库顺序未知；附带 min/max 两份
  核算，每份都带完整入库顺序与逐查询首屏明细，可直接复算。
- 档案员整批换报（`POST /batches/{id}/replacement`）：提交的顺序必须是本批
  全部涉及档号的**无重复全排列**。通过则在**单个事务**内写入新版本
  （replacement，含台账来源/备注）、原子切换生效标记、按新顺序做确定性
  复算并保存一份 `exact` 核算，同时把**成功尝试记录关联到实际入库版号**
  （`replacement_attempts.evidence_version`）；三者同生共死。
- 换报冲突（缺号、台账外多号、重号）：登记尝试记录后**退回**，HTTP 409
  响应中原样返回当前生效证据的核算结果，生效证据不变。
- 换报**写入失败**（磁盘/数据库错误）：事务整体回滚，不留成功记录、不
  切换证据，HTTP 500 响应中按**上次生效证据**出数，故障解除后可重新换报。

### 旧卷与入库核对（`intake_reconciliation`）

旧 SQLite 卷启动时自动做**只增不改**的增量迁移：`replacement_attempts`
补 `evidence_version` 列、新建 `intake_reconciliation` 表，原表原行原样
保留、可直接查询与继续换报。

`GET /batches/{batch_id}` 返回的 `intake_reconciliation` 是旧成功记录
（`accepted=1 且 evidence_version IS NULL`）的核对结果，按
（`submitted_order`、`source`、`note`）归组：

| status | 含义 | 判定 |
| --- | --- | --- |
| `not_intaken` | 未入库 | 没有任何已入库换报版本与该组匹配 |
| `confirmed` | 确认均已入库 | 匹配版份数 ≥ 组内记录数（记录数 == 匹配版数的典型情形即全部对上） |
| `pending` | 待核 | 只匹配到一部分；`matched_versions` 给版号、`intake_copies` 给入库份数 |

核对只认**已提交的完整状态**（证据行与核算行都在）；结论首次生成即冻结，
之后重报相同内容只产生自带版号的新成功记录，**不改变旧组结论**。

## 目录结构

```
app/
  main.py       FastAPI 端点（试算/建批/查询/换报）
  ranking.py    排序复算、状态压缩 DP、最小/最大界
  models.py     Pydantic 模型与入参语义校验
  db.py         SQLite 表结构、事务化写入与读取
tests/          85 项自测（DP 对暴力枚举、API 端到端、持久化、冲突退回、
                写入失败回滚、旧卷迁移与入库核对、重报冻结、迁移幂等）
examples/api-requests.http   可直接执行的 curl 请求示例
Dockerfile / docker-compose.yml
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 服务监听 http://127.0.0.1:8000，SQLite 落在命名卷 archive-data 的
# /data/archive.db；健康检查 GET /health
```

### 挂接旧 SQLite 卷核对旧库

旧卷无需任何预处理，服务启动时自动做只增不改的增量迁移。要用 Compose
核对一份既有的旧库文件，可加一个 override 把宿主目录 bind mount 到
`/data`（例如旧库在 `./legacy/archive.db`）：

```yaml
# docker-compose.legacy.yml
services:
  web:
    volumes:
      - ./legacy:/data
```

```bash
docker compose -f docker-compose.yml -f docker-compose.legacy.yml up --build
# 随后用 examples/api-requests.http 第 7、8 节的请求核对旧成功记录并重报
```

## 本地（无 Docker）运行与自测

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
pip install pytest httpx
ARCHIVE_DB_PATH=./archive.db uvicorn app.main:app --port 8000
python -I -m pytest tests/ -q
```

## API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查 |
| POST | `/batches/dry-run` | 试算：完整核算但不落库 |
| POST | `/batches` | 建批：核算并整批写入 SQLite（201） |
| GET | `/batches/{batch_id}` | 批次详情：生效证据、核算明细、证据历史、换报尝试（含 `evidence_version`）、旧记录入库核对 `intake_reconciliation` |
| POST | `/batches/{batch_id}/replacement` | 整批换报；冲突返回 409 并按原证据出数；写入失败返回 500、整体回滚并按上次生效证据出数 |

完整请求体见 `examples/api-requests.http`。核心载荷示例：

```json
{
  "screen_size": 2,
  "branch_doc_ids": ["A", "B"],
  "queries": [
    {"query_id": "q1", "candidates": [
      {"doc_id": "A", "score": 9},
      {"doc_id": "C", "score": 9},
      {"doc_id": "B", "score": 5}]}
  ]
}
```

响应中每个界（min/max/exact）都包含：

- `hit_count`：命中的查询次数；
- `intake_order`：完整入库顺序（涉及档号的全排列）；
- `per_query_top_screen`：逐查询首屏档号与是否命中，可按规则手工复算。

## 校验与错误码

- 查询数 > 50、档号数 > 14、查询内档号重复、分馆档号不在候选中、
  `screen_size < 1` 等：HTTP 422；
- 批次不存在：HTTP 404；
- 换报顺序不是全排列（缺号/多号/重号）：HTTP 409，登记尝试并退回；
- 换报事务写入失败：HTTP 500，整笔回滚（无成功记录、证据不变），
  响应体 `accepted=false` 并附 `effective_result`（按上次生效证据出数）。

换报成功响应新增 `attempt_id` 与 `evidence_version`：成功尝试记录、证据
版本与该版核算已在同一事务内提交，`evidence_version` 即实际入库版号。
