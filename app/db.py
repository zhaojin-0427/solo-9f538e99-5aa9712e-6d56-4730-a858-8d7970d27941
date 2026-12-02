"""SQLite 连接、schema 与事务辅助。

单场 API：race 表只有 id=1 一行，保存发令时刻与挂旗/降旗状态；
抢线名单、观察记录、终点过线、录像批次、降旗凭条与裁定尝试分别建表。

并发策略：
- WAL 模式 + busy_timeout，写事务使用 BEGIN IMMEDIATE 提前拿写锁；
- 批次写操作在单个事务内完成，任一操作失败整体回滚（整批生效）；
- 降旗确认把“查重 -> 条件评估 -> 凭条入账”放在同一个立即事务里，
  并发重报只会有一条原始凭条，其余返回原凭条。
"""
from __future__ import annotations

import os
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager

from .timeutil import now_utc, to_iso

DB_PATH = os.environ.get("RACE_DB", "data/race.db")

SCHEMA = """
CREATE TABLE IF NOT EXISTS race (
    id            INTEGER PRIMARY KEY CHECK (id = 1),
    name          TEXT NOT NULL DEFAULT '单场帆船赛（个别召回）',
    start_time    TEXT,                          -- 发令时刻（UTC ISO）
    start_note    TEXT,
    flag_state    TEXT NOT NULL DEFAULT 'flying'
                  CHECK (flag_state IN ('flying', 'lowered')),
    lowered_at    TEXT,                          -- 首次确认降旗的服务端入账时刻
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL
);

-- 抢线（OCS）名单。soft remove 保留更正痕迹；boat_id 为主键，可重新登记。
CREATE TABLE IF NOT EXISTS ocs_boats (
    boat_id     TEXT PRIMARY KEY,                -- 帆号 / 船名标识
    note        TEXT,
    added_at    TEXT NOT NULL,
    removed_at  TEXT                             -- NULL 表示仍在名单内
);

-- 观察记录：kind='return' 船身完全退回起航侧；kind='outward' 再次向赛道过线。
CREATE TABLE IF NOT EXISTS observations (
    id           TEXT PRIMARY KEY,               -- obs_xxxxxxxx
    boat_id      TEXT NOT NULL,
    kind         TEXT NOT NULL CHECK (kind IN ('return', 'outward')),
    observed_at  TEXT NOT NULL,                  -- 事件发生时刻（可倒序补记）
    source       TEXT NOT NULL DEFAULT 'field'
                 CHECK (source IN ('field', 'video', 'manual')),
    batch_id     TEXT,                           -- 由批次写入时关联
    note         TEXT,
    created_at   TEXT NOT NULL,                  -- 服务端登记时刻
    updated_at   TEXT NOT NULL,
    deleted_at   TEXT                            -- 软删除；计算与条件评估均排除
);
CREATE INDEX IF NOT EXISTS idx_obs_boat_time ON observations(boat_id, observed_at);
CREATE INDEX IF NOT EXISTS idx_obs_batch     ON observations(batch_id);
CREATE INDEX IF NOT EXISTS idx_obs_active    ON observations(deleted_at);

-- 录像成批补记/改删的批次凭证（原始操作 JSON 留档，便于裁判核对）。
CREATE TABLE IF NOT EXISTS observation_batches (
    batch_id    TEXT PRIMARY KEY,                -- bat_xxxxxxxx
    source      TEXT,
    note        TEXT,
    ops_count   INTEGER NOT NULL,
    ops_json    TEXT NOT NULL,
    applied_at  TEXT NOT NULL
);

-- 降旗确认凭条：首次成功确认时写入，之后重报一律返回此原凭条，不覆盖。
CREATE TABLE IF NOT EXISTS lowering_receipts (
    id               TEXT PRIMARY KEY,           -- rcp_xxxxxxxx
    idempotency_key  TEXT UNIQUE,                -- 客户端幂等键（可空）
    confirmed_at     TEXT NOT NULL,              -- 确认入账的服务端时间
    reason           TEXT NOT NULL,              -- time_4min / all_returned / both
    reason_detail    TEXT NOT NULL,              -- 当时理由的结构化 JSON
    snapshot_json    TEXT NOT NULL,              -- 入账时名单+观察+评估的完整快照
    requested_by     TEXT,
    request_note     TEXT,
    created_at       TEXT NOT NULL
);

-- 终点过线记录（完赛时限）：终点裁判按帆号登记；crossed_at 为事件时刻，
-- 允许倒序补记；撤销为软撤销（revoked_at），按记录号撤销后不参与关门核算。
CREATE TABLE IF NOT EXISTS finish_crossings (
    id           TEXT PRIMARY KEY,               -- fin_xxxxxxxx（所据过线记录号）
    boat_id      TEXT NOT NULL,                  -- 帆号
    crossed_at   TEXT NOT NULL,                  -- 终点过线时刻（UTC ISO；可早于既有记录补记）
    source       TEXT NOT NULL DEFAULT 'field'
                 CHECK (source IN ('field', 'video', 'manual')),
    note         TEXT,
    created_at   TEXT NOT NULL,                  -- 服务端入账时刻
    updated_at   TEXT NOT NULL,
    revoked_at   TEXT                            -- 撤销时刻；NULL=有效记录
);
CREATE INDEX IF NOT EXISTS idx_finish_boat_time ON finish_crossings(boat_id, crossed_at);
CREATE INDEX IF NOT EXISTS idx_finish_revoked   ON finish_crossings(revoked_at);

-- 每次降旗请求的裁定痕迹（退回 / 受理 / 重放原凭条）。
CREATE TABLE IF NOT EXISTS flag_attempts (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    at               TEXT NOT NULL,
    outcome          TEXT NOT NULL CHECK (outcome IN ('accepted', 'rejected', 'replayed')),
    idempotency_key  TEXT,
    reason           TEXT,
    detail_json      TEXT,
    receipt_id        TEXT
);
CREATE INDEX IF NOT EXISTS idx_attempts_at ON flag_attempts(at);
"""


def connect() -> sqlite3.Connection:
    """新建一个 SQLite 连接（autocommit 模式，事务由调用方显式控制）。

    check_same_thread=False：FastAPI 的同步 yield 依赖可能在线程池的一个
    线程中创建连接、在另一个线程中关闭（端点本身在第三个线程执行）。
    每个请求独占自己的连接、请求内串行使用，不存在跨请求共享，因此关闭
    线程亲和检查是安全的；写串行化仍由 BEGIN IMMEDIATE + busy_timeout 保证。
    """
    path = os.path.abspath(DB_PATH)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    conn = sqlite3.connect(path, timeout=15, isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=15000")
    return conn


@contextmanager
def transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """BEGIN IMMEDIATE 写事务；异常回滚，正常提交。"""
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
        conn.execute("COMMIT")
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise


def init_db() -> None:
    """建表并确保单行 race 存在。"""
    conn = connect()
    try:
        conn.executescript(SCHEMA)
        now = to_iso(now_utc())
        conn.execute(
            "INSERT OR IGNORE INTO race (id, created_at, updated_at) VALUES (1, ?, ?)",
            (now, now),
        )
    finally:
        conn.close()
