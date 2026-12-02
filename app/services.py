"""领域服务：名单/观察登记、退回与重新起航判定、降旗条件与凭条。

关键业务规则（对应任务说明）：
1. 发令时刻 start_time 由 API 登记；观察分 return（船身完全退回起航侧）
   与 outward（再次向赛道过线）两类，observed_at 允许任意顺序补记。
2. 某船的重新起航时刻 = 时间上不早于其某条 return 的最早一条 outward。
   因此倒序补记（先登 outward、后补更早的 return）会立即改变判定。
3. 确认降旗条件（服务端当前时间为准）：
   - 发令已满 4 分钟（now - start_time >= 240s）；或
   - 抢线名单非空且每艘船都至少有一条有效 return 观察。
   不满足 -> 抛 CONDITIONS_NOT_MET，不写凭条，flag_state 维持 flying。
4. 首次成功确认写入不可变凭条（含当时名单、全部有效观察与评估快照、
   服务端入账时间、理由）。之后任何重报（同幂等键 / 已有原凭条）都返回
   原凭条；之后对名单或观察的更正只影响实时判定，不改写凭条。
5. 录像批次在单个 BEGIN IMMEDIATE 事务内完成 create/update/delete，
   任一操作失败整体回滚；批次凭证与原始操作留档。
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import uuid
from collections import defaultdict
from datetime import timedelta
from typing import Any

from .db import transaction
from .errors import ApiError, Conflict, NotFound
from .schemas import BatchIn, LowerIn, ObservationPatch
from .timeutil import now_utc, parse_dt, to_iso

LOWER_TIME_LIMIT_SECONDS = 4 * 60  # 发令满四分钟

# 完赛时限：全场最早有效终点过线之后 20 分钟关门；恰好到点仍算窗口内。
FINISH_WINDOW_SECONDS = 20 * 60

# 完赛结果码与中文标签（对外响应同时给出 code 与 label）。
FINISH_STATUS_WITHIN = "WITHIN_WINDOW"        # 窗口内
FINISH_STATUS_OVERTIME = "OVERTIME"          # 超时
FINISH_STATUS_NONE = "NO_VALID_FINISH"        # 暂无有效过线
FINISH_STATUS_LABELS = {
    FINISH_STATUS_WITHIN: "窗口内",
    FINISH_STATUS_OVERTIME: "超时",
    FINISH_STATUS_NONE: "暂无有效过线",
}

# 终点过线被判无效的原因码（可多选）。
FINISH_REASON_START_NOT_SET = "START_TIME_NOT_SET"
FINISH_REASON_NOT_AFTER_START = "CROSSING_NOT_AFTER_START"
FINISH_REASON_RESTART_UNKNOWN = "RESTART_NOT_DETERMINED"
FINISH_REASON_NOT_AFTER_RESTART = "CROSSING_NOT_AFTER_RESTART"


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:16]}"


# ---------------------------------------------------------------- 基础读取

def get_race(conn) -> dict[str, Any] | None:
    row = conn.execute("SELECT * FROM race WHERE id = 1").fetchone()
    return dict(row) if row else None


def require_race(conn) -> dict[str, Any]:
    race = get_race(conn)
    if race is None:  # init_db 正常会建出，这里仅作防御
        raise NotFound("RACE_NOT_INITIALIZED", "单场比赛尚未初始化")
    return race


def list_active_ocs(conn) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM ocs_boats WHERE removed_at IS NULL ORDER BY added_at ASC, boat_id ASC"
    ).fetchall()
    return [dict(r) for r in rows]


def list_ocs_including_removed(conn) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM ocs_boats ORDER BY added_at ASC, boat_id ASC"
    ).fetchall()
    return [dict(r) for r in rows]


def list_observations(
    conn,
    *,
    boat_id: str | None = None,
    kind: str | None = None,
    include_deleted: bool = False,
) -> list[dict[str, Any]]:
    sql = "SELECT * FROM observations WHERE 1=1"
    params: list[Any] = []
    if not include_deleted:
        sql += " AND deleted_at IS NULL"
    if boat_id is not None:
        sql += " AND boat_id = ?"
        params.append(boat_id)
    if kind is not None:
        sql += " AND kind = ?"
        params.append(kind)
    sql += " ORDER BY observed_at ASC, created_at ASC, id ASC"
    return [dict(r) for r in conn.execute(sql, params).fetchall()]


def get_observation(conn, obs_id: str, *, include_deleted: bool = False) -> dict[str, Any]:
    row = conn.execute("SELECT * FROM observations WHERE id = ?", (obs_id,)).fetchone()
    if row is None or (row["deleted_at"] is not None and not include_deleted):
        raise NotFound("OBSERVATION_NOT_FOUND", f"观察记录 {obs_id} 不存在或已删除")
    return dict(row)


# ---------------------------------------------------------------- 发令时刻

def set_start_time(conn, start_dt, note: str | None) -> dict[str, Any]:
    stamp = to_iso(start_dt)
    now = to_iso(now_utc())
    with transaction(conn):
        conn.execute(
            "UPDATE race SET start_time = ?, start_note = ?, updated_at = ? WHERE id = 1",
            (stamp, note, now),
        )
    return require_race(conn)


# ---------------------------------------------------------------- 抢线名单

def add_ocs_boat(conn, boat_id: str, note: str | None) -> dict[str, Any]:
    boat_id = boat_id.strip()
    if not boat_id:
        raise ApiError(422, "INVALID_BOAT_ID", "船号不能为空")
    now = to_iso(now_utc())
    with transaction(conn):
        row = conn.execute(
            "SELECT * FROM ocs_boats WHERE boat_id = ?", (boat_id,)
        ).fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO ocs_boats (boat_id, note, added_at, removed_at) VALUES (?, ?, ?, NULL)",
                (boat_id, note, now),
            )
        elif row["removed_at"] is not None:
            # 更正后重新列入：复活原行，保留 added_at 历史
            conn.execute(
                "UPDATE ocs_boats SET removed_at = NULL, note = COALESCE(?, note) WHERE boat_id = ?",
                (note, boat_id),
            )
        elif note is not None:
            conn.execute("UPDATE ocs_boats SET note = ? WHERE boat_id = ?", (note, boat_id))
    row = conn.execute("SELECT * FROM ocs_boats WHERE boat_id = ?", (boat_id,)).fetchone()
    return dict(row)


def remove_ocs_boat(conn, boat_id: str) -> bool:
    now = to_iso(now_utc())
    with transaction(conn):
        cur = conn.execute(
            "UPDATE ocs_boats SET removed_at = ? "
            "WHERE boat_id = ? AND removed_at IS NULL",
            (now, boat_id),
        )
        return cur.rowcount > 0


def replace_ocs_list(conn, refs: list[dict[str, str | None]]) -> list[dict[str, Any]]:
    """整单替换：入参即新的在列名单；未出现的在列船标记 removed_at。"""
    normalized: list[tuple[str, str | None]] = []
    seen: set[str] = set()
    for ref in refs:
        bid = str(ref["boat_id"]).strip()
        if not bid:
            raise ApiError(422, "INVALID_BOAT_ID", "名单中存在空船号")
        if bid in seen:
            continue
        seen.add(bid)
        normalized.append((bid, ref.get("note")))

    now = to_iso(now_utc())
    with transaction(conn):
        active = {r["boat_id"]: dict(r) for r in list_active_ocs(conn)}
        for bid, note in normalized:
            row = conn.execute(
                "SELECT * FROM ocs_boats WHERE boat_id = ?", (bid,)
            ).fetchone()
            if row is None:
                conn.execute(
                    "INSERT INTO ocs_boats (boat_id, note, added_at, removed_at) "
                    "VALUES (?, ?, ?, NULL)",
                    (bid, note, now),
                )
            elif row["removed_at"] is not None:
                conn.execute(
                    "UPDATE ocs_boats SET removed_at = NULL, note = COALESCE(?, note) "
                    "WHERE boat_id = ?",
                    (note, bid),
                )
            elif note is not None:
                conn.execute("UPDATE ocs_boats SET note = ? WHERE boat_id = ?", (note, bid))
        for bid in active:
            if bid not in seen:
                conn.execute(
                    "UPDATE ocs_boats SET removed_at = ? WHERE boat_id = ? AND removed_at IS NULL",
                    (now, bid),
                )
    return list_active_ocs(conn)


# ---------------------------------------------------------------- 观察记录

def _insert_observation(
    conn,
    *,
    boat_id: str,
    kind: str,
    observed_at: Any,
    source: str,
    note: str | None,
    batch_id: str | None,
) -> dict[str, Any]:
    """假设调用方已开启事务。"""
    boat_id = boat_id.strip()
    if not boat_id:
        raise ApiError(422, "INVALID_BOAT_ID", "观察记录缺少船号")
    if kind not in ("return", "outward"):
        raise ApiError(422, "INVALID_KIND", f"观察类型非法: {kind}")
    stamp = to_iso(parse_dt(observed_at, now_utc()))
    now = to_iso(now_utc())
    obs_id = new_id("obs")
    conn.execute(
        "INSERT INTO observations "
        "(id, boat_id, kind, observed_at, source, batch_id, note, created_at, updated_at, deleted_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)",
        (obs_id, boat_id, kind, stamp, source, batch_id, note, now, now),
    )
    return dict(conn.execute("SELECT * FROM observations WHERE id = ?", (obs_id,)).fetchone())


def create_observation(
    conn, *, boat_id: str, kind: str, observed_at: Any, source: str, note: str | None
) -> dict[str, Any]:
    with transaction(conn):
        return _insert_observation(
            conn,
            boat_id=boat_id,
            kind=kind,
            observed_at=observed_at,
            source=source,
            note=note,
            batch_id=None,
        )


def update_observation(conn, obs_id: str, patch: ObservationPatch) -> dict[str, Any]:
    changes = patch.model_dump(exclude_unset=True)
    if not changes:
        return get_observation(conn, obs_id)
    with transaction(conn):
        row = conn.execute(
            "SELECT * FROM observations WHERE id = ?", (obs_id,)
        ).fetchone()
        if row is None or row["deleted_at"] is not None:
            raise NotFound("OBSERVATION_NOT_FOUND", f"观察记录 {obs_id} 不存在或已删除")
        sets: list[str] = []
        params: list[Any] = []
        for field in ("boat_id", "kind", "source", "note"):
            if field in changes:
                sets.append(f"{field} = ?")
                params.append(changes[field])
        if "observed_at" in changes:
            sets.append("observed_at = ?")
            params.append(to_iso(parse_dt(changes["observed_at"])))
        sets.append("updated_at = ?")
        params.append(to_iso(now_utc()))
        params.append(obs_id)
        conn.execute(f"UPDATE observations SET {', '.join(sets)} WHERE id = ?", params)
    return get_observation(conn, obs_id)


def delete_observation(conn, obs_id: str) -> None:
    now = to_iso(now_utc())
    with transaction(conn):
        cur = conn.execute(
            "UPDATE observations SET deleted_at = ?, updated_at = ? "
            "WHERE id = ? AND deleted_at IS NULL",
            (now, now, obs_id),
        )
        if cur.rowcount == 0:
            raise NotFound("OBSERVATION_NOT_FOUND", f"观察记录 {obs_id} 不存在或已删除")


def apply_batch(conn, batch: BatchIn) -> dict[str, Any]:
    """整批补记/改删：单一事务，全部成功才生效。"""
    batch_id = new_id("bat")
    applied: dict[str, list[dict[str, Any]]] = {"created": [], "updated": [], "deleted": []}
    affected_ids: list[str] = []

    with transaction(conn):
        # 先校验所有 update/delete 目标存在且未删除，避免半批生效。
        for op in batch.operations:
            if op.op in ("update", "delete"):
                row = conn.execute(
                    "SELECT id, deleted_at FROM observations WHERE id = ?", (op.id,)
                ).fetchone()
                if row is None:
                    raise NotFound(
                        "BATCH_TARGET_NOT_FOUND",
                        f"批次中的观察记录 {op.id} 不存在，整批未生效",
                        details={"batch_id": batch_id, "missing_id": op.id},
                    )
                if row["deleted_at"] is not None:
                    raise Conflict(
                        "BATCH_TARGET_DELETED",
                        f"批次中的观察记录 {op.id} 已删除，整批未生效",
                        details={"batch_id": batch_id, "deleted_id": op.id},
                    )

        for op in batch.operations:
            if op.op == "create":
                obs = _insert_observation(
                    conn,
                    boat_id=op.boat_id,
                    kind=op.kind,
                    observed_at=op.observed_at,
                    source=op.source or batch.source,
                    note=op.note,
                    batch_id=batch_id,
                )
                applied["created"].append(obs)
                affected_ids.append(obs["id"])
            elif op.op == "update":
                changes = op.model_dump(exclude_unset=True, exclude={"op", "id"})
                sets: list[str] = []
                params: list[Any] = []
                for field in ("boat_id", "kind", "source", "note"):
                    if field in changes:
                        sets.append(f"{field} = ?")
                        params.append(changes[field])
                if "observed_at" in changes:
                    sets.append("observed_at = ?")
                    params.append(to_iso(parse_dt(changes["observed_at"])))
                if sets:
                    sets.append("updated_at = ?")
                    params.append(to_iso(now_utc()))
                    params.append(op.id)
                    conn.execute(
                        f"UPDATE observations SET {', '.join(sets)} WHERE id = ?", params
                    )
                obs = dict(
                    conn.execute(
                        "SELECT * FROM observations WHERE id = ?", (op.id,)
                    ).fetchone()
                )
                applied["updated"].append(obs)
                affected_ids.append(op.id)
            else:  # delete
                now = to_iso(now_utc())
                conn.execute(
                    "UPDATE observations SET deleted_at = ?, updated_at = ? "
                    "WHERE id = ? AND deleted_at IS NULL",
                    (now, now, op.id),
                )
                obs = dict(
                    conn.execute(
                        "SELECT * FROM observations WHERE id = ?", (op.id,)
                    ).fetchone()
                )
                applied["deleted"].append(
                    {"id": op.id, "deleted_at": obs["deleted_at"]}
                )
                affected_ids.append(op.id)

        conn.execute(
            "INSERT INTO observation_batches (batch_id, source, note, ops_count, ops_json, applied_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (
                batch_id,
                batch.source,
                batch.note,
                len(batch.operations),
                batch.model_dump_json(),
                to_iso(now_utc()),
            ),
        )

    return {
        "batch_id": batch_id,
        "ops_count": len(batch.operations),
        "applied": applied,
        "affected_ids": affected_ids,
    }


def get_batch(conn, batch_id: str) -> dict[str, Any]:
    row = conn.execute(
        "SELECT * FROM observation_batches WHERE batch_id = ?", (batch_id,)
    ).fetchone()
    if row is None:
        raise NotFound("BATCH_NOT_FOUND", f"批次 {batch_id} 不存在")
    data = dict(row)
    parsed = json.loads(data.pop("ops_json"))
    # 入库的是整个 BatchIn 请求；对外只暴露操作列表，同时保留批次级参数
    data["operations"] = parsed.get("operations", parsed) if isinstance(parsed, dict) else parsed
    data["request_source"] = parsed.get("source") if isinstance(parsed, dict) else None
    data["request_note"] = parsed.get("note") if isinstance(parsed, dict) else None
    return data


def list_batches(conn, limit: int = 50) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT batch_id, source, note, ops_count, applied_at "
        "FROM observation_batches ORDER BY applied_at DESC, rowid DESC LIMIT ?",
        (limit,),
    ).fetchall()
    return [dict(r) for r in rows]


# ---------------------------------------------------------------- 判定与评估

def _restart_from(ret_obs: list[dict[str, Any]], out_obs: list[dict[str, Any]]) -> dict[str, Any] | None:
    """退回后首次向赛道过线。

    对每条 outward（按事件时间升序），找时间不晚于它的最近一条 return；
    第一条存在前置 return 的 outward 即重新起航时刻。
    """
    ret_times = [(parse_dt(o["observed_at"]), o) for o in ret_obs]
    for crossing in out_obs:
        crossing_dt = parse_dt(crossing["observed_at"])
        prior = [(rt, ro) for rt, ro in ret_times if rt <= crossing_dt]
        if prior:
            _return_dt, return_obs = max(prior, key=lambda item: item[0])
            return {
                "restart_at": crossing["observed_at"],
                "return_at": return_obs["observed_at"],
                "crossing_observation_id": crossing["id"],
                "return_observation_id": return_obs["id"],
            }
    return None


def evaluate_recall(conn, race: dict[str, Any] | None = None) -> dict[str, Any]:
    """按当前名单与有效观察，结合服务端时间计算降旗条件与各船判定。"""
    race = race or require_race(conn)
    server_dt = now_utc()
    server_time = to_iso(server_dt)

    start_dt = parse_dt(race["start_time"]) if race.get("start_time") else None
    elapsed = (server_dt - start_dt).total_seconds() if start_dt is not None else None
    time_met = elapsed is not None and elapsed >= LOWER_TIME_LIMIT_SECONDS

    boats = list_active_ocs(conn)
    obs_rows = list_observations(conn)
    by_boat: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for obs in obs_rows:
        by_boat[obs["boat_id"]].append(obs)

    boat_reports: list[dict[str, Any]] = []
    not_returned: list[str] = []
    for boat in boats:
        bid = boat["boat_id"]
        boat_obs = by_boat.get(bid, [])
        ret_obs = sorted(
            [o for o in boat_obs if o["kind"] == "return"],
            key=lambda o: (parse_dt(o["observed_at"]), o["created_at"], o["id"]),
        )
        out_obs = sorted(
            [o for o in boat_obs if o["kind"] == "outward"],
            key=lambda o: (parse_dt(o["observed_at"]), o["created_at"], o["id"]),
        )
        returned = len(ret_obs) > 0
        if not returned:
            not_returned.append(bid)
        restart = _restart_from(ret_obs, out_obs)
        boat_reports.append(
            {
                "boat_id": bid,
                "note": boat.get("note"),
                "added_at": boat.get("added_at"),
                "returned": returned,
                "return_count": len(ret_obs),
                "first_return_at": ret_obs[0]["observed_at"] if ret_obs else None,
                "last_return_at": ret_obs[-1]["observed_at"] if ret_obs else None,
                "return_observations": [
                    {
                        "id": o["id"],
                        "observed_at": o["observed_at"],
                        "source": o["source"],
                        "batch_id": o["batch_id"],
                        "note": o["note"],
                    }
                    for o in ret_obs
                ],
                "restart": restart,
            }
        )

    all_returned = len(boats) > 0 and not not_returned
    return {
        "server_time": server_time,
        "start_time": race.get("start_time"),
        "elapsed_seconds": round(elapsed, 3) if elapsed is not None else None,
        "time_limit_seconds": LOWER_TIME_LIMIT_SECONDS,
        "time_condition_met": bool(time_met),
        "ocs_boat_count": len(boats),
        "all_returned_condition_met": bool(all_returned),
        "conditions_met": bool(time_met or all_returned),
        "not_returned": not_returned,
        "boats": boat_reports,
    }


# ---------------------------------------------------------------- 降旗凭条

def _log_attempt(
    conn,
    *,
    outcome: str,
    idempotency_key: str | None,
    reason: str | None,
    detail: Any,
    receipt_id: str | None,
) -> None:
    conn.execute(
        "INSERT INTO flag_attempts "
        "(at, outcome, idempotency_key, reason, detail_json, receipt_id) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (
            to_iso(now_utc()),
            outcome,
            idempotency_key,
            reason,
            json.dumps(detail, ensure_ascii=False, default=str),
            receipt_id,
        ),
    )


def receipt_to_dict(row: dict[str, Any]) -> dict[str, Any]:
    data = dict(row)
    data["reason_detail"] = json.loads(data.pop("reason_detail"))
    data["snapshot"] = json.loads(data.pop("snapshot_json"))
    return data


def get_receipt(conn, receipt_id: str) -> dict[str, Any]:
    row = conn.execute(
        "SELECT * FROM lowering_receipts WHERE id = ?", (receipt_id,)
    ).fetchone()
    if row is None:
        raise NotFound("RECEIPT_NOT_FOUND", f"降旗凭条 {receipt_id} 不存在")
    return receipt_to_dict(dict(row))


def get_original_receipt(conn) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT * FROM lowering_receipts ORDER BY created_at ASC, rowid ASC LIMIT 1"
    ).fetchone()
    return receipt_to_dict(dict(row)) if row else None


def list_receipts(conn) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM lowering_receipts ORDER BY created_at ASC, rowid ASC"
    ).fetchall()
    return [receipt_to_dict(dict(r)) for r in rows]


def list_attempts(conn, limit: int = 100) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM flag_attempts ORDER BY id DESC LIMIT ?", (limit,)
    ).fetchall()
    result = []
    for r in rows:
        d = dict(r)
        if d.get("detail_json"):
            d["detail"] = json.loads(d.pop("detail_json"))
        else:
            d.pop("detail_json", None)
        result.append(d)
    return result


def confirm_lowering(conn, payload: LowerIn) -> tuple[dict[str, Any], bool]:
    """确认降旗。返回 (凭条, 是否为重放原凭条)。

    整个查重+评估+入账在 BEGIN IMMEDIATE 事务内完成，保证并发重报
    不会产生第二条凭条。拒绝路径先落裁定日志再提交，然后抛错。
    """
    key = (payload.idempotency_key or "").strip() or None
    conn.execute("BEGIN IMMEDIATE")
    try:
        # 1) 同幂等键重报 -> 原凭条
        if key is not None:
            row = conn.execute(
                "SELECT * FROM lowering_receipts WHERE idempotency_key = ?", (key,)
            ).fetchone()
            if row is not None:
                _log_attempt(
                    conn,
                    outcome="replayed",
                    idempotency_key=key,
                    reason=row["reason"],
                    detail={"via": "idempotency_key", "receipt_id": row["id"]},
                    receipt_id=row["id"],
                )
                conn.execute("COMMIT")
                return receipt_to_dict(dict(row)), True

        # 2) 单场已有原凭条（任何重报，即使换了键）-> 原凭条，理由与所据观察冻结
        row = conn.execute(
            "SELECT * FROM lowering_receipts ORDER BY created_at ASC, rowid ASC LIMIT 1"
        ).fetchone()
        if row is not None:
            _log_attempt(
                conn,
                outcome="replayed",
                idempotency_key=key,
                reason=row["reason"],
                detail={"via": "original_receipt", "receipt_id": row["id"]},
                receipt_id=row["id"],
            )
            conn.execute("COMMIT")
            return receipt_to_dict(dict(row)), True

        # 3) 首次确认：校验发令时刻
        race = require_race(conn)
        if not race.get("start_time"):
            detail = {"server_time": to_iso(now_utc()), "blocked_reason": "start_time_missing"}
            _log_attempt(
                conn,
                outcome="rejected",
                idempotency_key=key,
                reason="RACE_START_NOT_SET",
                detail=detail,
                receipt_id=None,
            )
            conn.execute("COMMIT")
            raise ApiError(
                409,
                "RACE_START_NOT_SET",
                "尚未登记发令时刻，无法确认降旗；个别召回旗维持挂旗",
                details=detail,
            )

        # 4) 按入账前的当前名单/观察/服务端时间评估条件
        evaluation = evaluate_recall(conn, race)
        if not evaluation["conditions_met"]:
            _log_attempt(
                conn,
                outcome="rejected",
                idempotency_key=key,
                reason="CONDITIONS_NOT_MET",
                detail=evaluation,
                receipt_id=None,
            )
            conn.execute("COMMIT")
            raise ApiError(
                409,
                "CONDITIONS_NOT_MET",
                "降旗条件尚未满足（需发令满 4 分钟，或抢线船全部退回）；请求退回，个别召回旗维持挂旗",
                details=evaluation,
            )

        # 5) 条件满足：生成不可变凭条并把挂旗状态改为 lowered
        if evaluation["time_condition_met"] and evaluation["all_returned_condition_met"]:
            reason = "both"
            reason_summary = "发令已满 4 分钟，且全部抢线船均已退回"
        elif evaluation["time_condition_met"]:
            reason = "time_4min"
            reason_summary = "发令已满 4 分钟（服务端时间为准）"
        else:
            reason = "all_returned"
            reason_summary = "抢线名单中的船只均已登记退回观察"

        receipt_id = new_id("rcp")
        confirmed_at = evaluation["server_time"]
        snapshot = {
            "rule": "降旗以确认入账时的名单、观察和服务端时间为准；此后更正不修改本凭条",
            "race": {
                "name": race.get("name"),
                "start_time": race.get("start_time"),
                "start_note": race.get("start_note"),
            },
            "confirmed_server_time": confirmed_at,
            "ocs_list": [
                {
                    "boat_id": b["boat_id"],
                    "note": b.get("note"),
                    "added_at": b.get("added_at"),
                }
                for b in list_active_ocs(conn)
            ],
            "observations": list_observations(conn),
            "evaluation": evaluation,
        }
        reason_detail = {
            "reason_code": reason,
            "summary": reason_summary,
            "time_condition_met": evaluation["time_condition_met"],
            "all_returned_condition_met": evaluation["all_returned_condition_met"],
            "elapsed_seconds": evaluation["elapsed_seconds"],
            "time_limit_seconds": LOWER_TIME_LIMIT_SECONDS,
            "not_returned": evaluation["not_returned"],
        }
        conn.execute(
            "INSERT INTO lowering_receipts "
            "(id, idempotency_key, confirmed_at, reason, reason_detail, snapshot_json, "
            " requested_by, request_note, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                receipt_id,
                key,
                confirmed_at,
                reason,
                json.dumps(reason_detail, ensure_ascii=False),
                json.dumps(snapshot, ensure_ascii=False, default=str),
                payload.confirmed_by,
                payload.note,
                to_iso(now_utc()),
            ),
        )
        conn.execute(
            "UPDATE race SET flag_state = 'lowered', lowered_at = ?, updated_at = ? WHERE id = 1",
            (confirmed_at, to_iso(now_utc())),
        )
        _log_attempt(
            conn,
            outcome="accepted",
            idempotency_key=key,
            reason=reason,
            detail=reason_detail,
            receipt_id=receipt_id,
        )
        conn.execute("COMMIT")
        return get_receipt(conn, receipt_id), False
    except ApiError:
        # 拒绝分支已自行 COMMIT 裁定日志；直接向上抛
        raise
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except Exception:
            pass
        raise


# ---------------------------------------------------------------- 完赛时限（终点关门）


class FinishClosingCache:
    """关门时刻核算结果的进程内复用缓存。

    键为相关表（race / ocs_boats / observations / finish_crossings）全部
    已入账内容的 sha256 指纹：数据与判定依据均未变时，连查不同帆号复用同一份
    全场核算结果；补记/撤销过线或更正发令、名单、召回观察等任何写入都会改变
    指纹，下一次查询在自己的读快照上重算并替换缓存。
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._fingerprint: str | None = None
        self._evaluation: dict[str, Any] | None = None
        self.hits = 0
        self.misses = 0

    def lookup(self, fingerprint: str) -> tuple[dict[str, Any] | None, bool]:
        with self._lock:
            if self._fingerprint == fingerprint and self._evaluation is not None:
                self.hits += 1
                return self._evaluation, True
            self.misses += 1
            return None, False

    def store(self, fingerprint: str, evaluation: dict[str, Any]) -> None:
        with self._lock:
            self._fingerprint = fingerprint
            self._evaluation = evaluation

    def clear(self) -> None:
        with self._lock:
            self._fingerprint = None
            self._evaluation = None
            self.hits = 0
            self.misses = 0

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {"hits": self.hits, "misses": self.misses}


finish_closing_cache = FinishClosingCache()


def create_finish_crossing(
    conn, *, boat_id: str, crossed_at: Any, source: str, note: str | None
) -> dict[str, Any]:
    """终点裁判按帆号登记一条终点过线；crossed_at 可任意倒序补记。"""
    boat_id = (boat_id or "").strip()
    if not boat_id:
        raise ApiError(422, "INVALID_BOAT_ID", "帆号不能为空")
    if source not in ("field", "video", "manual"):
        raise ApiError(422, "INVALID_SOURCE", f"过线来源非法: {source}")
    stamp = to_iso(parse_dt(crossed_at, now_utc()))
    now = to_iso(now_utc())
    crossing_id = new_id("fin")
    with transaction(conn):
        conn.execute(
            "INSERT INTO finish_crossings "
            "(id, boat_id, crossed_at, source, note, created_at, updated_at, revoked_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, NULL)",
            (crossing_id, boat_id, stamp, source, note, now, now),
        )
    return get_finish_crossing(conn, crossing_id)


def list_finish_crossings(
    conn, *, boat_id: str | None = None, include_revoked: bool = False
) -> list[dict[str, Any]]:
    sql = "SELECT * FROM finish_crossings WHERE 1=1"
    params: list[Any] = []
    if not include_revoked:
        sql += " AND revoked_at IS NULL"
    if boat_id is not None and boat_id.strip():
        sql += " AND boat_id = ?"
        params.append(boat_id.strip())
    sql += " ORDER BY crossed_at ASC, created_at ASC, id ASC"
    return [dict(r) for r in conn.execute(sql, params).fetchall()]


def get_finish_crossing(
    conn, crossing_id: str, *, include_revoked: bool = False
) -> dict[str, Any]:
    row = conn.execute(
        "SELECT * FROM finish_crossings WHERE id = ?", (crossing_id,)
    ).fetchone()
    if row is None or (row["revoked_at"] is not None and not include_revoked):
        raise NotFound(
            "FINISH_CROSSING_NOT_FOUND",
            f"终点过线记录 {crossing_id} 不存在或已撤销",
        )
    return dict(row)


def revoke_finish_crossing(conn, crossing_id: str) -> dict[str, Any]:
    """按记录号撤销一条终点过线（软撤销留痕）；重复/不存在 -> 404。"""
    now = to_iso(now_utc())
    with transaction(conn):
        cur = conn.execute(
            "UPDATE finish_crossings SET revoked_at = ?, updated_at = ? "
            "WHERE id = ? AND revoked_at IS NULL",
            (now, now, crossing_id),
        )
        if cur.rowcount == 0:
            raise NotFound(
                "FINISH_CROSSING_NOT_FOUND",
                f"终点过线记录 {crossing_id} 不存在或已撤销，无法重复撤销",
            )
    return get_finish_crossing(conn, crossing_id, include_revoked=True)


def _finish_basis_fingerprint(conn) -> str:
    """核算依据指纹：覆盖发令时刻与三类相关表的全部已入账内容。

    关门判定本身只依赖其中的时刻/状态字段，但响应还会回显备注、来源等
    展示字段，因此指纹取整表内容哈希：任何写入/更正都会改变指纹并触发重算；
    而判定依据与数据均未变的连续查询（如连查不同帆号）必然命中复用缓存。
    """
    race = get_race(conn) or {}
    ocs_rows = conn.execute("SELECT * FROM ocs_boats ORDER BY boat_id ASC").fetchall()
    obs_rows = conn.execute("SELECT * FROM observations ORDER BY id ASC").fetchall()
    fin_rows = conn.execute("SELECT * FROM finish_crossings ORDER BY id ASC").fetchall()
    payload = {
        "window_seconds": FINISH_WINDOW_SECONDS,
        "race": dict(race),
        "ocs": [dict(r) for r in ocs_rows],
        "observations": [dict(r) for r in obs_rows],
        "finish_crossings": [dict(r) for r in fin_rows],
    }
    blob = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def _finish_crossing_invalid_reasons(
    crossing_dt: Any, *, start_dt: Any, ocs_active: bool, restart: dict[str, Any] | None
) -> list[str]:
    """一条过线记录相对于当前判定依据的无效原因；空列表即“有效终点过线”。

    - 必须晚于发令时刻（发令后；发令未登记则全部无效）；
    - 在列抢线船还必须晚于当前判定的重新起航时刻；该船尚无重新起航
      判定（restart=null）时，其过线一律无效。
    比较均为严格“晚于”；关门窗口本身则是恰好到点也算（见分类）。
    """
    reasons: list[str] = []
    if start_dt is None:
        reasons.append(FINISH_REASON_START_NOT_SET)
    elif not crossing_dt > start_dt:
        reasons.append(FINISH_REASON_NOT_AFTER_START)
    if ocs_active:
        if restart is None:
            reasons.append(FINISH_REASON_RESTART_UNKNOWN)
        elif not crossing_dt > parse_dt(restart["restart_at"]):
            reasons.append(FINISH_REASON_NOT_AFTER_RESTART)
    return reasons


def _finish_crossing_entry(
    row: dict[str, Any], *, start_dt: Any, ocs_active: bool, restart: dict[str, Any] | None
) -> dict[str, Any]:
    crossing_dt = parse_dt(row["crossed_at"])
    reasons = _finish_crossing_invalid_reasons(
        crossing_dt, start_dt=start_dt, ocs_active=ocs_active, restart=restart
    )
    return {
        "id": row["id"],
        "boat_id": row["boat_id"],
        "crossed_at": row["crossed_at"],
        "source": row["source"],
        "note": row.get("note"),
        "created_at": row["created_at"],
        "valid": not reasons,
        "invalid_reasons": reasons,
    }


def evaluate_finish_fleet(conn) -> dict[str, Any]:
    """计算全场关门时刻与每艘船的结果（调用方须已开启读事务以固定快照）。

    规则：
    1. 每艘船取其“发令后、（在列抢线船还须）晚于当前重新起航时刻”的
       最早一条有效过线，该记录即该船所据过线记录号；
    2. 全场所有船的最早有效过线时刻 + 20 分钟 = 关门时刻；
       全场没有有效过线时关门时刻为 None；
    3. 每船所据过线时刻 <= 关门时刻（恰好到点含等号）-> 窗口内；
       晚于关门 -> 超时；没有有效过线 -> 暂无有效过线。
    全部基于当前已入账数据实时重算，因此补记/撤销或更正发令、名单、
    召回观察导致关门时刻变化后，所有船立即按新时限判定。
    """
    race = require_race(conn)
    start_dt = parse_dt(race["start_time"]) if race.get("start_time") else None

    active_ocs = list_active_ocs(conn)
    ocs_by_id = {b["boat_id"]: b for b in active_ocs}

    obs_by_boat: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for obs in list_observations(conn):
        obs_by_boat[obs["boat_id"]].append(obs)

    fin_by_boat: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in list_finish_crossings(conn):
        fin_by_boat[row["boat_id"]].append(row)

    # 舰队口径：当前在列抢线船 ∪ 有未撤销过线记录的帆号；
    # 任意其他帆号的单船查询由 get_boat_finish_result 合成空视图。
    boat_ids = sorted(set(ocs_by_id) | set(fin_by_boat))

    boat_data: list[dict[str, Any]] = []
    earliest_key: tuple[Any, str, str] | None = None
    earliest_bid: str | None = None
    earliest_entry: dict[str, Any] | None = None

    for bid in boat_ids:
        ocs_active = bid in ocs_by_id
        boat_obs = obs_by_boat.get(bid, [])
        if ocs_active:
            ret_obs = sorted(
                [o for o in boat_obs if o["kind"] == "return"],
                key=lambda o: (parse_dt(o["observed_at"]), o["created_at"], o["id"]),
            )
            out_obs = sorted(
                [o for o in boat_obs if o["kind"] == "outward"],
                key=lambda o: (parse_dt(o["observed_at"]), o["created_at"], o["id"]),
            )
            restart = _restart_from(ret_obs, out_obs)
        else:
            restart = None

        rows = sorted(
            fin_by_boat.get(bid, []),
            key=lambda r: (parse_dt(r["crossed_at"]), r["created_at"], r["id"]),
        )
        entries = [
            _finish_crossing_entry(
                r, start_dt=start_dt, ocs_active=ocs_active, restart=restart
            )
            for r in rows
        ]
        valid_entries = [e for e in entries if e["valid"]]
        basis = valid_entries[0] if valid_entries else None
        boat_data.append(
            {
                "boat_id": bid,
                "note": ocs_by_id.get(bid, {}).get("note") if ocs_active else None,
                "on_recall_list": ocs_active,
                "restart": restart,
                "entries": entries,
                "basis": basis,
            }
        )
        if basis is not None:
            key = (parse_dt(basis["crossed_at"]), basis["created_at"], basis["id"])
            if earliest_key is None or key < earliest_key:
                earliest_key = key
                earliest_bid = bid
                earliest_entry = basis

    if earliest_key is not None:
        closing_dt = earliest_key[0] + timedelta(seconds=FINISH_WINDOW_SECONDS)
        closing_at: str | None = to_iso(closing_dt)
        closing_basis: dict[str, Any] | None = {
            "boat_id": earliest_bid,
            "crossing_id": earliest_entry["id"],
            "crossed_at": earliest_entry["crossed_at"],
            "created_at": earliest_entry["created_at"],
        }
        earliest_valid_at = earliest_entry["crossed_at"]
    else:
        closing_dt = None
        closing_at = None
        closing_basis = None
        earliest_valid_at = None

    boat_views: list[dict[str, Any]] = []
    counts = {
        FINISH_STATUS_WITHIN: 0,
        FINISH_STATUS_OVERTIME: 0,
        FINISH_STATUS_NONE: 0,
    }
    for data in boat_data:
        basis = data["basis"]
        if basis is None or closing_dt is None:
            status = FINISH_STATUS_NONE
            within = False
            margin = None
            after = None
        else:
            basis_dt = parse_dt(basis["crossed_at"])
            margin_seconds = (closing_dt - basis_dt).total_seconds()
            # 恰好等于关门时刻也算窗口内（闭区间）。
            if basis_dt <= closing_dt:
                status = FINISH_STATUS_WITHIN
                within = True
                after = 0.0
            else:
                status = FINISH_STATUS_OVERTIME
                within = False
                after = (basis_dt - closing_dt).total_seconds()
            margin = round(margin_seconds, 3)
        counts[status] += 1
        boat_views.append(
            {
                "boat_id": data["boat_id"],
                "note": data["note"],
                "on_recall_list": data["on_recall_list"],
                "restart": data["restart"],
                "basis_crossing_id": basis["id"] if basis else None,
                "basis_crossed_at": basis["crossed_at"] if basis else None,
                "result_status": status,
                "result_label": FINISH_STATUS_LABELS[status],
                "within_window": within,
                "window_margin_seconds": margin,
                "seconds_after_closing": round(after, 3) if after is not None else None,
                "active_crossing_count": len(data["entries"]),
                "valid_crossing_count": len([e for e in data["entries"] if e["valid"]]),
                "crossings": data["entries"],
            }
        )

    return {
        "start_time": race.get("start_time"),
        "window_seconds": FINISH_WINDOW_SECONDS,
        "closing_at": closing_at,
        "closing_basis": closing_basis,
        "earliest_valid_crossing_at": earliest_valid_at,
        "counts": {
            "boats": len(boat_views),
            "within_window": counts[FINISH_STATUS_WITHIN],
            "overtime": counts[FINISH_STATUS_OVERTIME],
            "no_valid_finish": counts[FINISH_STATUS_NONE],
        },
        "boats": boat_views,
    }


def get_finish_evaluation(conn) -> tuple[dict[str, Any], dict[str, Any]]:
    """在同一个读事务快照内完成指纹与核算；依据未变时复用缓存结果。

    显式 BEGIN 的延迟读事务在 WAL 下不会阻塞终点报线的写事务，反之亦然；
    事务内所有 SELECT 看到同一快照，因此单次查询的关门时刻与各船判定
    基于同一份已入账数据。
    """
    conn.execute("BEGIN")
    try:
        fingerprint = _finish_basis_fingerprint(conn)
        cached, reused = finish_closing_cache.lookup(fingerprint)
        if cached is None:
            evaluation = evaluate_finish_fleet(conn)
            finish_closing_cache.store(fingerprint, evaluation)
        else:
            evaluation = cached
        conn.execute("COMMIT")
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    stats = finish_closing_cache.stats()
    cache_info = {
        "reused": reused,
        "hits": stats["hits"],
        "misses": stats["misses"],
        "fingerprint": fingerprint[:16],
    }
    return evaluation, cache_info


def _empty_finish_boat_view(boat_id: str) -> dict[str, Any]:
    return {
        "boat_id": boat_id,
        "note": None,
        "on_recall_list": False,
        "restart": None,
        "basis_crossing_id": None,
        "basis_crossed_at": None,
        "result_status": FINISH_STATUS_NONE,
        "result_label": FINISH_STATUS_LABELS[FINISH_STATUS_NONE],
        "within_window": False,
        "window_margin_seconds": None,
        "seconds_after_closing": None,
        "active_crossing_count": 0,
        "valid_crossing_count": 0,
        "crossings": [],
    }


def get_boat_finish_result(conn, boat_id: str) -> dict[str, Any]:
    """按帆号查询：所据过线记录号、统一关门时刻与窗口/超时/无有效过线结果。"""
    boat_id = (boat_id or "").strip()
    if not boat_id:
        raise ApiError(422, "INVALID_BOAT_ID", "帆号不能为空")
    evaluation, cache_info = get_finish_evaluation(conn)
    view = next((b for b in evaluation["boats"] if b["boat_id"] == boat_id), None)
    if view is None:
        # 该帆号既无有效过线也不在当前名单：仍按同一份关门核算返回“暂无有效过线”。
        view = _empty_finish_boat_view(boat_id)
    return {
        "server_time": to_iso(now_utc()),
        "start_time": evaluation["start_time"],
        "window_seconds": evaluation["window_seconds"],
        "boat_id": boat_id,
        "result_status": view["result_status"],
        "result_label": view["result_label"],
        "basis_crossing_id": view["basis_crossing_id"],
        "basis_crossed_at": view["basis_crossed_at"],
        "closing_at": evaluation["closing_at"],
        "closing_basis": evaluation["closing_basis"],
        "boat": view,
        "closing_cache": cache_info,
    }


def get_finish_closing(conn) -> dict[str, Any]:
    """全场关门时刻、所据最早有效过线与全部船判定。"""
    evaluation, cache_info = get_finish_evaluation(conn)
    return {
        "server_time": to_iso(now_utc()),
        "start_time": evaluation["start_time"],
        "window_seconds": evaluation["window_seconds"],
        "closing_at": evaluation["closing_at"],
        "closing_basis": evaluation["closing_basis"],
        "earliest_valid_crossing_at": evaluation["earliest_valid_crossing_at"],
        "counts": evaluation["counts"],
        "boats": evaluation["boats"],
        "closing_cache": cache_info,
    }


def list_finish_results(conn, boat_id: str | None = None) -> dict[str, Any]:
    """全部帆号的完赛结果；带 boat_id 时等价于单船查询的响应结构。"""
    if boat_id is not None and boat_id.strip():
        return get_boat_finish_result(conn, boat_id)
    evaluation, cache_info = get_finish_evaluation(conn)
    return {
        "server_time": to_iso(now_utc()),
        "start_time": evaluation["start_time"],
        "window_seconds": evaluation["window_seconds"],
        "closing_at": evaluation["closing_at"],
        "closing_basis": evaluation["closing_basis"],
        "earliest_valid_crossing_at": evaluation["earliest_valid_crossing_at"],
        "counts": evaluation["counts"],
        "results": evaluation["boats"],
        "closing_cache": cache_info,
    }


# ---------------------------------------------------------------- 演示/核对辅助

def reset_all(conn) -> None:
    """清空单场全部业务数据并把 race 复位为未发令、挂旗状态（供演示/核对脚本）。"""
    with transaction(conn):
        for table in (
            "flag_attempts",
            "lowering_receipts",
            "observation_batches",
            "finish_crossings",
            "observations",
            "ocs_boats",
        ):
            conn.execute(f"DELETE FROM {table}")
        conn.execute(
            "DELETE FROM sqlite_sequence WHERE name IN ('flag_attempts')"
        )
        conn.execute(
            "UPDATE race SET start_time = NULL, start_note = NULL, "
            "flag_state = 'flying', lowered_at = NULL, updated_at = ? WHERE id = 1",
            (to_iso(now_utc()),),
        )
    # 数据已全部复位，关门核算缓存与计数一并清空（下次查询必然重算）。
    finish_closing_cache.clear()


def seed_demo() -> bool:
    """空库时播种演示赛：发令时刻=当前服务端时间，两艘示例抢线船，无观察。"""
    from .db import connect

    conn = connect()
    try:
        race = get_race(conn)
        boats = list_ocs_including_removed(conn)
        obs_count = conn.execute("SELECT COUNT(*) AS c FROM observations").fetchone()["c"]
        if race is not None and not race.get("start_time") and not boats and obs_count == 0:
            now = to_iso(now_utc())
            with transaction(conn):
                conn.execute(
                    "UPDATE race SET start_time = ?, updated_at = ? WHERE id = 1", (now, now)
                )
                for bid, note in (
                    ("GBR-1", "示例：发令时位于起航侧前方（抢线）"),
                    ("FRA-2", "示例：发令时位于起航侧前方（抢线）"),
                ):
                    conn.execute(
                        "INSERT INTO ocs_boats (boat_id, note, added_at, removed_at) "
                        "VALUES (?, ?, ?, NULL)",
                        (bid, note, now),
                    )
            return True
        return False
    finally:
        conn.close()
