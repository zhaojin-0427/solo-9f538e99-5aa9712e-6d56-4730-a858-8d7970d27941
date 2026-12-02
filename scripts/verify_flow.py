#!/usr/bin/env python3
"""单场召回 API 端到端核对脚本（仅用 Python 标准库）。

覆盖任务要求的关键路径：
  A. 倒序补记：先登“再次过线”，后补更早的“退回”，重新起航时刻随之确定；
     录像批次成批倒序补记；批次内任一操作失败则整批不生效。
  B. 降旗条件未到 -> 409 且维持挂旗；全部退回后首次确认 -> 原凭条；
     裁判批次改删使旧依据失效后，重报确认仍返回原凭条（理由/所据观察冻结），
     而实时起航判定随更正更新。
  C. 并发：批次写入与现场报退回/确认降旗同时进行，无 5xx、无丢失写、仅一条凭条。

用法：
  python3 scripts/verify_flow.py                 # 默认 http://127.0.0.1:8000
  BASE_URL=http://host:8000 python3 scripts/verify_flow.py
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib import error, request

BASE = (os.environ.get("BASE_URL") or (sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000")).rstrip("/")
UTC = timezone.utc
REPORT_PATH = Path(__file__).resolve().parent / "verify-report.json"

results: list[dict] = []


def check(name: str, cond: bool, detail: str = "") -> bool:
    results.append({"name": name, "ok": bool(cond), "detail": detail})
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f"  ::  {detail}" if detail else ""))
    return bool(cond)


def call(method: str, path: str, body=None, timeout: int = 30):
    url = BASE + path
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = request.Request(url, data=data, headers=headers, method=method)
    try:
        with request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else {})
    except error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"_raw": raw}
    except Exception as exc:  # 连接失败等
        return 0, {"_transport_error": f"{type(exc).__name__}: {exc}"}


def parse_ts(value: str | None) -> datetime | None:
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)


def iso(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S+00:00")


def near(actual: str | None, expected: datetime, tol: float = 1.5) -> bool:
    got = parse_ts(actual)
    return got is not None and abs((got - expected).total_seconds()) <= tol


def wait_health(attempts: int = 60) -> bool:
    for i in range(attempts):
        status, _ = call("GET", "/health", timeout=5)
        if status == 200:
            return True
        time.sleep(1)
    return False


def server_now() -> datetime:
    status, payload = call("GET", "/api/time")
    assert status == 200, f"/api/time failed: {status} {payload}"
    return parse_ts(payload["server_time"])  # type: ignore[return-value]


def reset() -> None:
    status, payload = call("POST", "/api/admin/reset")
    assert status == 200, f"reset failed: {status} {payload}"


# ---------------------------------------------------------------- 场景 A

def scenario_reverse_backfill() -> None:
    print("\n=== 场景 A：倒序补记与批次整批生效 ===")
    reset()
    t0 = server_now() - timedelta(seconds=600)

    s, p = call("POST", "/api/race/start", {"start_time": iso(t0), "note": "A 场景发令"})
    check("A0 登记发令时刻", s == 200 and near(p["race"]["start_time"], t0), f"status={s}")

    s, p = call("POST", "/api/recall/boats", {"boat_id": "REV-1", "note": "倒序补记船"})
    check("A1 登记抢线船 REV-1", s == 201, f"status={s} payload={p}")

    # 先登记“再次向赛道过线”（此时还没有退回记录）
    c1_at = t0 + timedelta(seconds=120)
    s, p = call("POST", "/api/observations", {
        "boat_id": "REV-1", "kind": "outward", "observed_at": iso(c1_at),
        "source": "field", "note": "先报过线",
    })
    c1 = p.get("observation", {}).get("id")
    check("A2 先登记 outward@+120s", s == 201 and bool(c1), f"status={s}")

    s, p = call("GET", "/api/scoring/restart-times")
    boat = next((b for b in p["boats"] if b["boat_id"] == "REV-1"), None)
    check("A3 尚无退回时重新起航为空", s == 200 and boat is not None and boat["restart"] is None,
          f"boat={boat}")

    # 倒序补记更早的退回时刻 +60s
    r1_at = t0 + timedelta(seconds=60)
    s, p = call("POST", "/api/observations", {
        "boat_id": "REV-1", "kind": "return", "observed_at": iso(r1_at),
        "source": "field", "note": "后补退回（更早时刻）",
    })
    r1 = p.get("observation", {}).get("id")
    check("A4 倒序补记 return@+60s", s == 201 and bool(r1), f"status={s}")

    s, p = call("GET", "/api/scoring/restart-times")
    boat = next(b for b in p["boats"] if b["boat_id"] == "REV-1")
    restart = boat["restart"]
    check("A5 重新起航=退回后首次过线 @+120s",
          restart is not None and near(restart["restart_at"], c1_at)
          and near(restart["return_at"], r1_at)
          and restart["crossing_observation_id"] == c1,
          f"restart={restart}")

    # 录像批次成批补记（独立船 REV-2）：操作顺序刻意“先过线、后退回”，
    # 事件时刻 return@+50 早于 outward@+100，验证批次内乱序与整批生效。
    s, p = call("POST", "/api/recall/boats", {"boat_id": "REV-2", "note": "批次补记船"})
    check("A6a 登记批次船 REV-2", s == 201, f"status={s}")
    r2_at, c2_at = t0 + timedelta(seconds=50), t0 + timedelta(seconds=100)
    s, p = call("POST", "/api/observations/batch", {
        "source": "video", "note": "录像核对批次 A",
        "operations": [
            {"op": "create", "boat_id": "REV-2", "kind": "outward", "observed_at": iso(c2_at)},
            {"op": "create", "boat_id": "REV-2", "kind": "return", "observed_at": iso(r2_at)},
        ],
    })
    batch_id = p.get("batch_id")
    check("A6 录像批次成批补记 2 条", s == 200 and p.get("ops_count") == 2
          and len(p["applied"]["created"]) == 2 and bool(batch_id), f"status={s}")

    s, p = call("GET", f"/api/observation-batches/{batch_id}")
    check("A7 批次凭证可查且保留原始操作",
          s == 200 and p["batch"]["ops_count"] == 2
          and len(p["batch"]["operations"]) == 2
          and {o["op"] for o in p["batch"]["operations"]} == {"create"},
          f"status={s} ops={p.get('batch', {}).get('operations')}")

    s, p = call("GET", "/api/scoring/restart-times")
    boat = next(b for b in p["boats"] if b["boat_id"] == "REV-2")
    restart = boat["restart"]
    check("A8 批次乱序补记后 REV-2 重新起航=退回(@+50)后首次过线(@+100)",
          restart is not None and near(restart["restart_at"], c2_at)
          and near(restart["return_at"], r2_at),
          f"restart={restart}")

    # 整批失败：一条合法 create + 一条目标不存在的 delete -> 全部不生效
    s_before, p_before = call("GET", "/api/observations?boat_id=REV-1")
    count_before = p_before["count"]
    s, p = call("POST", "/api/observations/batch", {
        "source": "video",
        "operations": [
            {"op": "create", "boat_id": "REV-1", "kind": "return",
             "observed_at": iso(t0 + timedelta(seconds=15))},
            {"op": "delete", "id": "obs_does_not_exist_0000"},
        ],
    })
    check("A9 批次含无效删除时返回 404 且错误码明确",
          s == 404 and p.get("error", {}).get("code") == "BATCH_TARGET_NOT_FOUND",
          f"status={s} code={p.get('error', {}).get('code')}")

    s_after, p_after = call("GET", "/api/observations?boat_id=REV-1")
    check("A10 失败批次整体回滚（合法 create 也未入账）",
          s_after == 200 and p_after["count"] == count_before,
          f"before={count_before} after={p_after.get('count')}")


# ---------------------------------------------------------------- 场景 B

def scenario_receipt_invalidated_basis() -> None:
    print("\n=== 场景 B：条件未到拒绝 -> 确认 -> 旧依据失效后重报原凭条 ===")
    reset()
    now0 = server_now()
    t0 = now0 - timedelta(seconds=40)  # 整个场景期间发令不满 4 分钟

    s, p = call("POST", "/api/race/start", {"start_time": iso(t0), "note": "B 场景发令"})
    check("B0 登记发令（40 秒前，4 分钟条件未到）", s == 200, f"status={s}")

    for bid in ("B-1", "B-2"):
        s, p = call("POST", "/api/recall/boats", {"boat_id": bid})
        check(f"B1 登记抢线船 {bid}", s == 201, f"status={s}")

    key = "verify-b-key-0001"
    s, p = call("POST", "/api/flag/lower", {"idempotency_key": key, "confirmed_by": "verify-flow"})
    err = p.get("error", {})
    check("B2 条件未到确认降旗被退回 409",
          s == 409 and err.get("code") == "CONDITIONS_NOT_MET",
          f"status={s} code={err.get('code')}")
    check("B2b 退回详情列出未退回船且时间条件未满足",
          err.get("details", {}).get("not_returned") == ["B-1", "B-2"]
          and err["details"].get("time_condition_met") is False,
          f"details={err.get('details')}")

    s, p = call("GET", "/api/flag/status")
    check("B3 拒绝后维持挂旗且无凭条",
          s == 200 and p["flag_state"] == "flying" and p["receipt"] is None,
          f"flag={p.get('flag_state')} receipt={p.get('receipt')}")
    s, _ = call("GET", "/api/flag/receipt")
    check("B3b 原凭条端点 404", s == 404, f"status={s}")

    # 现场陆续报退回与再次过线
    def add(bid, kind, off, note=""):
        return call("POST", "/api/observations", {
            "boat_id": bid, "kind": kind,
            "observed_at": iso(t0 + timedelta(seconds=off)),
            "source": "field", "note": note,
        })[1]["observation"]["id"]

    r_b1 = add("B-1", "return", 10, "B1 退回")
    c_b1 = add("B-1", "outward", 20, "B1 再次过线")
    r_b2 = add("B-2", "return", 15, "B2 退回")
    c_b2 = add("B-2", "outward", 25, "B2 再次过线")

    s, p = call("GET", "/api/recall/return-status")
    check("B4 两船均退回 -> all_returned",
          s == 200 and p["all_returned_condition_met"] is True
          and p["not_returned"] == [] and p["conditions_met"] is True,
          f"not_returned={p.get('not_returned')} elapsed={p.get('elapsed_seconds')}")

    s, p = call("GET", "/api/scoring/restart-times")
    by_id = {b["boat_id"]: b for b in p["boats"]}
    check("B5 成绩员看到 B-1/B-2 重新起航时刻",
          near(by_id["B-1"]["restart"]["restart_at"], t0 + timedelta(seconds=20))
          and near(by_id["B-2"]["restart"]["restart_at"], t0 + timedelta(seconds=25)),
          f"restarts={ {k: v['restart'] for k, v in by_id.items()} }")

    # 首次确认降旗（依据=全部退回；时间条件仍未到）
    s, p = call("POST", "/api/flag/lower", {
        "idempotency_key": key, "confirmed_by": "verify-flow", "note": "首次确认",
    })
    check("B6 首次确认降旗成功 201",
          s == 201 and p.get("replayed") is False and bool(p["receipt"]["id"]),
          f"status={s} payload={p if s != 201 else ''}")
    receipt = p["receipt"]
    rid = receipt["id"]
    check("B7 凭条理由=all_returned 且记录服务端入账时间",
          receipt["reason"] == "all_returned"
          and near(receipt["confirmed_at"], server_now(), tol=10),
          f"reason={receipt['reason']} confirmed_at={receipt['confirmed_at']}")
    snap = receipt["snapshot"]
    snap_obs_ids = {o["id"] for o in snap["observations"]}
    snap_boat_ids = {b["boat_id"] for b in snap["ocs_list"]}
    check("B8 凭条冻结入账时名单与全部所据观察",
          snap_boat_ids == {"B-1", "B-2"}
          and {r_b1, c_b1, r_b2, c_b2} <= snap_obs_ids
          and snap["confirmed_server_time"] == receipt["confirmed_at"],
          f"boats={snap_boat_ids} obs={snap_obs_ids}")

    # 裁判核对录像批次：整批删除 B-2 的退回（旧依据失效）+ 修正 B-1 退回时刻/来源
    s, p = call("POST", "/api/observations/batch", {
        "source": "video", "note": "裁判核对后整批更正",
        "operations": [
            {"op": "delete", "id": r_b2},
            {"op": "update", "id": r_b1, "observed_at": iso(t0 + timedelta(seconds=12)),
             "source": "video", "note": "裁判核对：退回时刻由 +10s 修正为 +12s"},
        ],
    })
    check("B9 裁判批次改删整批生效（1 删 1 改）",
          s == 200 and len(p["applied"]["deleted"]) == 1
          and len(p["applied"]["updated"]) == 1 and p["batch_id"],
          f"status={s}")
    batch_corr = p["batch_id"]

    s, p = call("GET", "/api/recall/return-status")
    check("B10 更正后实时评估：B-2 未退回（旧依据失效）",
          p["all_returned_condition_met"] is False and p["not_returned"] == ["B-2"]
          and p["time_condition_met"] is False,
          f"not_returned={p.get('not_returned')} time_met={p.get('time_condition_met')} elapsed={p.get('elapsed_seconds')}")

    s, p = call("GET", "/api/scoring/restart-times")
    by_id = {b["boat_id"]: b for b in p["boats"]}
    check("B11 更正仍更新起航判定：B-2 重启消失；B-1 依修正后退回 +12s 仍取 +20s",
          by_id["B-2"]["restart"] is None
          and by_id["B-1"]["restart"] is not None
          and near(by_id["B-1"]["restart"]["return_at"], t0 + timedelta(seconds=12))
          and near(by_id["B-1"]["restart"]["restart_at"], t0 + timedelta(seconds=20))
          and by_id["B-1"]["restart"]["return_observation_id"] == r_b1,
          f"B1={by_id['B-1']['restart']} B2={by_id['B-2']['restart']}")

    s, p = call("GET", "/api/flag/status")
    check("B12 旗仍为 lowered（以入账凭条为准），但实时条件已不满足",
          p["flag_state"] == "lowered" and p["receipt"]["id"] == rid
          and p["conditions"]["conditions_met"] is False,
          f"flag={p['flag_state']} receipt={p['receipt']['id'] if p.get('receipt') else None}")

    # 旧依据失效后重报同一确认（同幂等键）-> 原凭条
    s, p = call("POST", "/api/flag/lower", {
        "idempotency_key": key, "confirmed_by": "later-reporter", "note": "重报",
    })
    r2 = p.get("receipt", {})
    check("B13 旧依据失效后重报返回原凭条 200/replayed",
          s == 200 and p.get("replayed") is True and r2.get("id") == rid,
          f"status={s} replayed={p.get('replayed')} id={r2.get('id')}")
    check("B14 原凭条理由与冻结观察保持首次入账内容",
          r2.get("reason") == "all_returned"
          and r2.get("confirmed_at") == receipt["confirmed_at"]
          and r2.get("requested_by") == "verify-flow"
          and any(o["id"] == r_b2 and near(o["observed_at"], t0 + timedelta(seconds=15))
                  for o in r2["snapshot"]["observations"])
          and any(o["id"] == r_b1 and near(o["observed_at"], t0 + timedelta(seconds=10))
                  and o["source"] == "field"
                  for o in r2["snapshot"]["observations"]),
          "快照中的 r_b2=+15s、r_b1=+10s/field 应为首次入账原样")

    # 换一个新幂等键重报，仍返回同一条原凭条
    s, p = call("POST", "/api/flag/lower", {"idempotency_key": "verify-b-key-DIFFERENT"})
    check("B15 更换幂等键重报仍返回唯一原凭条",
          s == 200 and p.get("replayed") is True and p["receipt"]["id"] == rid,
          f"status={s} id={p.get('receipt', {}).get('id')}")

    s, p = call("GET", "/api/flag/receipt")
    check("B16 GET /api/flag/receipt 即原凭条", s == 200 and p["receipt"]["id"] == rid,
          f"status={s}")

    s, p = call("GET", "/api/flag/receipts")
    check("B17 凭条表始终只有一条", s == 200 and len(p["receipts"]) == 1,
          f"count={len(p.get('receipts', []))}")

    s, p = call("GET", "/api/flag/attempts")
    outcomes = [a["outcome"] for a in p["attempts"]]
    check("B18 裁定痕迹完整：含 rejected/accepted/replayed",
          "rejected" in outcomes and "accepted" in outcomes and outcomes.count("replayed") >= 2,
          f"outcomes={outcomes}")


# ---------------------------------------------------------------- 场景 D

def scenario_list_correction_and_time() -> None:
    print("\n=== 场景 D：单条改删、名单更正、四分钟时间条件 ===")

    # D0 单条 PATCH / DELETE 与软删除可见性
    reset()
    t0 = server_now() - timedelta(seconds=120)
    call("POST", "/api/race/start", {"start_time": iso(t0)})
    call("POST", "/api/recall/boats", {"boat_id": "CR-1"})
    s, p = call("POST", "/api/observations", {
        "boat_id": "CR-1", "kind": "return", "observed_at": iso(t0 + timedelta(seconds=10))})
    oid = p["observation"]["id"]
    s, p = call("PATCH", f"/api/observations/{oid}", {"note": "单条更正备注", "source": "manual"})
    check("D0a PATCH 单条观察生效", s == 200 and p["observation"]["note"] == "单条更正备注"
          and p["observation"]["source"] == "manual", f"status={s}")
    s, _ = call("DELETE", f"/api/observations/{oid}")
    check("D0b DELETE 单条观察成功", s == 200, f"status={s}")
    s, p = call("GET", "/api/observations?boat_id=CR-1")
    check("D0c 默认列表排除已删除", s == 200 and p["count"] == 0, f"count={p.get('count')}")
    s, p = call("GET", "/api/observations?boat_id=CR-1&include_deleted=true")
    check("D0d include_deleted 可见软删记录与 deleted_at",
          s == 200 and p["count"] == 1 and p["observations"][0]["deleted_at"],
          f"payload={p.get('observations')}")

    # D1 名单更正：D-2 未退回 -> 409；从名单移除 D-2 后，在列船全部退回 -> 可确认
    reset()
    t0 = server_now() - timedelta(seconds=30)
    call("POST", "/api/race/start", {"start_time": iso(t0)})
    s, p = call("PUT", "/api/recall/list", {"boats": [{"boat_id": "D-1", "note": "整单登记"}, "D-2"]})
    check("D1a PUT 整单替换名单为 D-1/D-2", s == 200 and {b["boat_id"] for b in p["boats"]} == {"D-1", "D-2"},
          f"status={s}")
    call("POST", "/api/observations", {"boat_id": "D-1", "kind": "return",
                                       "observed_at": iso(t0 + timedelta(seconds=10))})
    s, p = call("POST", "/api/flag/lower", {"idempotency_key": "d-key-1"})
    check("D1b D-2 未退回时确认被拒", s == 409 and p["error"]["code"] == "CONDITIONS_NOT_MET"
          and p["error"]["details"]["not_returned"] == ["D-2"], f"status={s}")
    s, p = call("DELETE", "/api/recall/boats/D-2")
    check("D1c 从名单更正移除 D-2", s == 200 and p["removed"] is True, f"status={s}")
    s, p = call("GET", "/api/recall/return-status")
    check("D1d 名单更正后在列船 D-1 已退回 -> 条件满足",
          p["all_returned_condition_met"] is True and p["not_returned"] == [],
          f"not_returned={p.get('not_returned')}")
    s, p = call("POST", "/api/flag/lower", {"idempotency_key": "d-key-1"})
    check("D1e 确认成功，凭条名单只含 D-1",
          s == 201 and p["receipt"]["reason"] == "all_returned"
          and {b["boat_id"] for b in p["receipt"]["snapshot"]["ocs_list"]} == {"D-1"},
          f"status={s} reason={p.get('receipt', {}).get('reason')}")
    rid_d1 = p["receipt"]["id"]
    # 之后又把 D-2 更正回名单：实时判定再次出现未退回，但原凭条不动
    s, p = call("PUT", "/api/recall/list", {"boats": ["D-1", "D-2"]})
    check("D1f 名单再次更正加回 D-2", s == 200 and len(p["boats"]) == 2, f"status={s}")
    s, p = call("GET", "/api/flag/status")
    check("D1g 实时评估变为 D-2 未退回，但旗仍 lowered 且原凭条不变",
          p["conditions"]["not_returned"] == ["D-2"] and p["flag_state"] == "lowered"
          and p["receipt"]["id"] == rid_d1, f"state={p['flag_state']}")
    s, p = call("POST", "/api/flag/lower", {})
    check("D1h 无参重报返回 D1 原凭条",
          s == 200 and p["replayed"] is True and p["receipt"]["id"] == rid_d1,
          f"status={s} id={p.get('receipt', {}).get('id')}")

    # D2 发令满 4 分钟：即使抢线船没有任何退回观察，也可按时间条件确认
    reset()
    t0 = server_now() - timedelta(seconds=300)
    call("POST", "/api/race/start", {"start_time": iso(t0)})
    call("POST", "/api/recall/boats", {"boat_id": "D-TIME"})
    s, p = call("POST", "/api/flag/lower", {"idempotency_key": "d-time-key"})
    check("D2a 满 4 分钟且无退回观察 -> reason=time_4min",
          s == 201 and p["receipt"]["reason"] == "time_4min"
          and p["receipt"]["reason_detail"]["time_condition_met"] is True
          and p["receipt"]["reason_detail"]["all_returned_condition_met"] is False,
          f"status={s} reason={p.get('receipt', {}).get('reason')}")
    s, p = call("POST", "/api/flag/lower", {"idempotency_key": "d-time-key"})
    check("D2b 同键重放原凭条", s == 200 and p["replayed"] is True
          and p["receipt"]["reason"] == "time_4min", f"status={s}")

    # D3 两个条件同时满足 -> reason=both
    reset()
    t0 = server_now() - timedelta(seconds=300)
    call("POST", "/api/race/start", {"start_time": iso(t0)})
    call("POST", "/api/recall/boats", {"boat_id": "D-BOTH"})
    call("POST", "/api/observations", {"boat_id": "D-BOTH", "kind": "return",
                                       "observed_at": iso(t0 + timedelta(seconds=60))})
    s, p = call("POST", "/api/flag/lower", {"idempotency_key": "d-both-key"})
    check("D3 时间与全部退回同时满足 -> reason=both",
          s == 201 and p["receipt"]["reason"] == "both",
          f"status={s} reason={p.get('receipt', {}).get('reason')}")


# ---------------------------------------------------------------- 场景 C

def scenario_concurrency() -> None:
    print("\n=== 场景 C：批次核对期间现场并发报退回/过线/确认 ===")
    reset()
    t0 = server_now() - timedelta(seconds=30)
    call("POST", "/api/race/start", {"start_time": iso(t0)})
    call("POST", "/api/recall/boats", {"boat_id": "C-1"})

    statuses: list[tuple[str, int]] = []
    transport_errors: list[str] = []
    create_ok = {"n": 0}
    lock = threading.Lock()

    def post_return(i: int):
        s, p = call("POST", "/api/observations", {
            "boat_id": "C-1", "kind": "return",
            "observed_at": iso(t0 + timedelta(seconds=5 + i)), "source": "field",
        })
        with lock:
            statuses.append(("return", s))
            if s == 201:
                create_ok["n"] += 1
            elif s == 0:
                transport_errors.append(str(p))

    def post_cross(i: int):
        s, p = call("POST", "/api/observations", {
            "boat_id": "C-1", "kind": "outward",
            "observed_at": iso(t0 + timedelta(seconds=10 + i)), "source": "field",
        })
        with lock:
            statuses.append(("outward", s))
            if s == 201:
                create_ok["n"] += 1
            elif s == 0:
                transport_errors.append(str(p))

    def post_lower(i: int):
        s, p = call("POST", "/api/flag/lower", {"idempotency_key": f"conc-key-{i}"})
        with lock:
            statuses.append(("lower", s))
            if s == 0:
                transport_errors.append(str(p))

    def post_batch():
        s, p = call("POST", "/api/observations/batch", {"operations": [
            {"op": "create", "boat_id": "C-1", "kind": "return",
             "observed_at": iso(t0 + timedelta(seconds=1))},
            {"op": "create", "boat_id": "C-1", "kind": "outward",
             "observed_at": iso(t0 + timedelta(seconds=28))},
        ]})
        with lock:
            statuses.append(("batch", s))
            if s == 200:
                create_ok["n"] += 2
            elif s == 0:
                transport_errors.append(str(p))

    def get_status():
        s, _ = call("GET", "/api/recall/return-status")
        with lock:
            statuses.append(("status", s))

    tasks = []
    with ThreadPoolExecutor(max_workers=14) as pool:
        for i in range(5):
            tasks.append(pool.submit(post_return, i))
            tasks.append(pool.submit(post_cross, i))
        for i in range(3):
            tasks.append(pool.submit(post_lower, i))
        tasks.append(pool.submit(post_batch))
        tasks.append(pool.submit(get_status))
        tasks.append(pool.submit(get_status))
        for fut in tasks:
            fut.result()

    bad_5xx = [k for k, s in statuses if s >= 500]
    lower_codes = sorted(s for k, s in statuses if k == "lower")
    check("C1 并发请求无传输错误、无 5xx",
          not transport_errors and not bad_5xx,
          f"transport_errors={transport_errors[:2]} 5xx={bad_5xx}")
    check("C2 并发降旗只可能是 201/200/409（条件竞争由事务串行化）",
          all(s in (200, 201, 409) for s in lower_codes), f"lower codes={lower_codes}")

    s, p = call("GET", "/api/observations?boat_id=C-1")
    check("C3 并发写入无丢失（记录数=成功创建数 12）",
          s == 200 and p["count"] == create_ok["n"] == 12,
          f"db_count={p.get('count')} create_ok={create_ok['n']}")

    # 收尾再确认一次：要么重放已有凭条，要么此刻条件满足首次入账
    s, p = call("POST", "/api/flag/lower")
    check("C4 收尾确认返回 200/201", s in (200, 201), f"status={s} payload={p}")
    s, p = call("GET", "/api/flag/receipts")
    check("C5 并发后单场仍只有一条原凭条", s == 200 and len(p["receipts"]) == 1,
          f"count={len(p.get('receipts', []))}")
    s, p = call("GET", "/api/flag/status")
    check("C6 最终挂旗状态为 lowered", s == 200 and p["flag_state"] == "lowered",
          f"flag={p.get('flag_state')}")


def main() -> int:
    print(f"BASE_URL = {BASE}")
    if not wait_health():
        print("服务健康检查失败：请先启动服务（docker compose up 或 uvicorn app.main:app）")
        return 2

    started = time.time()
    scenario_reverse_backfill()
    scenario_receipt_invalidated_basis()
    scenario_list_correction_and_time()
    scenario_concurrency()
    elapsed = time.time() - started

    passed = sum(1 for r in results if r["ok"])
    failed = len(results) - passed
    summary = {"base_url": BASE, "elapsed_seconds": round(elapsed, 2),
               "passed": passed, "failed": failed, "results": results}
    try:
        REPORT_PATH.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\n报告已写入 {REPORT_PATH}")
    except OSError:
        pass

    print(f"\n==== 核对结果：{passed} PASS / {failed} FAIL（{elapsed:.1f}s）====")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
