#!/usr/bin/env python3
"""完赛时限（终点关门）API 端到端核对脚本（仅用 Python 标准库）。

覆盖任务要求的全部关键语义：
  F0. /docs 与 /openapi.json 已暴露完赛端点；
  F1. 按帆号登记过线、每船取发令后最早有效过线、全场最早 +20 分钟关门、
      恰好到点算窗口内、窗口内/超时/暂无有效过线三态、未知帆号不 404；
  F2. 题目指定演示：倒序补记一条更早的“有效”过线后，原在窗口内的船变超时；
      且判定依据未变时连查不同帆号复用已算出的关门时刻（closing_cache.reused）；
  F3. 在列抢线船的过线须晚于现有重新起航时刻；更正发令时刻、抢线名单、
      召回观察都会使关门时刻改变并让其他船按新时限重判（双向级联）；
  F4. 按记录号撤销；撤销所据记录后关门时刻后移；全部撤销后关门时刻留空；
      重复撤销/不存在记录 404；
  F5. 倒序补记后的列表排序与兼容路径；
  F6. 并发：核算关门时刻期间终点报线仍可入账，无传输错误/5xx、无丢失写、
      每个响应内部关门时刻与所据过线严格自洽。

用法：
  python3 scripts/verify_finish.py                 # 默认 http://127.0.0.1:8000
  BASE_URL=http://host:8000 python3 scripts/verify_finish.py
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
WINDOW_SECONDS = 20 * 60
REPORT_PATH = Path(__file__).resolve().parent / "verify-finish-report.json"

results: list[dict] = []
_lock = threading.Lock()


def check(name: str, cond: bool, detail: str = "") -> bool:
    results.append({"name": name, "ok": bool(cond), "detail": str(detail)})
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
            if not raw:
                return resp.status, {}
            try:
                return resp.status, json.loads(raw)
            except json.JSONDecodeError:
                return resp.status, {"_raw": raw}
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


def ts_iso(t0: datetime, offset_seconds: int) -> str:
    return iso(t0 + timedelta(seconds=offset_seconds))


def dt_delta(actual: str | None, expected: datetime) -> float | None:
    got = parse_ts(actual)
    if got is None:
        return None
    return (got - expected).total_seconds()


def close_to(actual: str | None, expected: datetime, tol: float = 0.001) -> bool:
    d = dt_delta(actual, expected)
    return d is not None and abs(d) <= tol


def wait_health(attempts: int = 60) -> bool:
    for _ in range(attempts):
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


def set_start(t0: datetime, note: str = "finish-verify 发令") -> None:
    s, p = call("POST", "/api/race/start", {"start_time": iso(t0), "note": note})
    assert s == 200, f"start failed: {s} {p}"


def reg_crossing(t0: datetime, boat: str, offset: int, *, source: str = "field",
                 note: str | None = None) -> tuple[int, dict, str]:
    body = {"boat_id": boat, "crossed_at": ts_iso(t0, offset), "source": source}
    if note is not None:
        body["note"] = note
    s, p = call("POST", "/api/finish/crossings", body)
    return s, p, p.get("crossing", {}).get("id") if isinstance(p, dict) else None


def add_obs(t0: datetime, boat: str, kind: str, offset: int) -> str:
    s, p = call("POST", "/api/observations", {
        "boat_id": boat, "kind": kind, "observed_at": ts_iso(t0, offset),
        "source": "field",
    })
    assert s == 201, f"observation failed: {s} {p}"
    return p["observation"]["id"]


# ---------------------------------------------------------------- F0

def scenario_openapi() -> None:
    print("\n=== 场景 F0：/docs 与 OpenAPI 暴露完赛端点 ===")
    s, p = call("GET", "/openapi.json")
    paths = set(p.get("paths", {}).keys()) if isinstance(p, dict) else set()
    required = {
        "/api/finish/crossings",
        "/api/finish/crossings/{crossing_id}",
        "/api/finish/closing",
        "/api/finish/results",
        "/api/finish/results/{boat_id}",
    }
    check("F0a OpenAPI 含全部完赛主路径", s == 200 and required <= paths,
          f"missing={sorted(required - paths)}")
    s, p = call("GET", "/docs")
    raw = p.get("_raw", "") if isinstance(p, dict) else ""
    check("F0b /docs Swagger 页面可访问", s == 200 and "swagger" in raw.lower(),
          f"status={s} err={p.get('_transport_error') if isinstance(p, dict) else None}")


# ---------------------------------------------------------------- F1

def scenario_basic_window() -> None:
    print("\n=== 场景 F1：最早有效过线、20 分钟关门、恰好到点、三态结果 ===")
    reset()
    t0 = (server_now() - timedelta(seconds=3600)).replace(microsecond=0)
    set_start(t0)

    s, p, a = reg_crossing(t0, "F-A", 1800, note="全场最早")
    check("F1a 登记 F-A@+1800 返回 201 与 fin_ 记录号",
          s == 201 and isinstance(a, str) and a.startswith("fin_"), f"status={s} id={a}")
    s, p, b = reg_crossing(t0, "F-B", 1900)
    check("F1b 登记 F-B@+1900", s == 201 and bool(b), f"status={s}")
    s, p, edge = reg_crossing(t0, "F-EDGE", 3000)
    check("F1c 登记 F-EDGE@+3000（恰好=A+20min）", s == 201 and bool(edge), f"status={s}")
    s, p, late = reg_crossing(t0, "F-LATE", 3001)
    check("F1d 登记 F-LATE@+3001（关门后 1 秒）", s == 201 and bool(late), f"status={s}")

    s, p = call("GET", "/api/finish/closing")
    check("F1e 关门时刻=最早有效过线 F-A@+1800 + 20min = t0+3000",
          s == 200 and close_to(p.get("closing_at"), t0 + timedelta(seconds=3000))
          and p.get("closing_basis", {}).get("boat_id") == "F-A"
          and p.get("closing_basis", {}).get("crossing_id") == a,
          f"closing={p.get('closing_at')} basis={p.get('closing_basis')}")
    check("F1f 舰队计数：3 窗口内（含恰好到点）/1 超时",
          p.get("counts") == {"boats": 4, "within_window": 3, "overtime": 1,
                              "no_valid_finish": 0},
          f"counts={p.get('counts')}")

    s, p = call("GET", "/api/finish/results/F-EDGE")
    margin_edge = p["boat"].get("window_margin_seconds")
    check("F1g 恰好到关门时刻仍算窗口内（闭区间）",
          s == 200 and p.get("result_status") == "WITHIN_WINDOW"
          and p.get("result_label") == "窗口内"
          and p.get("basis_crossing_id") == edge
          and p["boat"]["within_window"] is True
          and margin_edge is not None and abs(margin_edge) < 0.01,
          f"status={p.get('result_status')} margin={margin_edge}")

    s, p = call("GET", "/api/finish/results/F-LATE")
    check("F1h 晚于关门 1 秒 -> 超时，所据为该船自身最早记录",
          s == 200 and p.get("result_status") == "OVERTIME"
          and p.get("result_label") == "超时" and p.get("basis_crossing_id") == late
          and abs((p["boat"]["window_margin_seconds"] or 0) + 1.0) < 0.01
          and abs(p["boat"]["seconds_after_closing"] - 1.0) < 0.01,
          f"view={p.get('boat')}")

    s, p = call("GET", "/api/finish/results/F-B")
    check("F1i F-B 窗口内且余量 1100 秒",
          s == 200 and p.get("result_status") == "WITHIN_WINDOW"
          and p.get("basis_crossing_id") == b
          and abs(p["boat"]["window_margin_seconds"] - 1100.0) < 0.01
          and close_to(p.get("closing_at"), t0 + timedelta(seconds=3000)),
          f"margin={p.get('boat', {}).get('window_margin_seconds')}")

    s, p = call("GET", "/api/finish/results/NO-SUCH-BOAT")
    check("F1j 从未登记的帆号返回 200 且为暂无有效过线，关门时刻仍给出",
          s == 200 and p.get("result_status") == "NO_VALID_FINISH"
          and p.get("result_label") == "暂无有效过线"
          and p.get("basis_crossing_id") is None
          and close_to(p.get("closing_at"), t0 + timedelta(seconds=3000)),
          f"payload={p}")

    s, p = call("GET", "/api/finish/results?boat_id=F-B")
    check("F1k GET /results?boat_id= 等价单船查询",
          s == 200 and p.get("boat_id") == "F-B" and p.get("basis_crossing_id") == b,
          f"status={s}")
    s, p = call("GET", "/api/finish/by-boat/F-LATE")
    check("F1l 兼容路径 /api/finish/by-boat/{帆号} 可用",
          s == 200 and p.get("result_status") == "OVERTIME", f"status={s}")
    s, p = call("GET", "/api/finish/crossings?boat_id=F-A")
    check("F1m 过线记录可按帆号过滤",
          s == 200 and p.get("count") == 1 and p["crossings"][0]["id"] == a,
          f"count={p.get('count')}")

    # 过线时刻恰好等于发令时刻：不属于“发令后”，判无效（严格晚于）
    s, p, at_start = reg_crossing(t0, "F-AT-START", 0)
    s, p = call("GET", "/api/finish/results/F-AT-START")
    reasons = p["boat"]["crossings"][0]["invalid_reasons"] if p.get("boat", {}).get("crossings") else []
    check("F1n 恰好发令时刻的过线不算“发令后” -> 暂无有效过线",
          s == 200 and p.get("result_status") == "NO_VALID_FINISH"
          and "CROSSING_NOT_AFTER_START" in reasons and at_start,
          f"reasons={reasons}")

    # 省略 crossed_at -> 服务端当前时间（与 /api/time 对齐，留 10s 容差）
    now_ref = server_now()
    s, p = call("POST", "/api/finish/crossings", {"boat_id": "F-SERVER-NOW", "source": "manual"})
    got = parse_ts(p.get("crossing", {}).get("crossed_at"))
    check("F1o 省略 crossed_at 取服务端当前时间",
          s == 201 and got is not None and abs((got - now_ref).total_seconds()) <= 10,
          f"crossed_at={p.get('crossing', {}).get('crossed_at')}")


# ---------------------------------------------------------------- F2 头条演示 + 缓存

def scenario_headline_backfill_and_cache() -> None:
    print("\n=== 场景 F2：补记更早有效过线 -> 原窗口内船变超时；连查复用关门时刻 ===")
    reset()  # reset 会清空关门缓存与计数
    t0 = (server_now() - timedelta(seconds=7200)).replace(microsecond=0)
    set_start(t0)

    s, p, old_id = reg_crossing(t0, "OLD", 3600, note="初始最早")
    check("F2a 初始登记 OLD@+3600", s == 201 and bool(old_id), f"status={s}")
    s, p, vic_id = reg_crossing(t0, "VIC", 4200, note="稍后过线的受害船")
    check("F2b 初始登记 VIC@+4200", s == 201 and bool(vic_id), f"status={s}")

    old_closing = t0 + timedelta(seconds=4800)   # OLD@3600 + 1200
    s, p_vic = call("GET", "/api/finish/results/VIC")
    check("F2c 补记前 VIC 在窗口内（关门=t0+4800，余量 +600s）",
          s == 200 and p_vic.get("result_status") == "WITHIN_WINDOW"
          and p_vic.get("basis_crossing_id") == vic_id
          and close_to(p_vic.get("closing_at"), old_closing)
          and abs(p_vic["boat"]["window_margin_seconds"] - 600.0) < 0.01,
          f"status={p_vic.get('result_status')} closing={p_vic.get('closing_at')}")
    check("F2d reset 后首次核算为缓存未命中 reused=false",
          p_vic.get("closing_cache", {}).get("reused") is False
          and p_vic["closing_cache"].get("misses", 0) >= 1,
          f"cache={p_vic.get('closing_cache')}")

    s, p_old = call("GET", "/api/finish/results/OLD")
    check("F2e 判定依据未变，连查不同帆号复用同一份关门时刻（reused=true）",
          s == 200 and p_old.get("closing_at") == p_vic.get("closing_at")
          and p_old.get("closing_cache", {}).get("reused") is True
          and p_old["closing_cache"].get("hits", 0) >= 1,
          f"old_cache={p_old.get('closing_cache')}")

    # 倒序补记一条更早的有效过线 NEW@+2900（非抢线船，仅需晚于发令）
    new_closing = t0 + timedelta(seconds=4100)   # NEW@2900 + 1200
    s, p, new_id = reg_crossing(t0, "NEW", 2900, note="倒序补记：更早的有效过线")
    check("F2f 倒序补记 NEW@+2900 入账", s == 201 and bool(new_id), f"status={s} {p}")

    s, p_vic2 = call("GET", "/api/finish/results/VIC")
    check("F2g 【题目演示核心】补记更早有效过线后，原在窗口内的 VIC 变为超时",
          s == 200 and p_vic2.get("result_status") == "OVERTIME"
          and p_vic2.get("result_label") == "超时"
          and p_vic2.get("basis_crossing_id") == vic_id
          and close_to(p_vic2.get("closing_at"), new_closing)
          and abs((p_vic2["boat"]["window_margin_seconds"] or 0) + 100.0) < 0.01,
          f"status={p_vic2.get('result_status')} closing={p_vic2.get('closing_at')} "
          f"margin={p_vic2.get('boat', {}).get('window_margin_seconds')}")
    check("F2h 依据指纹变化后重新核算（reused=false），而非沿用旧关门",
          p_vic2.get("closing_cache", {}).get("reused") is False
          and p_vic2.get("closing_at") != p_vic.get("closing_at"),
          f"cache={p_vic2.get('closing_cache')}")

    s, p_new = call("GET", "/api/finish/results/NEW")
    check("F2i 新最早船 NEW 成为关门所据记录",
          s == 200 and p_new.get("result_status") == "WITHIN_WINDOW"
          and p_new.get("basis_crossing_id") == new_id
          and p_new.get("closing_basis", {}).get("crossing_id") == new_id
          and close_to(p_new.get("closing_at"), new_closing),
          f"payload={p_new}")

    s, p_old2 = call("GET", "/api/finish/results/OLD")
    check("F2j OLD@+3600 仍在新窗口内（<= t0+4100）且再次复用新关门缓存",
          s == 200 and p_old2.get("result_status") == "WITHIN_WINDOW"
          and p_old2.get("closing_at") == p_vic2.get("closing_at")
          and p_old2.get("closing_cache", {}).get("reused") is True,
          f"status={p_old2.get('result_status')} cache={p_old2.get('closing_cache')}")

    s, p_close = call("GET", "/api/finish/closing")
    check("F2k 全场计数：NEW/OLD 窗口内 2 艘，VIC 超时 1 艘",
          s == 200 and p_close.get("counts") == {"boats": 3, "within_window": 2,
                                                  "overtime": 1, "no_valid_finish": 0}
          and p_close.get("closing_basis", {}).get("boat_id") == "NEW",
          f"counts={p_close.get('counts')} basis={p_close.get('closing_basis')}")


# ---------------------------------------------------------------- F3 OCS 级联

def scenario_ocs_gating_and_cascades() -> None:
    print("\n=== 场景 F3：抢线船重启约束 + 发令/名单/观察更正级联 ===")
    reset()
    t0 = (server_now() - timedelta(seconds=10800)).replace(microsecond=0)
    set_start(t0)

    s, p = call("PUT", "/api/recall/list", {"boats": ["O1", "O2"]})
    check("F3a 整单登记抢线名单 O1/O2", s == 200 and {b["boat_id"] for b in p["boats"]} == {"O1", "O2"},
          f"status={s}")
    r_o1, c_o1 = add_obs(t0, "O1", "return", 600), add_obs(t0, "O1", "outward", 900)
    r_o2, c_o2 = add_obs(t0, "O2", "return", 300), add_obs(t0, "O2", "outward", 500)
    check("F3b 两船召回观察入账（重启分别 +900/+500）", bool(r_o1 and c_o1 and r_o2 and c_o2), "")

    f2 = reg_crossing(t0, "O2", 2000)[2]
    f1 = reg_crossing(t0, "O1", 3000)[2]
    fv = reg_crossing(t0, "V", 3100)[2]
    s, p = call("GET", "/api/finish/closing")
    check("F3c 初始关门依 O2@+2000（重启+500 之后）= t0+3200，三船均窗口内",
          s == 200 and close_to(p.get("closing_at"), t0 + timedelta(seconds=3200))
          and p.get("closing_basis", {}).get("crossing_id") == f2
          and p.get("counts", {}).get("within_window") == 3,
          f"closing={p.get('closing_at')} counts={p.get('counts')}")

    # O3 在列但没有任何重新起航判定：其 @+2600 过线无效，不得提前关门
    s, _ = call("POST", "/api/recall/boats", {"boat_id": "O3"})
    f3 = reg_crossing(t0, "O3", 2600)[2]
    s, p = call("GET", "/api/finish/results/O3")
    crossing_view = next(c for c in p["boat"]["crossings"] if c["id"] == f3)
    check("F3d 在列抢线船无重启判定 -> 暂无有效过线，记录标 RESTART_NOT_DETERMINED",
          s == 200 and p.get("result_status") == "NO_VALID_FINISH"
          and p["boat"]["on_recall_list"] is True and p["boat"]["restart"] is None
          and p.get("basis_crossing_id") is None
          and crossing_view["valid"] is False
          and "RESTART_NOT_DETERMINED" in crossing_view["invalid_reasons"],
          f"view={p.get('boat')}")
    s, p = call("GET", "/api/finish/closing")
    check("F3e 更早但无效的 O3@+2600 不改变关门（仍依 O2=f2）",
          p.get("closing_basis", {}).get("crossing_id") == f2
          and close_to(p.get("closing_at"), t0 + timedelta(seconds=3200)),
          f"basis={p.get('closing_basis')}")

    # 更正发令时刻：发令后移到 t0+2500，O2@+2000 不再是“发令后”
    s, p = call("POST", "/api/race/start", {"start_time": ts_iso(t0, 2500), "note": "F3 更正发令"})
    check("F3f 更正发令时刻成功", s == 200 and close_to(p["race"]["start_time"], t0 + timedelta(seconds=2500)),
          f"status={s}")
    s, p = call("GET", "/api/finish/results/O2")
    cv2 = next(c for c in p["boat"]["crossings"] if c["id"] == f2)
    check("F3g 发令后移使 O2@+2000 失效（CROSSING_NOT_AFTER_START）-> 暂无有效过线",
          p.get("result_status") == "NO_VALID_FINISH" and p.get("basis_crossing_id") is None
          and "CROSSING_NOT_AFTER_START" in cv2["invalid_reasons"],
          f"reasons={cv2['invalid_reasons']}")
    s, p = call("GET", "/api/finish/closing")
    check("F3h 关门随之改依 O1@+3000 -> t0+4200（发令更正级联）",
          close_to(p.get("closing_at"), t0 + timedelta(seconds=4200))
          and p.get("closing_basis", {}).get("crossing_id") == f1,
          f"closing={p.get('closing_at')} basis={p.get('closing_basis')}")
    s, p = call("GET", "/api/finish/results/V")
    check("F3i 其他船 V@+3100 按新时限仍在窗口内（余量 1100s，所据为自身记录）",
          p.get("result_status") == "WITHIN_WINDOW" and p.get("basis_crossing_id") == fv
          and abs(p["boat"]["window_margin_seconds"] - 1100.0) < 0.01,
          f"margin={p.get('boat', {}).get('window_margin_seconds')}")

    # 更正抢线名单：把 O3 移除 -> 重启约束解除，f3@+2600（晚于新发令 +2500）生效
    s, p = call("DELETE", "/api/recall/boats/O3")
    check("F3j 从抢线名单移除 O3", s == 200 and p.get("removed") is True, f"status={s}")
    s, p = call("GET", "/api/finish/results/O3")
    check("F3k 移除名单后 O3 过线有效并成为最早 -> 窗口内，关门 t0+3800",
          p.get("result_status") == "WITHIN_WINDOW" and p.get("basis_crossing_id") == f3
          and p["boat"]["on_recall_list"] is False and p["boat"]["restart"] is None
          and close_to(p.get("closing_at"), t0 + timedelta(seconds=3800)),
          f"status={p.get('result_status')} closing={p.get('closing_at')}")
    s, p = call("GET", "/api/finish/closing")
    check("F3l 名单更正使关门时刻提前到 t0+3800（其他船按新时限判定）",
          close_to(p.get("closing_at"), t0 + timedelta(seconds=3800))
          and p.get("closing_basis", {}).get("crossing_id") == f3,
          f"closing={p.get('closing_at')}")

    # 重新列入 O3（无重启）-> f3 再次无效，关门恢复
    s, _ = call("POST", "/api/recall/boats", {"boat_id": "O3"})
    s, p = call("GET", "/api/finish/results/O3")
    check("F3m O3 重新列入名单且无重启 -> 再次暂无有效过线",
          p.get("result_status") == "NO_VALID_FINISH" and p["boat"]["on_recall_list"] is True,
          f"status={p.get('result_status')}")
    s, p = call("GET", "/api/finish/closing")
    check("F3n 关门恢复 t0+4200 依 O1（名单更正双向级联）",
          close_to(p.get("closing_at"), t0 + timedelta(seconds=4200))
          and p.get("closing_basis", {}).get("crossing_id") == f1,
          f"closing={p.get('closing_at')}")

    # 更正召回观察：为 O3 补 return@+2520/outward@+2550 -> 重启 +2550 < f3@+2600
    add_obs(t0, "O3", "return", 2520)
    c3 = add_obs(t0, "O3", "outward", 2550)
    s, p = call("GET", "/api/finish/results/O3")
    check("F3o 补召回观察后 O3 重启@+2550 早于过线@+2600 -> 有效，关门 t0+3800",
          p.get("result_status") == "WITHIN_WINDOW" and p.get("basis_crossing_id") == f3
          and p["boat"]["restart"] is not None
          and close_to(p["boat"]["restart"]["restart_at"], t0 + timedelta(seconds=2550))
          and close_to(p.get("closing_at"), t0 + timedelta(seconds=3800)),
          f"restart={p.get('boat', {}).get('restart')} closing={p.get('closing_at')}")

    # 更正召回观察本身：把 O3 的 outward 从 +2550 改到 +2700（晚于 f3@+2600）
    s, p = call("PATCH", f"/api/observations/{c3}",
                 {"observed_at": ts_iso(t0, 2700), "note": "裁判更正 O3 再次过线时刻"})
    check("F3p PATCH 召回观察时刻 +2550 -> +2700",
          s == 200 and close_to(p["observation"]["observed_at"], t0 + timedelta(seconds=2700)),
          f"status={s}")
    s, p = call("GET", "/api/scoring/restart-times")
    o3 = next((b for b in p["boats"] if b["boat_id"] == "O3"), None)
    check("F3q 既有重启判定同步更新为 +2700",
          o3 is not None and o3["restart"] is not None
          and close_to(o3["restart"]["restart_at"], t0 + timedelta(seconds=2700))
          and o3["restart"]["crossing_observation_id"] == c3,
          f"o3={o3}")
    s, p = call("GET", "/api/finish/results/O3")
    cv3 = next(c for c in p["boat"]["crossings"] if c["id"] == f3)
    check("F3r 重启晚于终点过线 -> f3 无效（CROSSING_NOT_AFTER_RESTART）-> 暂无有效过线",
          p.get("result_status") == "NO_VALID_FINISH" and p.get("basis_crossing_id") is None
          and "CROSSING_NOT_AFTER_RESTART" in cv3["invalid_reasons"],
          f"reasons={cv3['invalid_reasons']}")
    s, p = call("GET", "/api/finish/closing")
    check("F3s 召回观察更正后关门恢复 t0+4200 依 O1，全场按新时限判定",
          close_to(p.get("closing_at"), t0 + timedelta(seconds=4200))
          and p.get("closing_basis", {}).get("crossing_id") == f1,
          f"closing={p.get('closing_at')} basis={p.get('closing_basis')}")


# ---------------------------------------------------------------- F4 撤销 / 留空

def scenario_revoke_and_empty() -> None:
    print("\n=== 场景 F4：按记录号撤销、关门后移、无有效过线时关门留空 ===")
    reset()
    t0 = (server_now() - timedelta(seconds=3600)).replace(microsecond=0)
    set_start(t0)
    fa = reg_crossing(t0, "A", 1000)[2]
    fb = reg_crossing(t0, "B", 1500)[2]

    s, p = call("GET", "/api/finish/closing")
    check("F4a 初始关门 t0+2200 依 A",
          close_to(p.get("closing_at"), t0 + timedelta(seconds=2200))
          and p["closing_basis"]["crossing_id"] == fa, f"closing={p.get('closing_at')}")

    s, p = call("DELETE", f"/api/finish/crossings/{fa}")
    check("F4b 按记录号撤销 A 的过线 200",
          s == 200 and p.get("revoked") is True and p.get("id") == fa
          and p["crossing"]["revoked_at"], f"status={s}")

    s, p = call("GET", "/api/finish/results/A")
    check("F4c 撤销所据记录后 A 暂无有效过线",
          s == 200 and p.get("result_status") == "NO_VALID_FINISH"
          and p.get("basis_crossing_id") is None and p["boat"]["active_crossing_count"] == 0,
          f"payload={p}")
    s, p = call("GET", "/api/finish/results/B")
    check("F4d 关门改依 B@+1500 -> t0+2700，B 恰好余量 1200s 仍窗口内",
          p.get("result_status") == "WITHIN_WINDOW" and p.get("basis_crossing_id") == fb
          and close_to(p.get("closing_at"), t0 + timedelta(seconds=2700))
          and abs(p["boat"]["window_margin_seconds"] - 1200.0) < 0.01,
          f"closing={p.get('closing_at')} margin={p.get('boat', {}).get('window_margin_seconds')}")

    s, p = call("GET", "/api/finish/crossings?boat_id=A&include_revoked=true")
    check("F4e include_revoked 可查撤销留痕",
          s == 200 and p["count"] == 1 and p["crossings"][0]["id"] == fa
          and p["crossings"][0]["revoked_at"], f"count={p.get('count')}")
    s, p = call("GET", f"/api/finish/crossings/{fa}")
    check("F4f 默认详情隐藏已撤销记录 -> 404 FINISH_CROSSING_NOT_FOUND",
          s == 404 and p.get("error", {}).get("code") == "FINISH_CROSSING_NOT_FOUND",
          f"status={s} code={p.get('error', {}).get('code')}")
    s, p = call("GET", f"/api/finish/crossings/{fa}?include_revoked=true")
    check("F4g 详情带 include_revoked=true 可查", s == 200 and p["crossing"]["id"] == fa,
          f"status={s}")
    s, p = call("DELETE", f"/api/finish/crossings/{fa}")
    check("F4h 重复撤销同一记录 -> 404",
          s == 404 and p.get("error", {}).get("code") == "FINISH_CROSSING_NOT_FOUND",
          f"status={s}")
    s, p = call("DELETE", "/api/finish/crossings/fin_does_not_exist_0000")
    check("F4i 撤销不存在记录 -> 404",
          s == 404 and p.get("error", {}).get("code") == "FINISH_CROSSING_NOT_FOUND",
          f"status={s}")

    s, p = call("DELETE", f"/api/finish/crossings/{fb}")
    check("F4j 撤销 B 的记录", s == 200 and p.get("revoked") is True, f"status={s}")
    s, p = call("GET", "/api/finish/closing")
    check("F4k 全场无有效过线时关门时刻留空（null），计数全 0",
          s == 200 and p.get("closing_at") is None and p.get("closing_basis") is None
          and p.get("earliest_valid_crossing_at") is None
          and p.get("counts") == {"boats": 0, "within_window": 0, "overtime": 0,
                                  "no_valid_finish": 0},
          f"payload={p}")
    s, p = call("GET", "/api/finish/results/B")
    check("F4l 无有效过线时单船查询关门时刻同样留空、结果为暂无有效过线",
          s == 200 and p.get("closing_at") is None and p.get("result_status") == "NO_VALID_FINISH"
          and p.get("basis_crossing_id") is None, f"payload={p}")
    s, p = call("GET", "/api/finish/results/ANY-OTHER")
    check("F4m 其他帆号查询看到同一份空关门",
          s == 200 and p.get("closing_at") is None and p.get("result_status") == "NO_VALID_FINISH",
          f"closing={p.get('closing_at')}")
    s, p = call("GET", "/api/finish/crossings")
    check("F4n 默认记录列表为空", s == 200 and p.get("count") == 0, f"count={p.get('count')}")


# ---------------------------------------------------------------- F5 倒序排序

def scenario_reverse_order_listing() -> None:
    print("\n=== 场景 F5：同船倒序补记后列表按事件时刻升序 ===")
    reset()
    t0 = (server_now() - timedelta(seconds=3600)).replace(microsecond=0)
    set_start(t0)
    s, p, q_late = reg_crossing(t0, "Q", 500, source="field", note="先登记（时刻较晚）")
    check("F5a 先登记 Q@+500", s == 201 and bool(q_late), f"status={s}")
    s, p, q_early = reg_crossing(t0, "Q", 300, source="video", note="倒序补记（时刻更早）")
    check("F5b 倒序补记 Q@+300", s == 201 and bool(q_early), f"status={s}")
    s, p = call("GET", "/api/finish/crossings?boat_id=Q")
    ids = [c["id"] for c in p["crossings"]]
    check("F5c 列表按过线时刻升序（@+300 在前）",
          s == 200 and ids == [q_early, q_late]
          and p["crossings"][0]["source"] == "video",
          f"order={ids}")
    s, p = call("GET", "/api/finish/results/Q")
    check("F5d 每船取最早有效过线 -> 所据为倒序补记的 @+300 记录",
          p.get("basis_crossing_id") == q_early
          and close_to(p.get("basis_crossed_at"), t0 + timedelta(seconds=300)),
          f"basis={p.get('basis_crossing_id')}")
    # 兼容别名 POST /api/finish/records 与 GET /api/finish/deadline
    s, p = call("POST", "/api/finish/records",
                {"boat_id": "ALIAS", "crossed_at": ts_iso(t0, 700)})
    check("F5e 兼容别名 POST /api/finish/records 可登记",
          s == 201 and p.get("crossing", {}).get("boat_id") == "ALIAS", f"status={s}")
    s, p = call("GET", "/api/finish/deadline")
    check("F5f 兼容别名 GET /api/finish/deadline 即关门核算",
          s == 200 and p.get("window_seconds") == WINDOW_SECONDS
          and p.get("closing_basis", {}).get("boat_id") == "Q",
          f"status={s} basis={p.get('closing_basis')}")


# ---------------------------------------------------------------- F6 并发

def scenario_concurrency() -> None:
    print("\n=== 场景 F6：核算期间终点报线仍可入账（并发读写）===")
    reset()
    t0 = (server_now() - timedelta(seconds=3600)).replace(microsecond=0)
    set_start(t0)
    reg_crossing(t0, "SEED", 500)

    statuses: list[tuple[str, int]] = []
    transport_errors: list[str] = []
    create_ok = {"n": 0}
    lock = threading.Lock()

    def post_crossing(i: int):
        s, p, _ = reg_crossing(t0, f"CC-{i}", 1000 + i * 100)
        with lock:
            statuses.append(("post", s))
            if s == 201:
                create_ok["n"] += 1
            elif s == 0:
                transport_errors.append(str(p))

    def get_closing():
        s, p = call("GET", "/api/finish/closing")
        with lock:
            statuses.append(("closing", s))
            if s == 0:
                transport_errors.append(str(p))
            elif s == 200:
                concurrency_state["closing_samples"].append(p)

    def get_boat(i: int):
        s, p = call("GET", f"/api/finish/results/CC-{i % 8}")
        with lock:
            statuses.append(("boat", s))
            if s == 0:
                transport_errors.append(str(p))

    def get_unknown():
        s, _ = call("GET", "/api/finish/results/CC-NOPE")
        with lock:
            statuses.append(("unknown", s))

    concurrency_state = {"closing_samples": []}
    tasks = []
    with ThreadPoolExecutor(max_workers=14) as pool:
        for i in range(8):
            tasks.append(pool.submit(post_crossing, i))
        for _ in range(5):
            tasks.append(pool.submit(get_closing))
        for i in range(3):
            tasks.append(pool.submit(get_boat, i))
        tasks.append(pool.submit(get_unknown))
        for fut in tasks:
            fut.result()

    bad_5xx = [k for k, s in statuses if s >= 500]
    check("F6a 并发期间无传输错误、无 5xx",
          not transport_errors and not bad_5xx,
          f"transport={transport_errors[:2]} 5xx={bad_5xx} statuses={sorted(set(statuses))}")
    check("F6b 所有查询请求均 200",
          all(s == 200 for k, s in statuses if k in ("closing", "boat", "unknown")),
          f"query statuses={[s for k, s in statuses if k != 'post']}")

    s, p = call("GET", "/api/finish/crossings")
    check("F6c 并发报线无丢失：记录总数 = 1 条种子 + 8 条并发 = 9",
          s == 200 and p["count"] == 9 and create_ok["n"] == 8,
          f"db_count={p.get('count')} create_ok={create_ok['n']}")

    s, p = call("GET", "/api/finish/closing")
    consistent = True
    detail = ""
    if s == 200 and p.get("closing_at"):
        basis_dt = parse_ts(p["closing_basis"]["crossed_at"])
        closing_dt = parse_ts(p["closing_at"])
        if basis_dt is None or closing_dt is None or abs(
            (closing_dt - basis_dt).total_seconds() - WINDOW_SECONDS
        ) > 0.001:
            consistent = False
            detail = "closing != basis + 20min"
        for b in p["boats"]:
            if b["result_status"] not in ("WITHIN_WINDOW", "OVERTIME", "NO_VALID_FINISH"):
                consistent = False
                detail = f"bad status {b['result_status']}"
            if b["basis_crossed_at"]:
                bd = parse_ts(b["basis_crossed_at"])
                if bd is not None and closing_dt is not None:
                    expected = "WITHIN_WINDOW" if bd <= closing_dt else "OVERTIME"
                    if b["result_status"] != expected:
                        consistent = False
                        detail = f"{b['boat_id']} {b['result_status']} != {expected}"
    check("F6d 收尾核算自洽：关门=所据+20min，每船状态与同一关门一致",
          s == 200 and consistent, f"{detail} closing={p.get('closing_at')}")
    # 并发过程中抓到的每份响应也必须结构自洽（快照核算不会产生矛盾数据）
    samples_ok = all(
        sample.get("closing_at") is None
        or abs((parse_ts(sample["closing_at"]) - parse_ts(sample["closing_basis"]["crossed_at"]))
               .total_seconds() - WINDOW_SECONDS) <= 0.001
        for sample in concurrency_state["closing_samples"]
        if sample.get("closing_basis")
    )
    check("F6e 并发查询中的每份关门响应均满足 关门=最早有效过线+20min",
          samples_ok and len(concurrency_state["closing_samples"]) == 5,
          f"samples={len(concurrency_state['closing_samples'])}")


def main() -> int:
    print(f"BASE_URL = {BASE}")
    if not wait_health():
        print("服务健康检查失败：请先启动服务（docker compose up 或 uvicorn app.main:app）")
        return 2

    started = time.time()
    scenario_openapi()
    scenario_basic_window()
    scenario_headline_backfill_and_cache()
    scenario_ocs_gating_and_cascades()
    scenario_revoke_and_empty()
    scenario_reverse_order_listing()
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

    print(f"\n==== 完赛时限核对结果：{passed} PASS / {failed} FAIL（{elapsed:.1f}s）====")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
