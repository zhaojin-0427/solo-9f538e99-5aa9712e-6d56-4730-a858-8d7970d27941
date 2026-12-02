"""FastAPI 单场 API：帆船赛个别召回旗（OCS）管理与降旗确认。

启动：
    uvicorn app.main:app --host 0.0.0.0 --port 8000
文档：
    /docs   Swagger UI
    /openapi.json
"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, RedirectResponse

from . import services
from .db import connect, init_db
from .errors import ApiError
from .schemas import (
    BatchIn,
    BoatIn,
    FinishCrossingIn,
    LowerIn,
    ObservationIn,
    ObservationPatch,
    RecallListIn,
    StartIn,
)
from .timeutil import now_utc, to_iso

TAGS = [
    {"name": "meta", "description": "健康检查与服务端时间"},
    {"name": "race", "description": "单场发令时刻与演示复位"},
    {"name": "recall-list", "description": "个别召回抢线名单（旗手视角）"},
    {"name": "observations", "description": "退回 / 再次过线观察，含录像批次"},
    {"name": "scoring", "description": "成绩员视角：各船重新起航时刻"},
    {"name": "finish", "description": "完赛时限：终点过线登记/撤销、关门时刻与窗口判定"},
    {"name": "flag", "description": "降旗条件评估、确认与原凭条重报"},
]


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    if os.environ.get("SEED_DEMO", "1").lower() not in ("0", "false", "no", ""):
        services.seed_demo()
    yield


app = FastAPI(
    title="帆船赛召回与完赛时限 API（单场）",
    version="1.1.0",
    description=(
        "登记发令时刻与抢线（OCS）名单；分别记录船身完全退回起航侧、"
        "再次向赛道过线的时刻（支持倒序补记与录像批次整批改删）；"
        "发令满 4 分钟或抢线船全部退回方可确认降旗，重报返回原凭条。\n\n"
        "完赛时限：终点裁判按帆号登记终点过线（可倒序补记、按记录号撤销）；"
        "每船取发令后最早的有效过线（在列抢线船还须晚于当前重新起航时刻），"
        "全场最早有效过线 + 20 分钟为关门时刻（恰好到点也算窗口内）；"
        "按帆号返回所据过线记录号、关门时刻与「窗口内 / 超时 / 暂无有效过线」。"
        "补记、撤销或更正发令/名单/召回观察后全部实时重判，依据未变时复用已算关门时刻。\n\n"
        "所有时间均为 UTC ISO-8601；服务端时间以响应中的 `server_time` 为准。"
    ),
    openapi_tags=TAGS,
    lifespan=lifespan,
)


def get_db():
    conn = connect()
    try:
        yield conn
    finally:
        conn.close()


@app.exception_handler(ApiError)
async def api_error_handler(request: Request, exc: ApiError):
    return JSONResponse(
        status_code=exc.status_code,
        content=jsonable_encoder(
            {"error": {"code": exc.code, "message": exc.message, "details": exc.details}}
        ),
    )


@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(
        status_code=422,
        content=jsonable_encoder(
            {
                "error": {
                    "code": "VALIDATION_ERROR",
                    "message": "请求参数校验失败",
                    "details": exc.errors(),
                }
            }
        ),
    )


# ---------------------------------------------------------------- meta

@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse(url="/docs")


@app.get("/health", tags=["meta"], summary="健康检查")
def health():
    return {"status": "ok", "service": "solo-recall-api", "server_time": to_iso(now_utc())}


@app.get("/api/time", tags=["meta"], summary="获取服务端当前时间")
def server_time():
    return {"server_time": to_iso(now_utc())}


# ---------------------------------------------------------------- race

@app.get("/api/race", tags=["race"], summary="查看单场比赛状态")
def get_race(conn=Depends(get_db)):
    race = services.require_race(conn)
    return {"race": race, "server_time": to_iso(now_utc())}


@app.post("/api/race/start", tags=["race"], summary="登记发令时刻")
def set_start(body: StartIn, conn=Depends(get_db)):
    start_dt = body.start_time or now_utc()
    race = services.set_start_time(conn, start_dt, body.note)
    return {"race": race, "server_time": to_iso(now_utc()), "start_time": race["start_time"]}


@app.post(
    "/api/admin/reset",
    tags=["race"],
    summary="清空并复位单场数据（演示/核对脚本用，无鉴权）",
)
def admin_reset(conn=Depends(get_db)):
    services.reset_all(conn)
    return {"reset": True, "server_time": to_iso(now_utc())}


# ---------------------------------------------------------------- recall list

@app.get(
    "/api/recall/list",
    tags=["recall-list"],
    summary="查看抢线名单（含已更正移除的船需 ?include_removed=true）",
)
def get_recall_list(
    include_removed: bool = Query(False), conn=Depends(get_db)
):
    boats = (
        services.list_ocs_including_removed(conn)
        if include_removed
        else services.list_active_ocs(conn)
    )
    race = services.require_race(conn)
    return {"start_time": race["start_time"], "boats": boats, "count": len(boats)}


@app.post(
    "/api/recall/boats",
    tags=["recall-list"],
    status_code=201,
    summary="登记一艘抢线船（重复登记幂等；曾移除的船会重新列入）",
)
def add_recall_boat(body: BoatIn, conn=Depends(get_db)):
    boat = services.add_ocs_boat(conn, body.boat_id, body.note)
    return {"boat": boat}


@app.delete(
    "/api/recall/boats/{boat_id}",
    tags=["recall-list"],
    summary="从抢线名单更正移除一艘船（观察记录保留，判定随之更新）",
)
def delete_recall_boat(boat_id: str, conn=Depends(get_db)):
    removed = services.remove_ocs_boat(conn, boat_id)
    if not removed:
        raise ApiError(404, "BOAT_NOT_IN_LIST", f"船 {boat_id} 不在当前抢线名单中")
    return {"removed": True, "boat_id": boat_id}


@app.put(
    "/api/recall/list",
    tags=["recall-list"],
    summary="整单更正抢线名单（入参即新名单，未出现的在列船标记移除）",
)
def replace_recall_list(body: RecallListIn, conn=Depends(get_db)):
    refs = []
    for item in body.boats:
        if isinstance(item, str):
            refs.append({"boat_id": item, "note": None})
        else:
            refs.append({"boat_id": item.boat_id, "note": item.note})
    boats = services.replace_ocs_list(conn, refs)
    return {"boats": boats, "count": len(boats)}


# ---------------------------------------------------------------- observations

@app.get(
    "/api/observations",
    tags=["observations"],
    summary="查询观察记录（默认按事件时刻升序，排除已删除）",
)
def list_observations(
    boat_id: str | None = Query(None),
    kind: str | None = Query(None, pattern="^(return|outward)$"),
    include_deleted: bool = Query(False),
    conn=Depends(get_db),
):
    items = services.list_observations(
        conn, boat_id=boat_id, kind=kind, include_deleted=include_deleted
    )
    return {"observations": items, "count": len(items)}


@app.post(
    "/api/observations",
    tags=["observations"],
    status_code=201,
    summary="登记单条观察（现场报退回/过线；observed_at 可早于既有记录=倒序补记）",
)
def create_observation(body: ObservationIn, conn=Depends(get_db)):
    obs = services.create_observation(
        conn,
        boat_id=body.boat_id,
        kind=body.kind,
        observed_at=body.observed_at,
        source=body.source,
        note=body.note,
    )
    return {"observation": obs}


@app.get("/api/observations/{obs_id}", tags=["observations"], summary="查看单条观察")
def get_observation(obs_id: str, conn=Depends(get_db)):
    return {"observation": services.get_observation(conn, obs_id)}


@app.patch(
    "/api/observations/{obs_id}",
    tags=["observations"],
    summary="更正单条观察（时间/类型/船号/来源/备注）",
)
def patch_observation(obs_id: str, body: ObservationPatch, conn=Depends(get_db)):
    return {"observation": services.update_observation(conn, obs_id, body)}


@app.delete(
    "/api/observations/{obs_id}",
    tags=["observations"],
    summary="删除单条观察（软删除；降旗凭条中的快照不受影响）",
)
def delete_observation(obs_id: str, conn=Depends(get_db)):
    services.delete_observation(conn, obs_id)
    return {"deleted": True, "id": obs_id}


@app.post(
    "/api/observations/batch",
    tags=["observations"],
    summary="录像成批补记/改删：整批一个事务，任一失败全部不生效",
)
def batch_observations(body: BatchIn, conn=Depends(get_db)):
    return services.apply_batch(conn, body)


@app.get(
    "/api/observation-batches",
    tags=["observations"],
    summary="列出录像批次凭证（最近在前）",
)
def list_batches(limit: int = Query(50, ge=1, le=200), conn=Depends(get_db)):
    return {"batches": services.list_batches(conn, limit)}


@app.get(
    "/api/observation-batches/{batch_id}",
    tags=["observations"],
    summary="核对某个录像批次的原始操作与生效结果",
)
def get_batch(batch_id: str, conn=Depends(get_db)):
    return {"batch": services.get_batch(conn, batch_id)}


# ---------------------------------------------------------------- views

@app.get(
    "/api/recall/return-status",
    tags=["recall-list"],
    summary="旗手视图：还有哪些抢线船没退回",
)
def return_status(conn=Depends(get_db)):
    return services.evaluate_recall(conn)


@app.get(
    "/api/scoring/restart-times",
    tags=["scoring"],
    summary="成绩员视图：各抢线船的重新起航时刻（退回后首次向赛道过线）",
)
def restart_times(conn=Depends(get_db)):
    evaluation = services.evaluate_recall(conn)
    boats = [
        {
            "boat_id": b["boat_id"],
            "returned": b["returned"],
            "first_return_at": b["first_return_at"],
            "restarted": b["restart"] is not None,
            "restart": b["restart"],
        }
        for b in evaluation["boats"]
    ]
    return {
        "server_time": evaluation["server_time"],
        "start_time": evaluation["start_time"],
        "boats": boats,
    }


# ---------------------------------------------------------------- finish / 完赛时限

@app.post(
    "/api/finish/crossings",
    tags=["finish"],
    status_code=201,
    summary="终点裁判按帆号登记终点过线（observed_at 可早于既有记录=倒序补记）",
)
@app.post("/api/finish/records", tags=["finish"], status_code=201, include_in_schema=False)
@app.post("/api/finish", tags=["finish"], status_code=201, include_in_schema=False)
@app.post("/api/finish-times", tags=["finish"], status_code=201, include_in_schema=False)
def create_finish_crossing(body: FinishCrossingIn, conn=Depends(get_db)):
    crossing = services.create_finish_crossing(
        conn,
        boat_id=body.boat_id,
        crossed_at=body.crossed_at,
        source=body.source,
        note=body.note,
    )
    return {"crossing": crossing}


@app.get(
    "/api/finish/crossings",
    tags=["finish"],
    summary="查询终点过线记录（默认按过线时刻升序、排除已撤销）",
)
def list_finish_crossings(
    boat_id: str | None = Query(None),
    include_revoked: bool = Query(False),
    conn=Depends(get_db),
):
    items = services.list_finish_crossings(
        conn, boat_id=boat_id, include_revoked=include_revoked
    )
    return {"crossings": items, "count": len(items)}


@app.get(
    "/api/finish/crossings/{crossing_id}",
    tags=["finish"],
    summary="查看单条终点过线记录（?include_revoked=true 可查已撤销）",
)
def get_finish_crossing(
    crossing_id: str,
    include_revoked: bool = Query(False),
    conn=Depends(get_db),
):
    return {
        "crossing": services.get_finish_crossing(
            conn, crossing_id, include_revoked=include_revoked
        )
    }


@app.delete(
    "/api/finish/crossings/{crossing_id}",
    tags=["finish"],
    summary="按记录号撤销终点过线（软撤销留痕；关门时刻与各船结果随即重算）",
)
@app.delete("/api/finish/records/{crossing_id}", tags=["finish"], include_in_schema=False)
def revoke_finish_crossing(crossing_id: str, conn=Depends(get_db)):
    crossing = services.revoke_finish_crossing(conn, crossing_id)
    return {"revoked": True, "id": crossing_id, "crossing": crossing}


@app.get(
    "/api/finish/closing",
    tags=["finish"],
    summary="全场关门时刻（最早有效过线+20 分钟）、所据记录与各船判定",
)
@app.get("/api/finish/closing-time", tags=["finish"], include_in_schema=False)
@app.get("/api/finish/deadline", tags=["finish"], include_in_schema=False)
@app.get("/api/finish", tags=["finish"], include_in_schema=False)
def finish_closing(conn=Depends(get_db)):
    return services.get_finish_closing(conn)


@app.get(
    "/api/finish/results",
    tags=["finish"],
    summary="全部帆号完赛结果；带 ?boat_id= 时返回单船查询结构",
)
@app.get("/api/finish-times", tags=["finish"], include_in_schema=False)
def finish_results(
    boat_id: str | None = Query(None, description="可选：只查某帆号"),
    conn=Depends(get_db),
):
    return services.list_finish_results(conn, boat_id=boat_id)


@app.get(
    "/api/finish/results/{boat_id}",
    tags=["finish"],
    summary="按帆号查所据过线记录号、关门时刻和结果（窗口内/超时/暂无有效过线）",
)
@app.get("/api/finish/by-boat/{boat_id}", tags=["finish"], include_in_schema=False)
@app.get("/api/finish/boat/{boat_id}", tags=["finish"], include_in_schema=False)
@app.get("/api/finish-times/{boat_id}", tags=["finish"], include_in_schema=False)
def finish_boat_result(boat_id: str, conn=Depends(get_db)):
    return services.get_boat_finish_result(conn, boat_id)


# 与成绩员视角一致的兼容路径（同一套核算）。
@app.get("/api/scoring/finish-times", tags=["scoring"], include_in_schema=False)
def scoring_finish_times(conn=Depends(get_db)):
    return services.list_finish_results(conn)


@app.get(
    "/api/scoring/finish-times/{boat_id}",
    tags=["scoring"],
    include_in_schema=False,
)
def scoring_finish_time_boat(boat_id: str, conn=Depends(get_db)):
    return services.get_boat_finish_result(conn, boat_id)


# ---------------------------------------------------------------- flag

@app.post(
    "/api/flag/lower",
    tags=["flag"],
    summary="确认降旗：条件不足返回 409 并维持挂旗；重报返回原凭条（200, replayed=true）",
)
def lower_flag(body: LowerIn | None = None, conn=Depends(get_db)):
    # 允许完全空的请求体（无参重报确认）；所有字段均可选
    payload = body or LowerIn()
    receipt, replayed = services.confirm_lowering(conn, payload)
    return JSONResponse(
        status_code=200 if replayed else 201,
        content=jsonable_encoder({"replayed": replayed, "receipt": receipt}),
    )


@app.get(
    "/api/flag/status",
    tags=["flag"],
    summary="挂旗/降旗状态 + 当前条件评估（含实时是否仍满足）",
)
def flag_status(conn=Depends(get_db)):
    race = services.require_race(conn)
    evaluation = services.evaluate_recall(conn, race)
    receipt = services.get_original_receipt(conn)
    return {
        "flag_state": race["flag_state"],
        "lowered_at": race["lowered_at"],
        "server_time": to_iso(now_utc()),
        "conditions": evaluation,
        "receipt": {
            "id": receipt["id"],
            "confirmed_at": receipt["confirmed_at"],
            "reason": receipt["reason"],
            "reason_detail": receipt["reason_detail"],
        }
        if receipt is not None
        else None,
    }


@app.get("/api/flag/receipt", tags=["flag"], summary="获取原始降旗凭条（当时理由与所据观察快照）")
def original_receipt(conn=Depends(get_db)):
    receipt = services.get_original_receipt(conn)
    if receipt is None:
        raise ApiError(404, "RECEIPT_NOT_FOUND", "尚未确认降旗，没有凭条")
    return {"receipt": receipt}


@app.get("/api/flag/receipts", tags=["flag"], summary="列出全部降旗凭条（单场正常只有一条原凭条）")
def list_receipts(conn=Depends(get_db)):
    return {"receipts": services.list_receipts(conn)}


@app.get("/api/flag/attempts", tags=["flag"], summary="降旗请求裁定痕迹（受理/退回/重放）")
def flag_attempts(limit: int = Query(100, ge=1, le=500), conn=Depends(get_db)):
    return {"attempts": services.list_attempts(conn, limit)}
