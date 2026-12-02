"""请求体模型（Pydantic v2）。"""
from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal, Union

from pydantic import BaseModel, Field

ObservationKind = Literal["return", "outward"]
ObservationSource = Literal["field", "video", "manual"]


class StartIn(BaseModel):
    start_time: datetime | None = None  # 省略时以服务端当前时间作为发令时刻
    note: str | None = Field(default=None, max_length=200)


class BoatIn(BaseModel):
    boat_id: str = Field(min_length=1, max_length=64, description="帆号或船名标识")
    note: str | None = Field(default=None, max_length=200)


class BoatRef(BaseModel):
    boat_id: str = Field(min_length=1, max_length=64)
    note: str | None = Field(default=None, max_length=200)


class RecallListIn(BaseModel):
    """整单替换抢线名单；元素可以是帆号字符串或 {boat_id, note}。"""

    boats: list[Union[str, BoatRef]] = Field(default_factory=list, max_length=200)


class ObservationIn(BaseModel):
    boat_id: str = Field(min_length=1, max_length=64)
    kind: ObservationKind = Field(
        description="return=船身完全退回起航侧；outward=再次向赛道过线"
    )
    observed_at: datetime | None = Field(
        default=None, description="事件时刻（ISO-8601）；省略取服务端当前时间"
    )
    source: ObservationSource = "field"
    note: str | None = Field(default=None, max_length=500)


class ObservationPatch(BaseModel):
    boat_id: str | None = Field(default=None, min_length=1, max_length=64)
    kind: ObservationKind | None = None
    observed_at: datetime | None = None
    source: ObservationSource | None = None
    note: str | None = Field(default=None, max_length=500)


# ---- 录像批次：判别联合，按 op 字段区分 create/update/delete ----


class BatchCreateOp(BaseModel):
    op: Literal["create"] = "create"
    boat_id: str = Field(min_length=1, max_length=64)
    kind: ObservationKind
    observed_at: datetime | None = None
    source: ObservationSource | None = None
    note: str | None = Field(default=None, max_length=500)


class BatchUpdateOp(BaseModel):
    op: Literal["update"]
    id: str = Field(min_length=1, max_length=64)
    boat_id: str | None = Field(default=None, min_length=1, max_length=64)
    kind: ObservationKind | None = None
    observed_at: datetime | None = None
    source: ObservationSource | None = None
    note: str | None = Field(default=None, max_length=500)


class BatchDeleteOp(BaseModel):
    op: Literal["delete"]
    id: str = Field(min_length=1, max_length=64)


BatchOp = Annotated[
    Union[BatchCreateOp, BatchUpdateOp, BatchDeleteOp],
    Field(discriminator="op"),
]


class BatchIn(BaseModel):
    operations: list[BatchOp] = Field(min_length=1, max_length=500)
    source: ObservationSource = Field(
        default="video", description="批次内新建记录的默认来源"
    )
    note: str | None = Field(default=None, max_length=500)


class LowerIn(BaseModel):
    idempotency_key: str | None = Field(
        default=None, max_length=128, description="客户端幂等键；重报同键返回原凭条"
    )
    confirmed_by: str | None = Field(default=None, max_length=64)
    note: str | None = Field(default=None, max_length=500)


# ---- 完赛时限：终点过线登记 ----


class FinishCrossingIn(BaseModel):
    boat_id: str = Field(min_length=1, max_length=64, description="帆号")
    crossed_at: datetime | None = Field(
        default=None,
        description="终点过线时刻（ISO-8601）；省略取服务端当前时间；可早于既有记录=倒序补记",
    )
    source: ObservationSource = "field"
    note: str | None = Field(default=None, max_length=500)
