# 帆船赛个别召回（OCS）+ 完赛时限单场 API

FastAPI + SQLite 的单场帆船赛业务后端，包含两组业务：

1. **个别召回旗（OCS）**：登记发令时刻与抢线名单，分别记录「船身完全退回起航侧」
   和「再次向赛道过线」两类观察，支持倒序补记、录像批次整批补记/改删、
   降旗条件裁定与不可变降旗凭条。
2. **完赛时限（终点关门）**：终点裁判按帆号登记终点过线时刻，可倒序补记、
   按记录号撤销；每艘船取发令后最早的**有效**过线（在列抢线船还须晚于当前
   重新起航时刻），全场最早有效过线 + 20 分钟为关门时刻（恰好到点也算窗口内）；
   按帆号返回所据过线记录号、关门时刻与「窗口内 / 超时 / 暂无有效过线」。
   补记/撤销或更正发令、名单、召回观察后全部实时重判；依据未变时连查不同帆号
   复用已算出的关门时刻。

启动后在 `/docs` 可直接交互演示；第 3.2 节给出题目指定的演示路线：
**倒序补记一条更早的有效过线后，原在窗口内的船变为超时**。

> 时间约定：所有时间在库中以 **UTC ISO-8601（毫秒 + `Z`）** 存储；客户端传入
> 不带时区的时间按 UTC 解释。降旗条件一律以**服务端时钟**为准，可用
> `GET /api/time` 或各响应里的 `server_time` 对齐；完赛关门时刻完全由上报的
> 事件时刻 + 固定 20 分钟规则计算，不依赖服务端时钟。

---

## 1. 实际实现

### 1.1 技术栈与目录

- Python 3.11+（Docker 镜像基于 `python:3.12-slim`）、FastAPI 0.115、Pydantic v2、
  Uvicorn 0.34；仅依赖 `fastapi` / `uvicorn[standard]` / `pydantic`（见 `requirements.txt`）。
- SQLite 单文件库（默认 `data/race.db`，容器内 `/data/race.db`，命名卷持久化），
  WAL 模式 + `busy_timeout`；零额外服务。
- Dockerfile + `docker-compose.yml`（含 `race-api` 主服务与可选 `verify` 核对服务，
  verify 容器依次运行两套核对脚本）。
- `scripts/verify_flow.py`：仅用标准库的端到端核对脚本，**55 项断言**，覆盖题目
  原有要求的倒序补记与「旧依据失效后的降旗确认」，以及批次原子性、名单更正、
  四分钟分支、并发。
- `scripts/verify_finish.py`：完赛时限专项核对脚本，**72 项断言**，覆盖最早有效
  过线与 20 分钟关门、恰好到点闭区间、三态结果、题目指定的「补记更早有效过线
  → 窗口内变超时」演示、缓存复用标记、OCS 重启约束与四类依据更正级联、按记录号
  撤销与关门留空、并发报线。

```
/workspace
├── Dockerfile.................... 容器镜像（安装依赖、拷贝 app 与 scripts、健康检查）
├── docker-compose.yml............ race-api(8000) + 可选 verify profile（两套核对）
├── requirements.txt.............. 锁定版本的 Python 依赖
├── .dockerignore / .gitignore
├── app/
│   ├── main.py................... FastAPI 应用、全部路由、统一错误响应、启动播种
│   ├── schemas.py................ Pydantic 请求模型（批次操作为判别联合）
│   ├── services.py............... 领域逻辑：召回判定/降旗凭条 + 完赛关门核算/缓存
│   ├── db.py..................... SQLite 连接、schema（含 finish_crossings）、事务
│   ├── errors.py................. ApiError / NotFound / Conflict
│   └── timeutil.py............... UTC 时间解析与序列化
└── scripts/
    ├── verify_flow.py............ 召回/降旗端到端核对（55 项，生成 verify-report.json）
    └── verify_finish.py.......... 完赛时限端到端核对（72 项，生成 verify-finish-report.json）
```

### 1.2 数据模型（SQLite）

| 表 | 作用 | 关键字段 |
|---|---|---|
| `race` | 单场唯一行（`id=1`） | `start_time` 发令时刻、`flag_state` `flying/lowered`、`lowered_at` 首次降旗入账时刻 |
| `ocs_boats` | 抢线（OCS）名单 | `boat_id` 主键、`note`、`added_at`、`removed_at`（软移除，更正留痕；重新登记可复活） |
| `observations` | 观察记录 | `id`、`boat_id`、`kind` `return`(完全退回起航侧) / `outward`(再次向赛道过线)、`observed_at` 事件时刻、`source` `field/video/manual`、`batch_id`、`note`、`created_at/updated_at`、`deleted_at`（软删除） |
| `finish_crossings` | 终点过线记录（完赛时限） | `id`（`fin_` 即所据过线记录号）、`boat_id` 帆号、`crossed_at` 过线时刻（可倒序补记）、`source`、`note`、`created_at/updated_at`、`revoked_at`（按记录号软撤销留痕） |
| `observation_batches` | 录像批次凭证 | `batch_id`、`ops_count`、`ops_json`（原始操作留档）、`applied_at` |
| `lowering_receipts` | 降旗确认**原凭条**（不可变） | `id`、`idempotency_key` UNIQUE、`confirmed_at` 服务端入账时间、`reason` `time_4min/all_returned/both`、`reason_detail`、`snapshot_json`（入账时名单+全部有效观察+评估的完整快照）、`requested_by`、`request_note` |
| `flag_attempts` | 每次降旗请求的裁定痕迹 | `outcome` `accepted/rejected/replayed`、`reason`、`detail_json`、`receipt_id`、`at` |

### 1.3 核心业务语义

**重新起航判定（每次读取都基于当前有效记录重算，倒序补记/改删后立即更新）**

1. 取某船所有未删除观察，按 `observed_at` 排序；
2. 从最早的 `outward` 开始，找是否存在时间 `R <= C` 的 `return`；
3. 第一条满足条件的 `outward` 的时刻即**重新起航时刻**；其所依据的退回取
   `C` 之前最近的一条 `return`（响应同时给出两个观察 id，便于裁判核对）；
4. 没有任何「退回后过线」则 `restart = null`。

因此「先登记过线、后补更早的退回」会把 `null` 变为确定的重启时刻；批次删除退回
后，重启判定会相应消失或前移。

**降旗条件（`POST /api/flag/lower`，以确认入账瞬间的服务端时间为准）**

- 未登记 `start_time` → `409 RACE_START_NOT_SET`；
- 否则 `条件满足 = (now - start_time >= 240 秒) 或 (在列抢线船非空且每船都有 ≥1 条有效 return)`；
- 条件不满足 → `409 CONDITIONS_NOT_MET`，响应 `details` 含完整评估
  （`elapsed_seconds`、两个条件布尔值、`not_returned`、每船状态），**不写凭条、
  `flag_state` 维持 `flying`**，并在 `flag_attempts` 留 `rejected` 痕迹；
- 条件满足 → 在同一个 `BEGIN IMMEDIATE` 事务内生成凭条、把 `race.flag_state` 置为
  `lowered`、写 `accepted` 痕迹，返回 `201`。

**凭条与重报（题目关键要求）**

- 凭条 `snapshot` 冻结确认入账时的：发令时刻、服务端时间、在列名单、全部有效
  观察、条件评估结果，以及当时的理由码与理由明细；
- 带 `idempotency_key` 的重报命中同键 → 返回原凭条（`200 replayed=true`）；
- 单场已有原凭条时，**任何**再次确认（即使换键或不带键）都返回第一条原凭条，
  不新建、不覆盖，保留当时理由与所据观察；
- 之后更正名单或观察：实时评估与起航判定照常更新（如旧依据被批次删除，
  `GET /api/flag/status` 会显示实时条件已不满足），但 `flag_state` 仍为
  `lowered`、原凭条内容不变——降旗效力以入账凭条为准。

**录像批次（整批生效）**

- `POST /api/observations/batch` 接收 `operations` 判别联合数组
  （`create` / `update` / `delete`，最多 500 条）；
- 先统一校验所有 `update/delete` 目标存在且未删除，再在**单个写事务**内顺序执行，
  并写入批次凭证（原始操作 JSON）；
- 任一操作失败（如目标不存在 `404 BATCH_TARGET_NOT_FOUND`）→ 整体回滚，连同批
  合法的 create 也不入库（核对脚本 A9/A10 专门验证）；
- 批次内操作顺序不限，事件时间也可任意倒序。

**并发（裁判核对批次期间现场仍可报退回/确认）**

- 每个请求独立 SQLite 连接；WAL + `busy_timeout=15s`；所有写操作
  `BEGIN IMMEDIATE` 提前获取写锁；
- 降旗的「查重 → 条件评估 → 凭条入账」在一个立即事务内串行完成，并发重报/并发
  首次确认只会产生一条原凭条；
- 核对脚本场景 C 以 14 线程并发 12 条观察写入、3 次降旗、1 个批次、2 次状态查询，
  结果无 5xx、无传输错误、12 条写入全部落库、凭条始终 1 条。

**完赛时限与关门时刻（`/api/finish/*`，全部读时重算）**

1. 终点裁判 `POST /api/finish/crossings` 按帆号登记一条终点过线
   （`boat_id` + `crossed_at`，省略时刻取服务端当前时间）；`crossed_at` 可以
   早于任何已有记录（倒序补记）。`DELETE /api/finish/crossings/{id}` 按记录号
   撤销（软撤销，写 `revoked_at` 留痕；重复撤销/不存在返回 `404
   FINISH_CROSSING_NOT_FOUND`；`GET ...?include_revoked=true` 可查撤销记录）。
2. 一条过线是**有效终点过线**当且仅当：
   - 记录未撤销；
   - 晚于当前登记的发令时刻（严格 `>`；未登记发令时刻时所有过线均无效）；
   - 若该帆号**当前在列抢线名单**，还必须晚于**现有判定的重新起航时刻**
     （复用上面的 `_restart_from` 结果，严格 `>`）；该船尚不能确定重新起航
     时刻（`restart=null`）时，其过线一律无效。不在名单（含已被更正移除）的
     船不受此条约束。每条记录的响应都带 `valid` 与 `invalid_reasons`
     （`START_TIME_NOT_SET` / `CROSSING_NOT_AFTER_START` /
     `RESTART_NOT_DETERMINED` / `CROSSING_NOT_AFTER_RESTART`），便于裁判核对。
3. 每艘船取其有效过线中事件时刻最早的一条（同刻按 `created_at,id` 定序），
   该记录号即查询响应顶层的 **`basis_crossing_id`（所据过线记录号）**。
4. **关门时刻 `closing_at` = 全场所有船的最早有效过线时刻 + 20 分钟**
   （`FINISH_WINDOW_SECONDS=1200`）；响应 `closing_basis` 给出定义关门的
   帆号与记录号。判定窗口为闭区间：某船所据时刻 `<= closing_at` 即
   **窗口内 `WITHIN_WINDOW`（中文标签「窗口内」）**，恰好等于关门时刻也算；
   `> closing_at` 为**超时 `OVERTIME`（「超时」）**；该船没有有效过线为
   **暂无有效过线 `NO_VALID_FINISH`（「暂无有效过线」）**。
5. 全场没有任何有效过线时（未发令、过线全部被撤销或全部不满足有效性），
   `closing_at` / `closing_basis` 为 `null`，所有帆号查询均返回
   `NO_VALID_FINISH` 且关门时刻留空。
6. **级联重判**：补记或撤销终点过线，或通过既有接口更正发令时刻、抢线名单、
   召回观察（单条 PATCH/DELETE 或录像批次）后，关门时刻都按当前已入账数据
   重新核算；若关门时刻改变，所有船（包括本次未被直接操作的船）的
   窗口内/超时判定与余量一并按新时限返回。专项脚本 F2/F3/F4 对每个方向
   都有断言（含「移除 OCS 名单 → 更早过线生效 → 关门提前」「PATCH 召回
   outward 到过线之后 → 该船过线失效 → 关门恢复」）。
7. **单次查询同一份快照 + 关门核算缓存**：每个完赛查询在一个显式延迟读事务
   （WAL 快照）内完成「依据指纹 → 核算」，事务内所有 SELECT 看到同一份已
   入账数据；核算期间其他连接的终点报线写事务（`BEGIN IMMEDIATE`）照常
   提交，互不阻塞（F6 以 14 线程并发读写验证无 5xx、无丢失写、每份响应
   内部 `关门=所据+20min` 自洽）。进程内缓存以全部相关表内容的 sha256
   指纹为键：依据未变时，连查不同帆号直接复用同一份全场核算
   （响应 `closing_cache.reused=true`，并带累计 `hits/misses` 与指纹前缀，
   F2e/F2j 断言）；任何写入使指纹变化后下一次查询在新快照上重算
   （`reused=false`）；`/api/admin/reset` 清空缓存与计数。

### 1.4 API 一览（共 31 个端点操作，OpenAPI 25 个主路径）

| 分组 | 方法与路径 | 说明 |
|---|---|---|
| meta | `GET /health` | 健康检查（Docker healthcheck 用） |
| meta | `GET /api/time` | 服务端当前 UTC 时间 |
| race | `GET /api/race` | 单场状态（发令时刻、挂旗状态） |
| race | `POST /api/race/start` | 登记发令时刻（body 省略 `start_time` 则取服务端当前时间） |
| race | `POST /api/admin/reset` | 清空全部业务数据并复位（演示/核对用，当前无鉴权） |
| 名单 | `GET /api/recall/list?include_removed=false` | 抢线名单 |
| 名单 | `POST /api/recall/boats` | 登记一艘抢线船（幂等；移除后重新登记会复活） |
| 名单 | `DELETE /api/recall/boats/{boat_id}` | 从名单更正移除（观察保留） |
| 名单 | `PUT /api/recall/list` | 整单替换名单（字符串或 `{boat_id,note}` 混合） |
| 旗手视图 | `GET /api/recall/return-status` | **还有哪些抢线船没退回** + 每船退回/重启详情与条件评估 |
| 成绩员视图 | `GET /api/scoring/restart-times` | **各船重新起航时刻**（`restart` 对象或 `null`） |
| 完赛时限 | `POST /api/finish/crossings` | 终点裁判按帆号登记过线（`crossed_at` 可倒序补记；省略取服务端时间）→ `201` 记录 `fin_...` |
| 完赛时限 | `GET /api/finish/crossings` | 过线记录列表（`?boat_id=&include_revoked=`，默认按时刻升序、排除已撤销） |
| 完赛时限 | `GET /api/finish/crossings/{id}` | 单条过线记录（`?include_revoked=true` 可查撤销件） |
| 完赛时限 | `DELETE /api/finish/crossings/{id}` | **按记录号撤销**（软撤销留痕；重复/不存在 `404`） |
| 完赛时限 | `GET /api/finish/closing` | **关门时刻** + 所据最早有效过线记录 + 全场每船判定与计数 + `closing_cache` 复用标记 |
| 完赛时限 | `GET /api/finish/results` | 全部帆号结果（`?boat_id=X` 等价单船查询） |
| 完赛时限 | `GET /api/finish/results/{boat_id}` | **按帆号查所据过线记录号 `basis_crossing_id`、`closing_at`、结果码/标签**（窗口内/超时/暂无有效过线） |
| 观察 | `GET /api/observations?boat_id=&kind=&include_deleted=` | 查询观察（默认按事件时刻升序、排除软删） |
| 观察 | `POST /api/observations` | 单条登记（现场报退回/过线；`observed_at` 可早于已有记录） |
| 观察 | `GET/PATCH/DELETE /api/observations/{id}` | 单条查/改/软删 |
| 批次 | `POST /api/observations/batch` | 录像成批补记/改删，整批事务生效 |
| 批次 | `GET /api/observation-batches`、`GET /api/observation-batches/{id}` | 批次清单与原始操作核对 |
| 降旗 | `POST /api/flag/lower` | 确认降旗；`201` 新凭条 / `200 replayed=true` 原凭条 / `409` 条件未到 |
| 降旗 | `GET /api/flag/status` | 挂旗状态 + 实时条件评估 + 当前凭条摘要 |
| 降旗 | `GET /api/flag/receipt` | 原始凭条（含理由与所据观察快照），无凭条 404 |
| 降旗 | `GET /api/flag/receipts` | 全部凭条（单场正常仅 1 条） |
| 降旗 | `GET /api/flag/attempts` | 裁定痕迹（受理/退回/重放） |

统一错误体：`{"error":{"code":"...","message":"...","details":{...}}}`。
主要错误码：`VALIDATION_ERROR`(422)、`NOT_FOUND`/`OBSERVATION_NOT_FOUND`/
`FINISH_CROSSING_NOT_FOUND`/`BATCH_NOT_FOUND`/`RECEIPT_NOT_FOUND`(404)、
`BOAT_NOT_IN_LIST`(404)、`BATCH_TARGET_NOT_FOUND`(404)、
`BATCH_TARGET_DELETED`(409)、`RACE_START_NOT_SET`(409)、`CONDITIONS_NOT_MET`(409)。

> 完赛接口另有一组**兼容别名**（同一处理函数，不出现在 `/docs` 主列表中）：
> `POST /api/finish/records`、`POST /api/finish`、`POST /api/finish-times`、
> `DELETE /api/finish/records/{id}`、`GET /api/finish/closing-time`、
> `GET /api/finish/deadline`、`GET /api/finish`、`GET /api/finish-times`
> （可带 `?boat_id=`）、`GET /api/finish-times/{boat_id}`、
> `GET /api/finish/by-boat/{boat_id}`、`GET /api/finish/boat/{boat_id}`、
> `GET /api/scoring/finish-times` 与 `GET /api/scoring/finish-times/{boat_id}`。
> 新集成请优先使用上表的 `/api/finish/...` 主路径。

### 1.5 与题目要求的对应

| 题目要求 | 实现位置 | 验证 |
|---|---|---|
| 旗手查未退回船 | `GET /api/recall/return-status` | B4/B10/D1d |
| 成绩员查重起航时刻 | `GET /api/scoring/restart-times` | A5/A8/B5/B11 |
| FastAPI 单场 + SQLite 三类保存 | `app/main.py`、`app/db.py`、`race/ocs_boats/observations` | 全套脚本 |
| 两类时刻分别登记 | `kind=return/outward`，`POST /api/observations` | A2/A4/B 系列 |
| 倒序补记、重启取退回后首次过线 | `services._restart_from`（读时重算） | A2→A5 |
| 满 4 分钟 **或** 全部退回才可降旗；未到退回并维持挂旗 | `services.evaluate_recall` / `confirm_lowering` | B2/B3、D1b、D2、D3 |
| 录像成批补记/改删、整批生效 | `POST /api/observations/batch` 单事务 | A6–A10、B9 |
| 裁判核对期间现场仍可报退回/确认 | WAL + IMMEDIATE 事务 + 并发场景 | C1–C6 |
| 以入账时名单/观察/服务端时间为准 | 凭条 `snapshot_json` + `confirmed_at` | B7/B8/B14 |
| 之后更正名单/观察仍更新起航判定 | 判定全部读时重算 | B11、D1f–D1g |
| 重报返回原凭条、保留理由与所据观察 | 幂等键 + 单场原凭条短路 | B13–B18、D1h、D2b |
| Docker Compose 启动、`/docs` 演示 | `Dockerfile`、`docker-compose.yml`、`/docs` | 见第 2、3 节说明 |
| **完赛时限：按帆号登记过线、倒序补记、按记录号撤销** | `POST/GET/DELETE /api/finish/crossings`、`finish_crossings` 表 | F1a–F1d、F4b–F4i、F5 |
| **每船取发令后最早有效过线；在列抢线船须晚于现有重启时刻** | `services.evaluate_finish_fleet` + `_finish_crossing_invalid_reasons` 复用 `_restart_from` | F1n、F3c–F3r |
| **最早有效过线 + 20 分钟关门；恰好到点算窗口内** | `FINISH_WINDOW_SECONDS=1200`、闭区间 `<=` 判定 | F1e–F1g、F4d |
| **按帆号查所据记录号/关门时刻/结果三态；无有效过线关门留空** | `GET /api/finish/results/{boat_id}`（顶层 `basis_crossing_id/closing_at/result_status`） | F1g–F1j、F4k–F4m |
| **补记/撤销或更正发令、名单、召回观察后全船按新时限重判** | 判定全部读时重算；指纹缓存随内容失效 | F2g–F2k、F3f–F3s、F4 |
| **单次查询同一份已入账数据；核算期间报线仍可入账** | 显式读事务快照 + WAL + IMMEDIATE 写 | F6a–F6e |
| **依据未变连查不同帆号复用已算关门时刻** | `FinishClosingCache`（内容指纹 + `closing_cache.reused/hits/misses`） | F2d–F2e、F2h–F2j |
| **Compose 启动并在 /docs 演示「补记更早有效过线后窗口内船变超时」** | 第 3.2 节 curl 路线（已实跑）+ `verify_finish.py` F2 | F2c–F2g |

---

## 2. 启动

### 2.1 Docker Compose（题目指定方式，推荐）

```bash
# 在 /workspace（本目录）下
docker compose up --build -d          # 构建并后台启动 race-api
docker compose ps                     # 健康状态
docker compose logs -f race-api        # 看日志

# 浏览器打开 Swagger 演示
open http://localhost:8000/docs      # 或直接访问 http://localhost:8000/ （会跳转 /docs）
```

- 数据保存在命名卷 `race-data`（容器内 `/data/race.db`），`docker compose down`
  （不加 `-v`）后数据保留；`docker compose down -v` 可彻底清除。
- 首次启动且库为空时，`SEED_DEMO=1` 会播种一场演示赛：发令时刻=容器启动时刻，
  名单含 `GBR-1`、`FRA-2` 两艘示例抢线船、暂无观察，便于在 `/docs` 上手。
  完赛记录初始为空，可按第 3.2 节路线现场登记。
- 容器内运行两套端到端核对（均会调用 reset 复位数据；先召回 55 项、后完赛 72 项）：

```bash
docker compose run --rm verify
# 也可只跑其中一套：
docker compose run --rm verify sh -c "python scripts/verify_finish.py"
```

### 2.2 无 Docker 时的本地等效运行（本交付环境实际采用）

当前沙箱内没有 `docker`/`dockerd`/`podman` 与 `/var/run/docker.sock`，无法执行
Compose；为完成真实验证，使用与 `requirements.txt` 相同的锁定版本建立虚拟环境，
以与 Dockerfile 相同的 Uvicorn 命令启动：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
RACE_DB=./data/race.db SEED_DEMO=1 \
  uvicorn app.main:app --host 0.0.0.0 --port 8000
# 另一个终端（脚本只用标准库，系统 Python 即可）：
python scripts/verify_flow.py        # 召回/降旗 55 项
python scripts/verify_finish.py      # 完赛时限 72 项
```

应用与脚本均为纯 Python；核对脚本只用标准库，可用系统 Python 直接运行。

---

## 3. `/docs` 演示路线（建议顺序）

Swagger UI 中每个端点都可「Try it out」。也可用 curl。

### 3.1 个别召回与降旗路线（原有功能）

```bash
BASE=http://localhost:8000

# 0) 看服务端时间（演示脚本用它对齐发令时刻）
curl -s $BASE/api/time

# 1) 登记发令时刻（例如 40 秒前，使 4 分钟条件尚未满足）
T0=$(date -u -d '40 seconds ago' +%Y-%m-%dT%H:%M:%S+00:00)
curl -s -X POST $BASE/api/race/start -H 'Content-Type: application/json' \
  -d "{\"start_time\":\"$T0\"}"

# 2) 挂出个别召回旗后登记抢线船（或用播种的 GBR-1/FRA-2）
curl -s -X POST $BASE/api/recall/boats -H 'Content-Type: application/json' -d '{"boat_id":"GBR-1"}'

# 3) 旗手查看：此刻 GBR-1 还没退回
curl -s $BASE/api/recall/return-status

# 4) 现场分别报：船身完全退回（+10s）、再次向赛道过线（+20s）
curl -s -X POST $BASE/api/observations -H 'Content-Type: application/json' \
  -d '{"boat_id":"GBR-1","kind":"return","observed_at":"<T0+10s>"}'
curl -s -X POST $BASE/api/observations -H 'Content-Type: application/json' \
  -d '{"boat_id":"GBR-1","kind":"outward","observed_at":"<T0+20s>"}'

# 5) 成绩员查重新起航时刻
curl -s $BASE/api/scoring/restart-times

# 6) 条件未到先试确认（若还有船未退回且未满 4 分钟 -> 409，旗保持挂起）
curl -s -i -X POST $BASE/api/flag/lower -H 'Content-Type: application/json' -d '{}'

# 7) 全部退回后确认降旗 -> 201 凭条
curl -s -X POST $BASE/api/flag/lower -H 'Content-Type: application/json' \
  -d '{"idempotency_key":"demo-1","confirmed_by":"flag-officer"}'

# 8) 裁判录像批次改删/补记（整批事务）
curl -s -X POST $BASE/api/observations/batch -H 'Content-Type: application/json' -d '{
  "source":"video","operations":[
    {"op":"delete","id":"<return-obs-id>"},
    {"op":"create","boat_id":"GBR-1","kind":"return","observed_at":"<T0+12s>"}
  ]}'

# 9) 旧依据失效后重报确认 -> 200 replayed=true，返回的仍是第 7 步原凭条
curl -s -X POST $BASE/api/flag/lower -H 'Content-Type: application/json' \
  -d '{"idempotency_key":"demo-1"}'
curl -s $BASE/api/flag/receipt        # 凭条快照保留首次入账的名单与观察
```

`scripts/verify_flow.py` 把以上路径（含倒序补记与旧依据失效重报）全部自动化并断言。

### 3.2 完赛时限演示：补记更早的有效过线后，原在窗口内的船变为超时

在 Swagger `/docs` 的 **finish** 分组里逐端点 Try it out，或用下面这段可直接复制的
bash（`date -d "@…"` 为 GNU date，Debian 镜像与本环境均可用；该路线已在交付环境
实跑，输出见第 4.1 节 F2）。为让时间偏移精确，T0 取 2 小时前作为发令锚点；
演示前调用 reset 得到干净数据（仅演示/核对用，无鉴权）：

```bash
BASE=http://localhost:8000
T0=$(( $(date -u +%s) - 7200 ))          # 发令锚点（2 小时前）
ts() { date -u -d "@$((T0 + $1))" +%Y-%m-%dT%H:%M:%S+00:00; }  # ts <相对秒偏移>

curl -s -X POST $BASE/api/admin/reset
curl -s -X POST $BASE/api/race/start -H 'Content-Type: application/json' \
  -d "{\"start_time\":\"$(ts 0)\"}"

# 初始两条过线（均为不在抢线名单的船，只需晚于发令即有效）：
#   OLD @ 发令后 +3600s（当时全场最早）；VIC @ +4200s
curl -s -X POST $BASE/api/finish/crossings -H 'Content-Type: application/json' \
  -d "{\"boat_id\":\"OLD\",\"crossed_at\":\"$(ts 3600)\"}"
curl -s -X POST $BASE/api/finish/crossings -H 'Content-Type: application/json' \
  -d "{\"boat_id\":\"VIC\",\"crossed_at\":\"$(ts 4200)\"}"

# 查 VIC：旧关门 = OLD(+3600) + 20min = T0+4800；VIC@+4200 <= 关门 -> 窗口内
curl -s $BASE/api/finish/results/VIC | python3 -m json.tool
# 关键字段：result_status="WITHIN_WINDOW"（窗口内）
#           basis_crossing_id=<VIC 的 fin_ 记录号>
#           closing_at=T0+4800；boat.window_margin_seconds=600

# 裁判倒序补记一条更早的“有效”过线 NEW @ +2900（早于 OLD 的 +3600）
curl -s -X POST $BASE/api/finish/crossings -H 'Content-Type: application/json' \
  -d "{\"boat_id\":\"NEW\",\"crossed_at\":\"$(ts 2900)\"}"

# 再查 VIC：新关门 = NEW(+2900) + 20min = T0+4100；VIC@+4200 > 关门 -> 超时
curl -s $BASE/api/finish/results/VIC | python3 -m json.tool
# 关键字段：result_status="OVERTIME"（超时）
#           basis_crossing_id 仍是 VIC 自己的那条记录（未被补记改写）
#           closing_at=T0+4100；boat.window_margin_seconds=-100
#           closing_cache.reused=false（依据变化后重新核算）
curl -s $BASE/api/finish/closing | python3 -m json.tool
# counts = {boats:3, within_window:2 (NEW/OLD), overtime:1 (VIC), no_valid_finish:0}
# closing_basis = NEW 的 fin_ 记录
```

反过来，调用 `DELETE /api/finish/crossings/<NEW 的记录号>` 撤销这条更早补记后，
关门会退回 T0+4800，VIC 立即恢复「窗口内」——撤销同样触发全量重判。

若想演示**抢线船约束**：先 `POST /api/recall/boats` 登记帆号（或用播种的
GBR-1/FRA-2），再按第 3.1 节第 4–5 步登记 return/outward 建立重新起航时刻；
在重启判定出现之前，该船的终点过线在 `/api/finish/results/{帆号}` 中为
`NO_VALID_FINISH`，其过线记录的 `invalid_reasons` 含
`RESTART_NOT_DETERMINED`；过线时刻不晚于重启时刻时含
`CROSSING_NOT_AFTER_RESTART`。

---

## 4. 验证记录（交付前已实际执行）

### 4.1 自动化端到端核对

本次交付对**同一个运行中的服务**依次运行两套纯标准库核对脚本，合计
**127 项断言全部通过**（完赛套件连续运行 3 次结果一致，约 0.4–0.5 秒/次）：

| 脚本 | 断言 | 结果 | 机器报告 |
|---|---|---|---|
| `python scripts/verify_flow.py`（召回/降旗，原有） | 55 | **55 PASS / 0 FAIL** | `scripts/verify-report.json` |
| `python scripts/verify_finish.py`（完赛时限，新增） | 72 | **72 PASS / 0 FAIL**（连跑 3 次均绿） | `scripts/verify-finish-report.json` |

两个报告均为运行生成物，已被 `.gitignore`/`.dockerignore` 排除。本地实际启动方式：
用 `requirements.txt` 锁定版本在 Python 3.11 虚拟环境中以
`uvicorn app.main:app --host 127.0.0.1 --port 8000` 启动（与 Dockerfile 的
CMD 一致），并分别用系统 Python 运行上述脚本；另用 `bash /tmp/demo_finish.sh`
等价脚本实跑了第 3.2 节的 curl 演示路线。

**原有 `verify_flow.py` 覆盖（55 项，回归无变化）：**

- 命令：`python scripts/verify_flow.py`（对正在运行的 `http://127.0.0.1:8000`）
- 最终结果：**55 PASS / 0 FAIL**，套件耗时约 0.4 秒；机器可读报告见
  `scripts/verify-report.json`（运行生成，已被 `.gitignore` 忽略）。
- 覆盖 4 个场景：
  - **A 倒序补记与批次整批生效（11 项）**：先登记 `outward@发令+120s` 时
    `restart=null`（A3）；再倒序补记更早的 `return@+60s`，重启立即确定为
    `+120s`、所依退回 `+60s`（A5）；批次以「先 outward 后 return」的乱序操作
    为独立船 REV-2 成批补记，判定正确取 `return@+50 → outward@+100`（A6–A8）；
    含不存在删除目标的批次返回 `404 BATCH_TARGET_NOT_FOUND`，且同批合法 create
    回滚未入库（A9–A10）。
  - **B 条件未到拒绝 + 旧依据失效后降旗确认（19 项，题目指定试项）**：
    发令设于 40 秒前（4 分钟未到）、名单 B-1/B-2 无观察时确认 →
    `409 CONDITIONS_NOT_MET`，`not_returned=["B-1","B-2"]`，旗仍 `flying`、
    无凭条（B2–B3b）；两船分别登记 return/outward 后评估 `all_returned=true`，
    成绩员得到 B-1=`+20s`、B-2=`+25s` 重启时刻（B4–B5）；首次确认返回
    `201 rcp_...`、`reason=all_returned`，凭条快照含两船名单与 4 条观察及
    `confirmed_at` 服务端时间（B6–B8）；随后裁判批次**删除 B-2 的退回观察并把
    B-1 退回由 +10s 修正为 +12s/source=video**（B9）：实时评估变为
    `not_returned=["B-2"]`、时间条件仍 false（B10）；起航判定同步更新——
    B-2 重启消失、B-1 仍取 `+20s` 且所依退回变为 `+12s`（B11）；
    `GET /api/flag/status` 显示旗仍 `lowered`、凭条仍是原 id（B12）；
    **此时重报同一确认 → `200 replayed=true` 返回同一 `rcp_...`**（B13），
    原凭条中 B-2 退回仍为 `+15s/field`、B-1 退回仍为 `+10s/field`，
    `reason` 与 `confirmed_at` 不变、`requested_by` 仍为首次的 `verify-flow`
    （B14）；换幂等键重报仍返回唯一原凭条（B15–B17）；`flag_attempts` 留有
    rejected/accepted/replayed 完整痕迹（B18）。
  - **D 名单更正与时间分支（15 项）**：单条 PATCH/DELETE 与软删可见性（D0）；
    `PUT` 整单名单后 D-2 未退回被拒，`DELETE /boats/D-2` 移除名单后确认成功且
    凭条名单仅 D-1，再把 D-2 加回后实时判定恢复未退回而原凭条不动、无参重报
    返回原凭条（D1）；发令满 300 秒且无退回 → `reason=time_4min`（D2）；
    两条件同时满足 → `reason=both`（D3）。
  - **C 并发（6 项）**：14 线程并发混合写入/批次/确认/查询，无传输错误与 5xx；
    并发降旗状态码仅 `200/201/409`；DB 观察数 = 成功创建数 12；收尾后凭条仅 1 条、
    旗为 `lowered`。

**新增 `verify_finish.py` 覆盖（72 项，6 个场景）：**

- **F0 文档暴露（2 项）**：`/openapi.json` 含 5 个完赛主路径；`/docs` 返回
  Swagger 页面（F0a/F0b）。
- **F1 基础规则与边界（15 项）**：四条记录登记与 `fin_` 记录号；关门=
  F-A@+1800+1200s=t0+3000、所据记录正确；计数 3 窗口内（含 EDGE@+3000
  恰好等于关门，`margin=0.0` 仍 `WITHIN_WINDOW`）/1 超时（LATE@+3001，
  `margin=-1`）；未知帆号返回 200 `NO_VALID_FINISH` 且仍带统一关门；
  `?boat_id=`、`/by-boat/` 别名、按帆号过滤；恰好发令时刻的过线因严格
  「发令后」判无效（`CROSSING_NOT_AFTER_START`）；省略时刻取服务端时间。
- **F2 题目指定演示 + 缓存复用（11 项）**：初始 OLD@+3600/VIC@+4200 时
  VIC 为窗口内（关门 t0+4800、余量 +600），reset 后首查 `reused=false`；
  连查 OLD 时 `closing_at` 字符串完全相同且 `reused=true、hits≥1`；
  倒序补记 NEW@+2900 后 **VIC 变为 `OVERTIME`（关门 t0+4100、余量 -100，
  所据仍是 VIC 自己的记录号）**，且指纹变化后重算 `reused=false`；
  NEW 成为关门依据；OLD 仍在新窗口内并再次命中缓存；全场计数
  `{within:2, overtime:1}`。
- **F3 OCS 重启约束与四类依据更正级联（19 项）**：O1/O2 建立重启
  （+900/+500）后初始关门依 O2@+2000=t0+3200；在列且无重启的 O3 其
  @+2600 记录标 `RESTART_NOT_DETERMINED` 且不提前关门；把发令更正到
  t0+2500 后 O2@+2000 因 `CROSSING_NOT_AFTER_START` 失效、关门改依
  O1@+3000→t0+4200；移除 O3 名单后其 @+2600 生效、关门提前到 t0+3800；
  重新列入 O3 后关门恢复；补 return/outward（重启 +2550）使 f3@+2600
  生效；再 PATCH 该 outward 到 +2700（晚于过线），重启判定同步为 +2700、
  f3 因 `CROSSING_NOT_AFTER_RESTART` 失效、关门恢复 t0+4200。
- **F4 撤销与关门留空（14 项）**：撤销 A 的所据记录后 A 无有效过线、关门
  改依 B@+1500→t0+2700；`include_revoked` 留痕、默认详情 404、重复撤销/
  不存在记录均 `404 FINISH_CROSSING_NOT_FOUND`；撤销全部记录后
  `closing_at=null`、`closing_basis=null`、计数全 0，单船与任意帆号查询
  均为 `NO_VALID_FINISH` 且关门留空。
- **F5 倒序排序与兼容路径（6 项）**：同船先登 @+500 再补 @+300，列表按
  事件时刻升序、所据取 @+300 记录；`POST /api/finish/records` 与
  `GET /api/finish/deadline` 别名可用。
- **F6 并发（5 项）**：14 线程混合 8 条并发报线 + 5 次关门核算 + 3 次单船
  查询 + 1 次未知帆号查询，无传输错误/5xx、查询全 200；收尾记录总数
  9=1 种子+8 并发无丢失；收尾与并发过程中的每份关门响应都满足
  `closing_at == closing_basis.crossed_at + 1200s` 且每船状态与同一关门
  一致。

### 4.2 交付前核对中发现并修复的真实问题

首轮运行（39 项断言中 9 项失败/报错）暴露了 3 个实现问题，均已修复并回归：

1. **并发下 SQLite 跨线程报错导致 500**：FastAPI 同步 yield 依赖的连接可能在
   线程池的不同线程中创建与关闭，触发
   `sqlite3.ProgrammingError: SQLite objects created in a thread can only be used in that same thread`。
   修复：请求级连接使用 `check_same_thread=False`（每请求独占、请求内串行，
   写串行仍由 `BEGIN IMMEDIATE`/busy_timeout/WAL 保证）。修复后场景 C 全绿。
2. **批次详情返回结构嵌套错误**：`GET /api/observation-batches/{id}` 把整个请求体
   当作 `operations`（返回 `operations: {operations:[...], source,...}`）。
   修复：解析原始 `ops_json` 后只对外暴露操作列表及批次级参数（A7 现已断言）。
3. **空请求体确认降旗 422**：`POST /api/flag/lower` 的 body 原为必填模型，
   无 body 的重报被校验拦截。修复：body 改为可选（`LowerIn | None = None`），
   空体按默认请求处理（C4、D1h 已覆盖）。

此外完成：`python -m compileall` 全通过（`app/` 与两个核对脚本）；`ruff check`
对 `app/` 与 `scripts/verify_finish.py` 仅剩 FastAPI `Depends()` 默认参数
（B008，框架标准用法，与既有 `main.py` 一致）和 `UP007/UP017/FURB162/BLE001`
等与 `scripts/verify_flow.py` 同款的风格提示，`ruff check --select F` 对新脚本
全通过、无未用导入；`docker-compose.yml` 通过 PyYAML 解析并核对两个服务、端口、
健康依赖与新的 verify 命令（`sh -c "python scripts/verify_flow.py && python
scripts/verify_finish.py"`）；运行中的服务 `/docs` 与 `/openapi.json` 返回 200，
OpenAPI 共 **25 个路径 / 31 个端点操作**（完赛主路径 5 个、操作 7 个；兼容别名
`include_in_schema=False`）。

**本轮新增完赛功能的核对情况（如实记录）：**

- 新脚本首轮运行 70 PASS / 2 FAIL，两个失败都在**测试脚本自身**而非应用：
  1. F1g 边界断言写成 `abs(margin or 999) < 0.01`，合法的 `margin=0.0` 被
     `or` 当成假值替换成 999；改为显式 `is not None` 判断后通过（应用返回的
     `margin=0.0` 本身正确，恰好到点判定无误）。
  2. 脚本的 `call()` 助手对 `/docs` 的 HTML 响应也尝试 `json.loads`，
     `JSONDecodeError` 被兜底 `except Exception` 误报成传输错误（status=0）；
     修复为非 JSON 响应返回 `{"_raw": raw}`（与 HTTP 错误分支一致），F0b 通过。
  修复后 72/72，并连续 3 次运行稳定。
- 缓存设计自查中发现：指纹最初只覆盖判定字段，若裁判只改备注/来源等展示字段，
  缓存视图里的回显字段可能短暂陈旧。已把指纹改为三类相关表 + race 的**整行内容
  哈希**：任何写入都使指纹变化并重算，而连续只读查询（题目要求的连查不同帆号）
  仍稳定命中复用，F2 的 `reused` 断言在改动后依然全绿。
- 交付前还实跑了第 3.2 节的完整 curl/bash 演示路线（`/tmp/demo_finish.sh`，
  逻辑与 README 代码块一致）：补记前 VIC `WITHIN_WINDOW margin=+600`，
  补记 NEW@+2900 后 VIC `OVERTIME margin=-100`、关门由 T0+4800 变为
  T0+4100，与脚本断言一致。

### 4.3 未在本环境执行的验证（如实说明）

- 本沙箱**没有 Docker 运行时**（无 `docker`/`docker compose`/`podman` 二进制，
  无 `/var/run/docker.sock`，当前用户无 sudo；容器内仅见 `docker-init` 与
  挂载的 docker-init 可执行文件，没有 daemon/CLI），因此**未实际执行
  `docker compose build/up` 与镜像内 `verify` 服务**。Dockerfile 与 Compose 已按
  标准写法编写并通过 YAML 静态解析；应用逻辑已用 `requirements.txt` 中同一批锁定
  版本（FastAPI 0.115.6 / Uvicorn 0.34.0 / Pydantic 2.10.4）在 Python 3.11.2
  虚拟环境下以与 Dockerfile 相同的 Uvicorn 命令、分别用空库与 `SEED_DEMO=1`
  新库实跑：召回套件 55/55、完赛套件 72/72（连跑 3 次稳定），第 3.2 节演示
  bash 路线实跑符合预期。建议在有 Docker 的环境补跑：
  `docker compose up --build -d` → 打开 `/docs` 按 3.2 演示 →
  `docker compose run --rm verify`（容器内依次跑两套共 127 项）。
- 未做浏览器内 Swagger UI 的人工点击验证；`/docs` HTML 与 `/openapi.json`
  均经 HTTP 200 与脚本断言核对，Swagger 资源走公网 CDN（与原交付相同）。

---

## 5. 待补内容 / 已知限制

1. **鉴权与角色**：当前无登录/权限，旗手、成绩员、裁判共用同一 API；
   `/api/admin/reset` 与所有写接口在生产部署前必须加认证授权（如 OIDC/API Key +
   角色），并建议把 reset 限制为本地/运维操作或移除。
2. **Docker 路径待在真实 Docker 环境复核**：镜像构建、Compose 启动、命名卷权限、
   容器内 `verify` profile 尚未在本机执行（见 4.3）。
3. **单场模型**：`race` 固定单行，面向「一场比赛」；多场次/多赛场、历史归档、
   赛历与队伍主数据需要扩展（当前船号为自由字符串）。
4. **规则完整度**：4 分钟阈值按题面硬编码为 240 秒；未实现完整 RRS 程序
   （X 旗+声响信号的展示状态机、旗舰/信号船状态、DSQ/U 旗等处罚判定）；
   降旗凭条一旦生成不可变更，也没有「降旗后重新挂旗/第二次召回」流程——
   若赛事需要重开召回，需增加新的旗态周期与凭条链。
5. **时间与信任**：事件时间由客户端上报（倒序补记是明确需求），未做合理性校验
   （如未来时间、相对发令的宽限）；服务端时间仅用于降旗条件与凭条入账时间。
   生产可加时间戳校验、时区展示与操作人留痕（`confirmed_by` 已可传但未强制）。
6. **观察配对的边界语义**：多轮 return/outward 时，重启取「最早存在前置 return 的
   outward」，凭条 basis return 取该 crossing 前最近一条 return；若业务要求严格的
   单循环状态机（一次退回只对应一次过线），可再加序列校验或显式状态字段。
7. **测试与工程化**：目前是黑盒端到端脚本（`scripts/verify_flow.py` 55 项、
   `scripts/verify_finish.py` 72 项，均仅用标准库），尚无 pytest 单元测试、CI、
   覆盖率与前端界面；`/docs` 是 Swagger 演示界面而非裁判大屏/移动端。后续可补
   pytest + TestClient 单测、GitHub Actions、一个只读完赛看板。
8. **存储与备份**：SQLite 单文件适合单场低并发；建议定期备份 `/data/race.db`，
   或在多裁判高并发场景迁移 Postgres（数据访问集中在 `app/db.py`/`services.py`，
   迁移面可控）；凭条/关门核算结果可增加导出 JSON/PDF 的接口。
9. **完赛时限的边界与扩展**：
   - 关门规则按题面硬编码为最早有效过线 + 1200 秒；20 分钟阈值若赛事可配置，
     应落到 `race` 表或赛事配置并让缓存指纹包含该值（指纹已含常量，改常量需重启）。
   - 终点过线目前只支持单条登记与软撤销（与观察记录不同，暂无 PATCH 更正与
     录像批次接口）；裁判误录时可撤销后重登，或后续复用批次框架扩展
     `finish_crossings` 的 batch 操作。
   - 关门缓存是**单进程内存缓存**（Compose 默认单 uvicorn 进程，已满足
     「连查复用」）；若未来以多 worker/多副本部署，各进程缓存各自有效（指纹
     保证正确性，只是复用率下降），或改为基于 SQLite 版本号/Redis 的共享缓存。
   - 有效性比较采用严格「晚于」发令/重启（题面「发令后」「晚于」），仅关门
     窗口按题面采用恰好到点含等号；若裁判规则要求发令/重启边界也含等号，
     调整 `_finish_crossing_invalid_reasons` 的比较即可。
   - 帆号仍是自由字符串，没有独立船只主数据；舰队口径为「在列抢线船 ∪ 有
     有效过线的帆号」，任意其他帆号的单船查询也会返回三态结果而不 404。

---

## 6. 交付文件核对

```
app/__init__.py  app/main.py  app/schemas.py  app/services.py
app/db.py  app/errors.py  app/timeutil.py
scripts/verify_flow.py  scripts/verify_finish.py
Dockerfile  docker-compose.yml  requirements.txt
.dockerignore  .gitignore  README.md
```

本次（完赛时限需求）实际改动：

- `app/db.py`：新增 `finish_crossings` 表与两个索引（`CREATE TABLE IF NOT
  EXISTS`，已有命名卷库启动时自动建表，无需迁移脚本）。
- `app/schemas.py`：新增 `FinishCrossingIn`。
- `app/services.py`：新增完赛核算子系统（过线 CRUD/软撤销、依据指纹、
  `FinishClosingCache`、有效性判定、`evaluate_finish_fleet`、快照查询入口、
  单船/全场结果），`reset_all` 清空新表与缓存。
- `app/main.py`：新增 `finish` 标签与 7 个主端点 + 兼容别名，更新标题/描述/版本。
- `scripts/verify_finish.py`：新增 72 项端到端核对（可执行，仅标准库）。
- `docker-compose.yml`：verify 服务改为依次运行两套脚本；`.gitignore`/
  `.dockerignore` 忽略新报告；`README.md` 全面更新。

工作区为 git 仓库 `main` 分支；按约定**未自动 commit**。运行核对后生成的
`scripts/verify-report.json`、`scripts/verify-finish-report.json` 与
`__pycache__`、`data/`、`*.db*` 均已被 `.gitignore`/`.dockerignore` 排除。
