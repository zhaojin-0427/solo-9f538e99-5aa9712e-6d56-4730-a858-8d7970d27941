# 帆船赛个别召回（OCS）单场 API

FastAPI + SQLite 的单场帆船赛个别召回旗业务后端：登记发令时刻与抢线名单，
分别记录「船身完全退回起航侧」和「再次向赛道过线」两类观察，支持倒序补记、
录像批次整批补记/改删、降旗条件裁定与不可变降旗凭条。启动后在 `/docs` 可直接
交互演示。

> 时间约定：所有时间在库中以 **UTC ISO-8601（毫秒 + `Z`）** 存储；客户端传入
> 不带时区的时间按 UTC 解释。降旗条件一律以**服务端时钟**为准，可用
> `GET /api/time` 或各响应里的 `server_time` 对齐。

---

## 1. 实际实现

### 1.1 技术栈与目录

- Python 3.11+（Docker 镜像基于 `python:3.12-slim`）、FastAPI 0.115、Pydantic v2、
  Uvicorn 0.34；仅依赖 `fastapi` / `uvicorn[standard]` / `pydantic`（见 `requirements.txt`）。
- SQLite 单文件库（默认 `data/race.db`，容器内 `/data/race.db`，命名卷持久化），
  WAL 模式 + `busy_timeout`；零额外服务。
- Dockerfile + `docker-compose.yml`（含 `race-api` 主服务与可选 `verify` 核对服务）。
- `scripts/verify_flow.py`：仅用标准库的端到端核对脚本，55 项断言，覆盖题目要求的
  倒序补记与「旧依据失效后的降旗确认」，以及批次原子性、名单更正、四分钟分支、并发。

```
/workspace
├── Dockerfile.................... 容器镜像（安装依赖、拷贝 app 与 scripts、健康检查）
├── docker-compose.yml............ race-api(8000) + 可选 verify profile
├── requirements.txt.............. 锁定版本的 Python 依赖
├── .dockerignore / .gitignore
├── app/
│   ├── main.py................... FastAPI 应用、全部路由、统一错误响应、启动播种
│   ├── schemas.py................ Pydantic 请求模型（批次操作为判别联合）
│   ├── services.py............... 领域逻辑：判定算法、条件评估、批次事务、凭条幂等
│   ├── db.py..................... SQLite 连接、schema、BEGIN IMMEDIATE 事务
│   ├── errors.py................. ApiError / NotFound / Conflict
│   └── timeutil.py............... UTC 时间解析与序列化
└── scripts/
    └── verify_flow.py............ 端到端核对脚本（运行后生成 verify-report.json）
```

### 1.2 数据模型（SQLite）

| 表 | 作用 | 关键字段 |
|---|---|---|
| `race` | 单场唯一行（`id=1`） | `start_time` 发令时刻、`flag_state` `flying/lowered`、`lowered_at` 首次降旗入账时刻 |
| `ocs_boats` | 抢线（OCS）名单 | `boat_id` 主键、`note`、`added_at`、`removed_at`（软移除，更正留痕；重新登记可复活） |
| `observations` | 观察记录 | `id`、`boat_id`、`kind` `return`(完全退回起航侧) / `outward`(再次向赛道过线)、`observed_at` 事件时刻、`source` `field/video/manual`、`batch_id`、`note`、`created_at/updated_at`、`deleted_at`（软删除） |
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

### 1.4 API 一览（共 24 个端点，OpenAPI 20 个路径）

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
`BATCH_NOT_FOUND`/`RECEIPT_NOT_FOUND`(404)、`BOAT_NOT_IN_LIST`(404)、
`BATCH_TARGET_NOT_FOUND`(404)、`BATCH_TARGET_DELETED`(409)、
`RACE_START_NOT_SET`(409)、`CONDITIONS_NOT_MET`(409)。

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
| Docker Compose 启动、`/docs` 演示 | `Dockerfile`、`docker-compose.yml`、`/docs` | 见第 3、4 节说明 |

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
- 容器内运行同一套端到端核对（会调用 reset 复位数据）：

```bash
docker compose run --rm verify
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
# 另一个终端：
python scripts/verify_flow.py
```

应用与脚本均为纯 Python；核对脚本只用标准库，可用系统 Python 直接运行。

---

## 3. `/docs` 演示路线（建议顺序）

Swagger UI 中每个端点都可「Try it out」。也可用 curl：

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

---

## 4. 验证记录（交付前已实际执行）

### 4.1 自动化端到端核对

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

此外完成：`python -m compileall` 全通过；`ruff check` 仅剩 FastAPI
`Depends()` 默认参数（B008，框架标准用法）与少量风格建议，无未用导入/语法错误；
`docker-compose.yml` 通过 YAML 解析并核对服务、端口、健康依赖与 verify 命令；
`/docs` 与 `/openapi.json` 对运行中的服务返回 200（24 个端点全部在 OpenAPI 中）。

### 4.3 未在本环境执行的验证（如实说明）

- 本沙箱**没有 Docker 运行时**（无 `docker`/`docker compose`/`podman` 二进制，
  无 `/var/run/docker.sock`，当前用户无 sudo），因此**未实际执行
  `docker compose build/up` 与镜像内 `verify` 服务**。Dockerfile 与 Compose 已按
  标准写法编写并通过静态解析；应用逻辑已用 `requirements.txt` 中同一批锁定版本
  （FastAPI 0.115.6 / Uvicorn 0.34.0 / Pydantic 2.10.4）在 Python 3.11 下以相同
  Uvicorn 命令实跑，55 项核对全部通过。建议在有 Docker 的环境补跑：
  `docker compose up --build -d` → 打开 `/docs` → `docker compose run --rm verify`。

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
7. **测试与工程化**：目前是黑盒端到端脚本（`scripts/verify_flow.py`），尚无
   pytest 单元测试、CI、覆盖率与前端界面；`/docs` 是 Swagger 演示界面而非裁判
   大屏/移动端。后续可补 pytest + TestClient 单测、GitHub Actions、一个只读看板。
8. **存储与备份**：SQLite 单文件适合单场低并发；建议定期备份 `/data/race.db`，
   或在多裁判高并发场景迁移 Postgres（数据访问集中在 `app/db.py`/`services.py`，
   迁移面可控）；凭条快照可增加导出 JSON/PDF 的接口。

---

## 6. 交付文件核对

```
app/__init__.py  app/main.py  app/schemas.py  app/services.py
app/db.py  app/errors.py  app/timeutil.py
scripts/verify_flow.py
Dockerfile  docker-compose.yml  requirements.txt
.dockerignore  .gitignore  README.md
```

工作区为 git 仓库 `main` 分支，以上均为本次新增/修改的未提交改动（按约定未自动
commit）；运行核对后生成的 `scripts/verify-report.json` 与 `__pycache__`、
`data/`、`*.db*` 均已被 `.gitignore`/`.dockerignore` 排除。
