# gateway-counter-query

网关请求计数 `http_requests_total` 已迁移到新监控分片。本服务提供查询 API，从
**两套 Prometheus**（旧分片 / 新分片）读取同一指标的**原始样本**，按切换时刻拼接
后累计请求量，供值班员核对跨切换点的流量；另提供**补算 API**，从配置的初始时刻
起以零计数持续累计请求量，并记录“数据补到了哪一刻”。

## 计算口径

- **分片路由**：样本时间 `t < switchover` 取旧分片，`t >= switchover` 取新分片。
- **基准**：取 `start` 时刻的样本，或 `[start-300s, start]` 内最近的一个样本
  （`BASELINE_LOOKBACK_SECONDS` 可调）。
- **累加**：对 `(start, end]` 内样本按时间排序，累加相邻样本差值（首个差值为
  `首个窗内样本 - 基准`）；**读数下降时（计数器重置/换分片）计入后一个读数本身**。
- **按需取数**：只访问实际持有所需时间戳的分片。区间和基准都落在一侧时，另一侧
  离线不影响出数（先查新分片，若基准已在新侧找到且区间不跨切换点，则不再访问旧
  分片）。响应里的 `shards_queried` 可验证这一点。
- **在途快照**：切换时刻在查询**受理时**快照一次，查询期间值班员可通过
  `PUT /config/switchover` 修正，在途查询仍用受理时的值（响应回显实际使用的
  `switchover`）。

## 补算（累计值 + 进度）

- **起点**：`INITIAL_TIME` 配置的初始时刻，`total=0`、`progress=INITIAL_TIME`。
- **补算口径**：`POST /backfill {"target": ...}` 对 `(已确认 progress, target]`
  执行与 `GET /query` 完全相同的计算（同一切换时刻、同一 300s 基准回看、同一
  读数下降处理），得到增量。
- **一起生效**：增量累加到 `total`，`progress` 推进到 `target`，两者在同一次
  提交里可见（`/metrics` 不会看到新 total 配旧 progress）。`target` 已覆盖时
  直接返回当前结果（`already_covered=true`，不读分片）。
- **并发**：补算串行执行；后到的请求在锁内重新读取已确认 progress，因此同一段
  增量只计一次（同 target 的重复请求变成 no-op）。
- **切换时刻修订**：取数开始前快照切换时刻及其**修订号**；只要取数期间有人
  `PUT /config/switchover`（哪怕之后改回原值），本次补算整体退回，返回
  `409 switchover_changed` 并说明原因，已确认结果保留。
- **失败保留**：分片读失败/无样本/基准缺失等错误同样不改变已确认状态，错误体
  说明原因；恢复后原样重试即可从已确认 progress 继续。
- **持久化**：已确认状态原子写入 `STATE_FILE`（临时文件 + `os.replace`）。API
  重启后从这份结果接着补；文件不存在、损坏或初始时刻/选择器不匹配时从零开始
  并打警告。
- **/metrics**：直接返回内存中的已确认状态（不访问分片），因此分片卡住/在途
  补算时仍可抓取，并带 `gateway_backfill_in_progress` 标记。

## 目录

```
app/            FastAPI 查询服务
  core.py         纯逻辑：路由/基准/累加（可单测，fetcher 依赖注入）
  backfill.py     补算状态（原子持久化）+ 串行协调器 + metrics 渲染
  prom_client.py  Prometheus HTTP API 客户端（range-vector 取原始样本）
  config.py       环境配置 + 可热更新、带修订号的切换时刻
  main.py         HTTP 端点
datasource/     本地数据源：讲 Prometheus /api/v1/query 线格式的 stub + 样本 fixtures
scripts/demo.sh 端到端演示/冒烟（24 项断言）
tests/          单元测试（core 18 项 + backfill 19 项）
```

原始样本通过 Prometheus 的 range-vector 即时查询获取：
`GET /api/v1/query?query=http_requests_total[<dur>s]&time=<end>`，返回的 matrix
`values` 即未按 step 对齐的真实样本。接真实 Prometheus 时只需改
`PROM_OLD_URL` / `PROM_NEW_URL`。

## 运行

### Docker Compose（推荐）

```bash
docker compose up --build
# API:        http://localhost:8080
# 旧分片数据源: http://localhost:9101   新分片数据源: http://localhost:9102
```

`api` 服务以单实例（`replicas: 1`）运行，已确认的补算状态写入 `api-state`
命名卷；`docker compose down` 后卷保留，`down -v` 才会清空补算结果。

单侧离线演练：

```bash
docker compose stop prom-old   # 新侧查询照常；跨分片查询返回 502 shard_unavailable
docker compose start prom-old
```

### 本地直跑（开发）

```bash
pip install -r app/requirements.txt
FIXTURE=datasource/fixtures/old_shard.json PORT=9101 python3 datasource/server.py &
FIXTURE=datasource/fixtures/new_shard.json PORT=9102 python3 datasource/server.py &
cd app && SWITCHOVER=1796025600 INITIAL_TIME=1796022000 \
  PROM_OLD_URL=http://localhost:9101 PROM_NEW_URL=http://localhost:9102 \
  STATE_FILE=/tmp/backfill.json \
  python3 -m uvicorn main:app --port 8000
```

### 环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `PROM_OLD_URL` / `PROM_NEW_URL` | `http://localhost:9101` / `:9102` | 旧/新分片地址 |
| `SWITCHOVER` | `0` | 初始切换时刻（unix 秒或 RFC3339），可运行时修改 |
| `INITIAL_TIME` | `0` | 补算起点；累计从此刻的零计数开始 |
| `METRIC` / `LABELS` | `http_requests_total` / 空 | 补算的指标与标签选择器 |
| `STATE_FILE` | 空（仅内存） | 已确认补算状态文件；compose 中挂载 `api-state` 卷 |
| `BASELINE_LOOKBACK_SECONDS` | `300` | 基准回看窗口 |
| `HTTP_TIMEOUT_SECONDS` | `5` | 读分片超时 |

## API

| 端点 | 说明 |
|---|---|
| `GET /query?start=&end=[&metric=][&labels=]` | 跨分片累计查询。`start`/`end` 支持 unix 秒或 RFC3339；`metric` 默认 `http_requests_total`；`labels` 形如 `job="gateway",instance="gw-1"` |
| `POST /backfill` | 补算到目标时刻，body `{"target": 1796029200}`（也接受 RFC3339）。按 `/query` 口径计算 `(已确认 progress, target]` 的增量并提交；已覆盖则原样返回 |
| `GET /backfill` | 查看已确认的累计值、进度、重置次数、最近成功时间，不访问分片 |
| `GET /metrics` | Prometheus 文本格式：`gateway_backfill_requests_total`、`gateway_backfill_progress_timestamp_seconds` 等 |
| `GET /config` | 查看当前切换时刻、分片地址、补算配置 |
| `PUT /config/switchover` | 修正切换时刻，body `{"switchover": 1796027400}`（也接受 RFC3339 字符串）。在途查询不受影响；在途补算会退回 |
| `GET /healthz` | 存活探针 |

示例（fixtures 的切换时刻 `T = 1796025600 = 2026-11-30T08:00:00Z`，补算起点
`INITIAL_TIME = 1796022000 = 2026-11-30T07:00:00Z`）：

```bash
# 跨切换点：旧分片 4 个样本 + 新分片 5 个样本，含 2 次计数器重置
curl -s "http://localhost:8080/query?start=$((T-600))&end=$((T+600))" | jq
# => {"status":"success","total":470,"resets":2,
#     "baseline":{"time":1796025000,"value":380,"shard":"old"},
#     "shards_queried":["new","old"], ...}

# 值班员修正切换时刻
curl -s -X PUT http://localhost:8080/config/switchover \
  -H 'Content-Type: application/json' -d '{"switchover": "2026-11-30T08:30:00Z"}'
```

### 补算 / 抓取示例

```bash
T=1796025600; INITIAL=1796022000
API=http://localhost:8080

# 1) 起点：零计数，进度在初始时刻
curl -s $API/backfill | jq '{total, progress}'
# => {"total": 0, "progress": 1796022000}

# 2) 第一次补算到 T+1800（按 /query 口径从 INITIAL 算起）：+1390
curl -s -X POST $API/backfill -H 'Content-Type: application/json' \
  -d "{\"target\": $((T+1800))}" | jq '{increment, resets_added, confirmed}'
# => {"increment":1390,"resets_added":3,
#     "confirmed":{"progress":1796027400,"total":1390,...}}

# 3) 再补到 T+3600：只算 (T+1800, T+3600] 的 +500，累计 1890
curl -s -X POST $API/backfill -H 'Content-Type: application/json' \
  -d "{\"target\": $((T+3600))}" | jq '{increment, confirmed}'
# => {"increment":500,"confirmed":{"progress":1796029200,"total":1890,...}}

# 4) 已覆盖的目标：直接返回，不读分片
curl -s -X POST $API/backfill -H 'Content-Type: application/json' \
  -d "{\"target\": $((T+600))}" | jq '{already_covered, increment, confirmed}'
# => {"already_covered":true,"increment":0,...}

# 5) 抓取已确认值（分片在途/离线也能抓；in_progress=1 表示有补算在跑）
curl -s $API/metrics
# gateway_backfill_requests_total 1890
# gateway_backfill_progress_timestamp_seconds 1796029200
# gateway_backfill_initial_timestamp_seconds 1796022000
# gateway_backfill_resets_total 3
# gateway_backfill_last_success_timestamp_seconds 1796079...
# gateway_backfill_in_progress 0

# 6) 取数期间修订切换时刻 -> 本次补算退回，已确认结果保留
curl -s -X POST $API/backfill -H 'Content-Type: application/json' \
  -d "{\"target\": $((T+5400))}" &
curl -s -X PUT $API/config/switchover -H 'Content-Type: application/json' \
  -d "{\"switchover\": $((T+1800))}"
# wait -> {"status":"error","error":"switchover_changed",
#          "detail":"... was rolled back, confirmed result kept"}
# 改回原切换时刻再重试即可（改过即退回，即使改回原值也一样）。
```

错误返回（均带原因，`status=error`）：

| `error` | HTTP | 触发条件 |
|---|---|---|
| `shard_unavailable` | 502 | 所需分片读取失败（连接/超时/Prometheus 报错） |
| `missing_baseline` | 422 | `[start-300s, start]` 内无样本可作基准 |
| `no_samples_in_window` | 422 | `(start, end]` 内无样本 |
| `ambiguous_series` | 422 | 选择器在某分片匹配到多条序列，需用 `labels` 收窄 |
| `invalid_request` | 400 | 时间无法解析、`end<=start`、指标名/标签非法、补算目标早于初始时刻 |
| `switchover_changed` | 409 | 补算取数期间切换时刻被修订，本次补算已退回，已确认结果保留 |
| `state_persist_failed` | 500 | 已确认状态无法写入 `STATE_FILE`，本次补算未生效 |

## 测试

```bash
python3 tests/test_core.py                 # 单元测试（无需网络/服务）
python3 tests/test_backfill.py             # 补算状态/协调器单元测试
docker compose up --build -d               # 或按上文本地直跑
bash scripts/demo.sh                       # 端到端 24 项断言（compose 时 API 在 8080）
```

## 实测结果（2026-11-30，本机 Python 3.11 直跑，链路 = 2 个数据源 + API）

- 单元测试 `test_core` 18/18、`test_backfill` 19/19 通过；`scripts/demo.sh`
  24/24 通过。
- 跨分片 `T-600..T+600`：`total=470`，基准取自旧分片 `(T-600, 380)`，两侧样本按
  切换时刻正确归属，2 次读数下降（换分片 640→3、新分片内重置 200→10）均按
  “计入后一个读数”处理。
- 单侧区间：旧侧 `T-1800..T-60` → `560`，`shards_queried=["old"]`；新侧
  `T+60..T+3600` → `1060`，`shards_queried=["new"]`（基准窗虽跨切换点，但最新
  基准样本在新侧，旧分片未被访问）。
- 单侧离线：kill 旧分片后新侧查询仍出 `1060`；kill 新分片后旧侧查询仍出 `560`；
  两种情况下跨分片查询都返回 `502 shard_unavailable` 并注明是哪一侧。
- 错误路径：缺基准、窗内无样本、非法时间、`end<=start`、多序列匹配均返回对应
  错误码与原因。
- 切换时刻热更新：改为 `T+1800` 后同一查询变为旧侧单分片 `total=260`；
  给新分片数据源注入 2s 延迟后，先发查询再在途中改切换时刻——在途查询仍按受理
  时的 `T` 返回 `470`，之后的新查询用新值返回 `260`。
- 补算：`INITIAL..T+1800` 提交 `+1390`（3 次重置），`T+1800..T+3600` 再提交
  `+500`，累计 `1890`，与 `GET /query?start=INITIAL&end=T+3600` 的 `1890` 完全
  一致；`/metrics` 同步显示 1890 与进度 `T+3600`。
- 并发：3 个同时到达的补算（T+1800、T+1800、T+3600，新分片带 2s 延迟）串行
  提交，重复的 T+1800 返回 `already_covered=true`，增量分别为 1390、0、500，
  累计 1890，无重复计数。
- 切换时刻修订：新分片注入 2s 延迟，补算在途时把切换时刻改为 `T+1800` 再改回
  `T`，本次补算返回 `409 switchover_changed` 且累计/进度不变；重试后成功提交。
- 分片失败：kill 新分片后补算返回 `502 shard_unavailable`，`/backfill` 与
  `/metrics` 仍显示上一次已确认的 1390 / 进度 `T+1800`。
- 抓取可用性：补算在途（2s 延迟）时 `GET /metrics` 立即返回，已确认值不变、
  `gateway_backfill_in_progress 1`。
- 重启续补：状态文件写入后重启 API，`GET /backfill` 显示
  `loaded_from_disk=true`、`total=1890`、进度 `T+3600`；后续补算从该进度继续。

## 未完成项 / 限制

- 本开发环境没有 docker，`docker compose up` 未实际执行；已用等效的本地进程
  组合（2 个数据源 + 单实例 API）验证同一链路，compose 文件按标准配置编写，
  建议在有 docker 的环境跑一次 `docker compose up --build && bash scripts/demo.sh`
  复核。compose 的 state 卷会让 demo 的“从零开始”断言在二次运行时失败，重跑前
  用 `docker compose down -v`。
- 本地数据源是 Prometheus HTTP API 兼容的 stub（fixtures 静态样本），并非真实
  Prometheus；线格式一致，接真 Prometheus 只需改环境变量，但未经真实
  Prometheus 回归（后续可用 `promtool tsdb create-blocks-from` 回填样本做 e2e）。
- 选择器匹配到多条序列时报错而非求和（口径上“同一条序列”）；如需多序列聚合
  要另行定义。
- 切换时刻只保存在内存，重启后回退到 `SWITCHOVER` 环境变量值；未做持久化
  （补算的累计值/进度已持久化）。
- 补算状态按“单实例、单进程”设计：串行锁与状态都在进程内，`STATE_FILE` 也
  没有跨进程加锁。不要对 API 做多副本/多 worker 水平扩展，否则同一段增量可能
  被两个进程各计一次。
- 补算只允许把进度向前推进；`target` 早于当前进度时直接返回已确认结果，不能
  回退重算（修正历史数据需要清空 `STATE_FILE` 后重补）。
- 补算语义按“只计一次”实现：增量提交后，若 Prometheus 之后补齐了更早时间戳
  的迟到样本，已经越过的区间不会被重新计算。
- 状态文件损坏或与当前初始时刻/选择器不匹配时从零开始，只打日志警告，不会
  自动备份旧文件。
- 计数按 float64 累加，未处理 Prometheus staleness 标记与 native histogram。
- 服务无鉴权/限流，仅限内网值班使用。
