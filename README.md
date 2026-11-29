# 分布式任务调度平台 / Agent Runtime

基于 gRPC 双向流的分布式定时任务调度系统，并在其上构建了**聚焦可靠性工程的 Agent Runtime**（研究崩溃恢复与状态一致性，非生产就绪 demo）：基于 OpenAI 兼容协议实现 Agent Loop、Function Calling、决策落库与断点续跑。调度中心（Scheduler）与执行器（Worker）之间通过长连接通信，支持任务下发、结果上报、心跳保活、超时终止与失败重试。

> **本文档只描述已实现并经过验证的行为。** 未实现的能力统一列在「已知限制」与「后续计划」中，
> 不做超出实现的宣称。测试与压测数据均附有复现命令，详见 [`docs/BENCHMARK.md`](docs/BENCHMARK.md)。

## 目录

- [这个项目解决过什么问题](#这个项目解决过什么问题)
- [技术栈](#技术栈)
- [架构](#架构)
- [快速开始](#快速开始)
- [HTTP API](#http-api)
- [监控与运维](#监控与运维)
- [测试](#测试)
- [关键设计决策](#关键设计决策)
- [已知限制](#已知限制)
- [后续计划](#后续计划)

## 这个项目解决过什么问题

调度系统最容易出错的地方不是"能不能跑起来"，而是**并发、故障与状态一致性**。
以下是本项目在真实运行中定位并修复的问题，每一条都有对应的提交记录与验证方式。

### 1. 通过 API 创建的任务永远不会被调度

任务只在启动时从数据库加载一次。之后 API 创建的任务虽然写入数据库，却不会进入 cron 引擎；
唯一能注册任务的入口是包内私有方法，HTTP 层完全没有途径调用。

**修复**：抽出 `JobScheduler` 并注入 service 层，由 service 在增删改与启停时同步维护 cron entry；
cron 回调只捕获 jobID，每次触发时重新读取数据库，使修改立即生效。

### 2. 分布式锁的持锁区间只有几毫秒

锁在"任务下发完成"时就被 `defer` 释放，而任务实际执行可能持续数十秒。
结果是同一任务的多个实例可以并发执行——**"防止重复调度"的保证实际上是失效的**。

**修复**：持锁区间改为覆盖「下发 → 终态落库」的完整过程，并引入看门狗按 3 秒周期续期。

具体实现是**双保险**：

1. `executeJob` 拿到锁并创建实例后，不再 `defer` 释放，而是把释放函数按
   `instanceID` 登记到 `instanceLocks` 注册表；`finishInstance` 在 CAS 成功后
   取出并调用释放函数（快速路径，无需等下一轮看门狗）；
2. **看门狗每轮续期前自查实例状态**，发现已终结就自我释放——这是防泄漏的最后防线。
   因为终态写入有多条路径（结果上报、超时、取消、Worker 掉线批量清理、孤儿收敛、
   重试失败），要求每条都记得调释放太脆弱（实际就漏过掉线路径）。把释放责任
   收敛到看门狗，新增终态路径也不会漏。查询 DB 出错时保守继续续期，宁可多锁不误放。

未走到实例创建的早退路径由 `defer` 兜底释放。`TestInstanceLocks_*` 与 `TestIsTerminal`
验证登记/释放契约与终态判定覆盖。

`SETNX` 的过期时间只能设置一次，持锁超过 TTL 后锁会被 Redis 自动删除而持锁方并不知情，
必须靠续期维持互斥；续期发现锁已被他人持有时显式告警。

锁的 TTL 设为固定 10 秒而非任务超时时间：若按超时时间设置，调度中心崩溃后锁会滞留数十秒，
期间该任务完全不被调度。进程重启时内存注册表丢失，由 TTL 过期兜底。

### 3. 结果上报与状态更新竞争，导致结果被丢弃

原实现在 `SendCh <- taskMsg` **之后**才把实例置为 `running`。Worker 执行 `echo` 这类瞬时命令
只要约 1 毫秒，结果上报会先于状态更新到达，状态校验匹配不到记录，
**结果被静默丢弃，实例永久停留在 running**。

**修复**：状态流转提前到下发之前（下发前 Worker 未收到消息，不可能产生上报）；
主终态流转收敛到 `finishInstance`，用 CAS（仅当仍处于未终结态时方可写入）
保证结果上报、超时巡检、用户取消三条路径互斥；Worker 掉线批量清理等路径显式补记指标。

### 4. 超时监控只改数据库，进程继续运行

超时判定后仅把实例标记为失败，Worker 上的进程会继续跑到结束，既占用资源又可能产生副作用，
并与后续重试形成重复执行。

**修复**：双保险。主路径是 Worker 本地 `exec.CommandContext` +
`context.WithTimeout(Task.timeout)` 计时，到点由 `cmd.Cancel` 直接
`syscall.Kill(-pid, SIGKILL)` 终止整个进程组（Setpgid 建独立进程组）；
调度侧的超时巡检加 8 秒宽限期（`timeoutGrace`，避免与 Worker 本地超时同时判定），
若宽限期后仍未收到结果，则 CAS 置失败并通过 `cancelOnWorker()` **补发 TaskCancel**
作为兜底——应对 Worker 本地计时失效（如进程卡死）的场景。
所以超时路径**也会**下发 TaskCancel，只是它发生在本地超时之后的兜底时机。

### 5. 重启后在飞任务的超时监控全部丢失

超时表是进程内 map，重启后清空，重启前下发的任务永久失去超时兜底。

**修复**：启动时从数据库重建超时监控。
其中**任务定义已被删除的实例单独收敛为失败**——它们既无法推算截止时间，
也不可能被重试（重试需要任务命令）。原实现对这类实例只是跳过，
导致它们永久停留在 `running`（实测数据库中积压了 3 条此类记录）。

### 6. 指标口径不对称，长期对不上账

下发次数记在下发时、成功/失败记在结果上报时。下发了却没有任何终态的实例
（通道满、超时判定、Worker 掉线清理）让 `total` 与 `success + failed` 持续偏离。

**修复**：新增 `scheduler_job_finished_total`，主终态路径在 `finishInstance` 中统一结算（Worker 掉线批量清理等路径显式补记），
满足不变式 `success + failed + canceled == finished_total`。

### 7. Worker 掉线后不再恢复

Worker 只尝试连接一次，连不上或中途断开即退出进程。调度中心重启、网络抖动、容器漂移
都会导致 Worker 永久离线，必须人工介入。

**修复**：按指数退避自动重连（1s 起、上限 30s）。

### 8. Worker 掉线时残留任务被标记失败却从不重试

清理逻辑只把残留任务置为 `failed`，不触发重试，使"失败自动重试"这条链路在掉线路径上整条失效。

**修复**：清理时返回受影响的实例 ID 并逐个登记重试。

### 9. 命令执行方式不可移植

原先固定使用 `sh -c`，在 Windows 上 `sh` 不存在，任务 100% 失败。

**修复**：按平台选择执行器（Unix 用 `sh`，Windows 用 `cmd`）。
Unix 侧把子进程放入独立进程组，超时时由 `cmd.Cancel` 终止整个进程组，
避免命令派生的后代进程残留为孤儿。

### 10. 调度端与执行端的配置全部硬编码

数据库凭据、Redis 地址、监听端口、Worker 连接地址均写死在代码中，`configs/` 目录为空。

**修复**：独立的 `internal/config` 包，支持配置文件、`DTS_*` 环境变量覆盖与启动期校验；
依赖探测前置，配置错误在启动阶段即失败而不是带病运行。

## 技术栈

| 组件 | 技术 |
|------|------|
| 语言 | Go 1.25 |
| 通信 | gRPC + Protobuf（双向流） |
| Web | Gin |
| ORM | GORM |
| 数据库 | MySQL 8.0 |
| 缓存 / 分布式锁 | Redis 7 |
| 日志 | Zap（结构化） |
| 监控 | Prometheus |
| 定时 | robfig/cron |
| Agent Runtime | Agent Loop / Function Calling / Provider 抽象（mock / Ollama / OpenAI 兼容） |

## 架构

```
                    ┌──────────────────────────────────────────┐
                    │              Scheduler                   │
   HTTP API ───────▶│  ┌────────┐ ┌────────┐ ┌──────────────┐  │
   /metrics         │  │  Gin   │ │  gRPC  │ │ JobScheduler │  │
   /readyz          │  │  :8080 │ │ :50051 │ │  (cron)      │  │
                    │  └────────┘ └────────┘ └──────────────┘  │
                    │       │          │             │         │
                    │  ┌────▼──────────▼─────────────▼──────┐  │
                    │  │  Service → Repository              │  │
                    │  └────┬───────────────────────┬───────┘  │
                    └───────┼───────────────────────┼──────────┘
                            │                       │
                    ┌───────▼───────┐       ┌───────▼────────┐
                    │  MySQL 8.0    │       │   Redis 7      │
                    │  任务与实例    │       │ 分布式锁 + 续期 │
                    └───────────────┘       └────────────────┘
                            ▲
                            │ gRPC 双向流（任务下发 / 结果上报 / 心跳 / 取消）
              ┌─────────────┼─────────────┐
        ┌─────▼─────┐ ┌─────▼─────┐ ┌─────▼─────┐
        │ Worker 1  │ │ Worker 2  │ │ Worker N  │
        │ 进程组执行 │ │           │ │           │
        └───────────┘ └───────────┘ └───────────┘
```

> **Agent Runtime 的位置**：它运行在 Scheduler 进程内的 goroutine 中，
> **不经过 gRPC、不下放到 Worker**。它调用工具时直接访问 MySQL（诊断数据）
> 和内存向量索引（RAG），与 Worker 的 gRPC 通道无关。上图展示的是调度链路，
> Agent 是叠加在 Scheduler 之上的一层，二者共用同一个 Service/Repository 层。

### 目录结构

```
.
├── cmd/
│   ├── scheduler/          # 调度中心入口
│   └── worker/             # 执行器入口
├── internal/
│   ├── api/                # Protobuf 生成代码
│   ├── config/             # 配置加载、校验、环境变量覆盖
│   ├── database/           # MySQL / Redis 初始化与连通性探测
│   ├── handler/            # HTTP 接口层
│   ├── health/             # 就绪探针
│   ├── lock/               # 分布式锁（加锁 / 原子释放 / 续期）
│   ├── metrics/            # Prometheus 指标
│   ├── model/              # 数据模型
│   ├── repository/         # 数据访问层
│   ├── router/             # 路由注册
│   ├── scheduler/          # 调度核心：cron、连接注册表、gRPC 服务、路由策略
│   ├── service/            # 业务逻辑层
│   └── worker/             # 执行器：连接管理、重连、跨平台进程执行
├── bench/                  # 压测与竞态验证脚本
├── configs/                # 配置文件
├── docs/BENCHMARK.md       # 基准测试记录
├── proto/schedule.proto    # 协议定义
├── Dockerfile
├── docker-compose.yml
└── Makefile
```

分层为 `Handler → Service → Repository`，依赖通过构造函数注入；
`service` 侧定义 `JobScheduler` 接口而非直接依赖调度实现，便于替换与测试。

## 快速开始

### 方式一：Docker Compose（推荐）

一键启动 MySQL + Redis + Scheduler + 2 个 Worker：

```bash
make docker-up          # 或 docker compose up -d --build

curl -s http://localhost:8080/readyz
# {"status":"ready","components":{"mysql":{"ok":true,...},"redis":{"ok":true,...}},"workers_online":2}

curl -X POST http://localhost:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{"name":"演示任务","command":"echo hello","cron":"* * * * *","timeout":30,"max_retry":2}'

# 观察 Worker 掉线重连：停掉一个 Worker，稍后恢复
docker compose stop worker-1 && sleep 15 && docker compose start worker-1
```

容器内地址通过 `DTS_*` 环境变量注入，无需为容器单独维护配置文件。

### 方式二：本地运行

前置条件：Go 1.25+、MySQL 8.0、Redis 7。

```bash
make build                     # 编译到 bin/

# 初始化数据库
mysql -uroot -p -e "CREATE DATABASE distributed_task_scheduler \
  CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;"

# 配置文件里不落明文密码：本地直连时用环境变量注入
export DTS_MYSQL_PASSWORD='你的MySQL密码'

make run-scheduler                    # 调度中心（表结构自动迁移）
make run-worker ID=worker-1           # 另开终端启动执行器
```

**安全约定**：`configs/config.json` 中 `mysql.password` 为空串是刻意的——避免把开发凭据提交进仓库。
本机直连用 `DTS_MYSQL_PASSWORD` 注入；Docker Compose 路径本身已用环境变量覆盖（见 `docker-compose.yml`）。

所有配置项均可用环境变量覆盖，适合容器与 CI：

```bash
DTS_MYSQL_HOST=db.internal DTS_REDIS_ADDR=redis:6379 go run ./cmd/scheduler
```

`make help` 可列出全部可用目标。

## HTTP API

统一响应格式：`{"code":0,"msg":"操作成功","data":{...}}`，`code` 非 0 表示失败且 `msg` 携带具体原因。

### 任务管理

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/api/v1/jobs` | 创建任务（立即注册到调度器） |
| GET | `/api/v1/jobs?page=1&page_size=10` | 任务列表（分页） |
| GET | `/api/v1/jobs/:id` | 任务详情 |
| PUT | `/api/v1/jobs/:id` | 更新任务 |
| DELETE | `/api/v1/jobs/:id` | 删除任务（同时摘除调度） |
| PUT | `/api/v1/jobs/:id/enabled` | 启用 / 禁用任务 |
| GET | `/api/v1/jobs/:id/instances` | 某任务的执行历史 |

创建任务请求体：

```json
{
  "name": "数据同步",
  "command": "echo sync",
  "cron": "*/5 * * * *",
  "timeout": 60,
  "max_retry": 3
}
```

- `cron` 仅接受标准 5 段式表达式（分 时 日 月 周），非法表达式会被拒绝并返回原因。
- `timeout` 单位为秒，缺省 60。
- `max_retry` 为最大重试次数，缺省 0。

启用 / 禁用：

```bash
curl -X PUT http://localhost:8080/api/v1/jobs/1/enabled \
  -H 'Content-Type: application/json' -d '{"enabled":false}'
```

### 任务实例

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/api/v1/job-instances/:id/cancel` | 取消运行中的实例：DB 置终态 `canceled`（拒收后续结果上报），Worker 收到 TaskCancel 后终止对应进程组 |

状态机：

```
pending ──▶ running ──┬──▶ success
   │                  ├──▶ failed      (执行失败 / 超时 / Worker 掉线)
   │                  └──▶ canceled    (用户取消)
   └──────────────────────▶ failed      (无可用 Worker / 通道已满)
```

## 监控与运维

| 端点 | 用途 |
|------|------|
| `GET /metrics` | Prometheus 指标 |
| `GET /readyz` | 就绪探针（真实检查 MySQL 与 Redis，任一不可用返回 503） |
| `GET /readyz`（Worker，默认 `:8081`） | 执行器就绪探针（上报与调度中心的连接状态） |

就绪探针区分"进程存活"与"依赖可用"，并返回各依赖的探测耗时：

```json
{
  "status": "ready",
  "components": {
    "mysql": {"ok": true, "latency": "185.107µs"},
    "redis": {"ok": true, "latency": "127.472µs"}
  },
  "workers_online": 2
}
```

### 指标

| 指标 | 类型 | 含义 |
|------|------|------|
| `scheduler_job_total` | Counter | 已下发的任务实例总数 |
| `scheduler_job_finished_total` | Counter | 已写入终态的实例总数 |
| `scheduler_job_success_total` | Counter | 成功完成的任务数 |
| `scheduler_job_failed_total` | Counter | 判定失败的任务数 |
| `scheduler_job_canceled_total` | Counter | 被用户取消的任务数 |
| `scheduler_worker_online_count` | Gauge | 当前在线 Worker 数 |
| `scheduler_job_duration_seconds` | Histogram | 任务从实例创建到落终态的耗时分布 |

指标口径满足以下不变式：

```
success + failed + canceled == finished_total <= job_total
```

主终态路径在 `finishInstance` 统一结算。Worker 掉线批量清理走批量更新，
显式补记 `finished_total` 与 `failed_total` 以保持口径一致。

### Agent Runtime 指标

| 指标 | 类型 | 含义 |
|------|------|------|
| `agent_run_total{status}` | Counter | Agent run 按终态计数，任务成功率 SLI 的分子分母 |
| `agent_resume_total` | Counter | 断点续跑触发次数，反映运行时稳定性 |
| `agent_tokens_total{type}` | Counter | prompt / completion token 消耗，成本治理核心 |
| `agent_tokens_per_run` | Histogram | 单 run token 分布，用于成本闸门与异常检测 |
| `agent_tool_total{tool,status}` | Counter | 工具调用成功/失败，工具失败率 SLI |
| `agent_tool_retry_total{tool}` | Counter | 参数/格式错误回灌次数，>2 次触发告警 |
| `agent_phase_duration_seconds{phase}` | Histogram | llm / tool / persist 分阶段耗时，定位 P99 长尾 |
| `agent_decision_lost_total` | Counter | 决策落库失败、拒绝执行工具的次数 |

所有指标都在真实代码路径埋点，且 `agent_run_total` 只在 CAS 终态写入成功时计数，避免并发重复结算。

### SLO 与错误预算

按 Google SRE 实践定义三个核心 SLI/SLO（30 天滚动窗口，内部目标比对外更严格）：

| SLI | 定义（PromQL） | SLO | 错误预算 |
|---|---|---|---|
| Agent 任务成功率 | `sum(rate(agent_run_total{status="success"}[30d])) / sum(rate(agent_run_total[30d]))` | ≥ 99% | 30 天内允许 1% 的 run 失败 |
| 调度延迟 | `histogram_quantile(0.99, sum(rate(scheduler_job_duration_seconds_bucket[30d])) by (le))` | < 200ms | P99 超过 200ms 即消耗预算 |
| 服务可用性 | `sum(rate(http_requests_total{status!~"5.."}[30d])) / sum(rate(http_requests_total[30d]))` | ≥ 99.9% | 30 天约 43 分钟不可用 |

如 SLO 被突破，优先排查指标异常而不是继续加功能；阈值按个人项目实际能力设定，非对外承诺（SLA）。


## 测试

```bash
make test          # 单元测试
make test-race     # 竞态检测（需 CGO 与 C 编译器）
make check         # 提交前完整检查：格式 + vet + 竞态测试
```

| 包 | 覆盖内容 |
|----|----------|
| `internal/lock` | 互斥性、冒充者不能释放他人锁、TTL 过期后可抢占、续期与锁丢失检测、50 并发抢锁恰好一个赢家 |
| `internal/scheduler` | 重复注册只计一次在线数、旧连接退出不误删新连接、注销幂等、心跳巡检摘除超时连接 |
| `internal/worker` | 重连指数退避曲线与上限、默认值填充 |
| `internal/config` | 默认值、非法配置拒绝、文件加载、环境变量覆盖、非法值不破坏原配置 |

需要 Redis 的用例在 Redis 不可用时自动跳过，保证 CI 环境可执行；
可用 `DTS_TEST_REDIS_ADDR` 指定测试用的 Redis 地址。

### 并发正确性

竞态检测器通过全部用例，并用 `-race` 构建的真实二进制做了端到端验证
（调度中心 + 3 个 Worker、同刻触发 6 个任务、运行 3 个调度周期）：
**18 个实例全部成功，无任何数据竞争告警**，结果上报丢弃 0、心跳误判 0、锁丢失 0。

```bash
make build-race && bash bench/race_e2e.sh
```

### 调度延迟

40 个任务并发调度（3 个 Worker）实测：

| 指标 | 数值 |
|------|------|
| p50 | 70.83 ms |
| p90 | 122.17 ms |
| p99 | 151.29 ms |
| min / max | 24.07 / 159.14 ms |

延迟口径为「建立实例 → 选取 Worker → gRPC 下发 → Worker 开始执行」。
完整数据与复现方式见 [`docs/BENCHMARK.md`](docs/BENCHMARK.md)。

## 关键设计决策

### 为什么用 gRPC 双向流而不是 HTTP 轮询

任务下发、结果上报、心跳、取消四类消息共用一条长连接，避免为每类交互单独设计接口与轮询周期。
心跳让调度中心能在秒级感知 Worker 状态，而轮询方案的感知延迟受轮询周期限制。

### 为什么持锁区间要覆盖到终态落库

调度的互斥目标不是"防止同时下发"，而是**防止同一任务的两个实例同时处于运行中**。
因此锁的生命周期必须覆盖任务的实际执行，而不只是下发动作。
由于任务时长不可预知（命令可以是任意脚本），必须用看门狗续期，
而不是一次性设置一个足够大的 TTL。

### 为什么终态流转要用 CAS

结果上报、超时巡检、用户取消是三条独立的并发路径，可能同时作用于同一实例。
用条件更新（仅当状态仍为未终结态时方可写入）保证只有一个成功，
避免"已完成的任务被超时巡检改写成失败"以及指标重复计数。

### 为什么状态流转要早于任务下发

Worker 可能在收到任务后数毫秒内完成并上报（例如 `echo`）。
若先下发再置状态，上报会与状态更新竞争并导致结果被丢弃。
置为 `running` 之后再下发，Worker 在收到消息前不可能产生上报，时序上天然安全。

### 为什么超时判定要加宽限期

Worker 端已用 `context.WithTimeout` 实现了进程级超时，正常情况下失败上报会先到达。
调度中心侧的超时判定只是兜底（Worker 进程假死时收不到上报），
加宽限期可避免同一任务被两侧同时判定为失败。

## Agent Runtime（新增）

调度器之上新增了一层 Agent Runtime。它不是一个 LangChain demo，而是用真实 LLM 调用压测调度系统的可靠性机制：断点续跑、决策落库、乱序上报恢复与工具幂等。

### 设计定位

- **主体是 Runtime**：解决 Agent 在生产环境的可靠性问题；
- **验证场景是"任务失败诊断"**：用户用自然语言问"过去一小时哪些任务失败了、为什么"，Agent 自主调用带业务语义的工具查询调度数据。这个场景本身一个 SQL 也能查，用 Agent 是为了验证运行时，不是为了更准。

### 关键设计

1. **Provider 抽象**：只依赖 OpenAI 兼容协议。`mock`（默认，内置完整诊断脚本：多工具调用 → 决策落库 → step 落库 → token 统计 → 副作用工具，断网也能演示全链路）/ `ollama`（可选增强，需本机装 qwen2.5:7b + bge-m3）/ `openai_compatible`（外部服务）三种实现。429/5xx 指数退避重试 3 次。

   > 默认走 `mock`，断网可完整演示；`ollama` 与 `openai_compatible` 需自备模型服务。
   > Provider 集成测试覆盖真实 OpenAI 兼容端点：
   >
   > ```bash
   > DTS_LLM_BASE_URL=https://xxx/v1 DTS_LLM_API_KEY=sk-xxx DTS_LLM_MODEL=模型名 \
   >   go test ./internal/agent/ -run TestRealLLMProvider -v
   > ```
   >
   > 曾用千问平台 qwen3.8-max-0902 跑过一次完整诊断链路（45s、4 个 step、token 6601/1592），
   > 工具返回 20 条失败实例，LLM 正确判定根因是"无可用 Worker"。凭据只走环境变量，不入库。
2. **Agent Loop**：`messages → Chat → tool_calls → 执行 → observation 回灌`。终止条件：max_steps=20 + token 预算 + tool+args 去重（防死循环）+ 错误回灌上限。
3. **工具带业务语义**：`query_failed_instances` / `query_worker_health` / `query_instance_detail` / `generate_diagnosis_report` / `search_solutions`。参数用 JSON Schema 校验，错误精确回灌字段名（如"hours 必须是正整数"）。
4. **RAG 与诊断链条挂钩**：把 22 个真实 bug + 12 条文档约束（共 34 条，每条带 source 溯源）做成故障案例库，用 `Provider.Embed()` 构建内存向量索引，`search_solutions` 工具按故障现象做余弦相似度检索。诊断流程是"查失败实例 → 检索历史修复经验 → 落诊断报告"，RAG 不是装饰。**索引与查询用同一个 Provider**（同模型），并有维度守卫——同维度不同模型语义空间不同，维度校验通过也会检索失效。检索有 0.35 相似度阈值与"无匹配案例"保护，避免把无关案例喂给 LLM 误导诊断。

   **为什么不用向量库——5000×1024 实测**（`go test -bench`，CPU i9-12900H）：

   | 指标 | 数值 |
   |---|---|
   | 全量余弦扫描 ns/op | **6,036,304 ns**（约 6.04 ms） |
   | P50 | **6.018 ms** |
   | P99 | **8.097 ms** |
   | 内存 | 82,056 B/op，5 allocs/op |

   5000 条 1024 维向量全量扫描 P99 仅 8ms，而 Milvus/HNSW 单次 gRPC 往返通常 2~5ms，加上序列化、网络与运维成本后没有量级优势——**这个规模下暴力扫描是正确选择**。语料涨到十万级再换向量库。

   ```bash
   go test ./internal/agent/ -run '^$' -bench BenchmarkVectorScan5000x1024 -benchtime=3s -benchmem
   go test ./internal/agent/ -run TestVectorScanLatencyPercentiles -v
   ```
5. **MCP 兼容层**：`POST /mcp` 暴露 JSON-RPC 2.0 的 `initialize` / `tools/list` / `tools/call`，工具 schema 直接复用 ToolRegistry，不另起一套定义避免漂移。实现的是 MCP 的 Tools capability（能力发现 + 调用），不含 resources / prompts / stdio 传输。
6. **决策两阶段落库**：LLM 响应先落 `agent_steps`（等确认），**收到确认前绝不执行工具**——堵住"工具执行了但决策没落库"的崩溃窗口。
7. **连续前缀恢复**：唯一键用 `(run_id, call_id)`（LLM 一次响应可返回多个 tool_call）；恢复起点按 `step_index` **分组**判断整组是否全部成功，不是按行遍历、也不是 `max(step_index)`。
8. **工具层幂等**：带副作用的工具用 `args_hash` 查 `tool_result_cache`，命中直接返回，不重复产生外部调用。`generate_diagnosis_report` 真正把报告 `INSERT` 进 `agent_reports`（带 `run_id`），所以同 summary 重复调用不重复建报告是可验证的——`TestDiagnosisReportIdempotency` 用真实 MySQL 断言两次调用后表里只有一行。MCP 无状态调用用保留 runID=0 做幂等命名空间。

### HTTP API

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/api/v1/runs` | 提交诊断目标 `{"goal":"..."}`，异步执行 |
| GET | `/api/v1/runs/:id` | 查询 run 状态与 step 明细 |
| GET | `/api/v1/runs/:id/report` | 查询该 run 落库的诊断报告（`agent_reports`） |
| POST | `/api/v1/runs/:id/resume` | 手动触发断点续跑 |
| POST | `/mcp` | MCP 兼容端点（JSON-RPC 2.0：`initialize` / `tools/list` / `tools/call`） |

MCP 调用示例：

```bash
curl -s localhost:8080/mcp -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
```

配置：`configs/config.json` 的 `agent.provider` 可切 `mock` / `ollama` / `openai_compatible`，也可用 `DTS_AGENT_*` 环境变量覆盖。Scheduler 启动时自动扫描未终结的 run 并续跑。

### 演示断点续跑

```bash
curl -X POST localhost:8080/api/v1/runs \
  -H 'Content-Type: application/json' \
  -d '{"goal":"过去一小时哪些任务失败了？"}'
# 记录返回的 run id， kill -9 scheduler 进程后重启，或：
curl -X POST localhost:8080/api/v1/runs/1/resume
curl localhost:8080/api/v1/runs/1   # 观察 status 与 steps
```

### 评测集与回归测试

`internal/agent/eval_test.go` 包含 40 条手工标注的评测样本（`TestEvaluationSuite`），覆盖：单次/多工具调用、三轮/四轮/五轮工具链、参数类型错误（数字/null/布尔/数组/超长）回灌、缺必填字段、非法 JSON、不存在的工具、死循环去重、直接回答、副作用幂等与跨轮重复、混合成功失败、同工具并行不撞键、长中文/Unicode/Markdown 答案、RAG 检索参与诊断链、连续错误达到上限。

实测结果：**40/40 用例通过**。这是**回归测试**（验证关键分支不被改坏），不是模型能力评测——用例用 mock LLM 脚本驱动，准确率指标在这里没有统计意义，故不再宣称"准确率 100%"。

```bash
go test ./internal/agent/... -run TestEvaluationSuite -v
```

**RAG 检索质量评测**（`knowledge/rag_eval.jsonl`：68 域内 + 30 域外，固定 train/dev/test 划分）：

评测脚本 `internal/agent/rag_benchmark_test.go` 已入库，设好 `DTS_LLM_*` 环境变量即可复现。

按 split 分别报告（test 为真正 held-out，不参与 query 构造）：

| split | n | Recall@5 [95% CI] | MRR@10 | nDCG@5 |
|---|---|---|---|---|
| train | 34 | 100% [89.8-100] | 0.9338 | 0.3224 |
| dev | 14 | 100% [78.5-100] | 1.0000 | 0.3392 |
| **test** | **20** | **100% [83.9-100]** | **0.9500** | **0.3266** |
| 域外 | 30 | 拒绝率 36.7% [21.9-54.5] | — | — |

nDCG 单 gold 理论上限为 0.3392，test 的 0.3266 已达 96%——排序质量好，但样本小、CI 宽。

**刻意不粉饰的短板**：

- Recall 100% 不等于检索完美——query 由知识条目派生（自生成），test 仅 20 条，CI 下界 83.9；
- 域外拒绝率仅 36.7%，19/30 条无关查询被强行匹配；0.35 阈值未标定；
- 知识库 34 条 = 20 个真实 bug + 2 个流程问题（文档/注释漂移）+ 12 条文档约束，曾尝试拆四视角到 100 条，但内容重复度过高（Jaccard 0.93）属注水，已回退；
- 评测集 98 条（68 域内 + 30 域外），规模远小于 RAGBench（十万级）/ BEIR（单集数百至上万），作为工程回归基线而非学术 benchmark。

**真实 MySQL 集成测试**（验证终态写入链路的列名与 CAS）：

```bash
go test ./internal/agent/ -run TestFinishRunAgainstMySQL -v
# 默认连本机 MySQL；可用 DTS_TEST_MYSQL_DSN 覆盖连接串
```

测试会默认连接本机 MySQL 并真的执行 SQL（连不上才 skip），所以 `go test ./...` 本身就会覆盖 SQL 路径，
不会出现"单元测试全绿但真实 SQL 挂掉"的假象。它还用 information_schema 断言 `tokens_comp` 列存在。

这个集成测试的来源是一次真实 bug：`FinishRun` 手写 map 用了 `tokens_completion`，
而 GORM 按字段名生成的实际列是 `tokens_comp`，导致终态 100% 写入失败、run 永远停在 pending。
fakeStore 的单元测试覆盖不到 SQL 列名错误，所以补了真实数据库集成测试兜底。

**四个"测试全绿但真实跑挂"的教训**（都是端到端实测抓出来的）：

1. **SQL 列名错误**：fakeStore 不执行 SQL → 补真实 MySQL 集成测试；
2. **异步任务误用 request context**：HTTP 响应返回后 Gin 取消 context，Agent 执行到一半收到 `context canceled` → 异步 goroutine 必须用 `context.Background()`；
3. **mock 默认无 tool_calls**：Agent 一步就"成功"收尾，steps 与 token 全为 0，单测却全绿 → 默认 mock 内置完整诊断脚本（`TestDemoProviderFullChain` 回归断言 steps ≥ 3）；
4. **UTF-8 字节截断**：`oneLine` 用 `s[:200]` 按字节切中文，从汉字中间切断产生非法 UTF-8，MySQL 报 Error 1366——mock 返回 ASCII 不触发，真实 LLM/RAG 返回中文必现 → 改为按 rune 截断（`TestOneLineUTF8Safe` 回归）。

这套评测在开发中真实抓出两个 bug 并已修复：
1. 死循环去重把"参数错误的重试"（args 相同）误判为重复调用，导致错误无法自我修正——改为只对成功执行的调用去重；
2. 终态落库后 `finish()` 返回 nil，调用方误以为"继续下一步"，导致 run 已被判定失败却继续调 LLM 覆盖终态——改用 `ErrRunFinished` 哨兵立即终止循环。

恢复不变量另有专门回归：一次响应返回 2+ tool_call 不撞唯一键、决策落库失败绝不执行工具、乱序上报时连续前缀正确、恢复时重放已落库决策不重调 LLM。

## 已知限制

这些是当前实现的真实约束：

1. **超时终止与取消指令的触发源不同，但最终汇聚到同一条 kill 路径**：

   - **超时终止（主）**：Worker 本地 `internal/worker/executor_unix.go` 的
     `context.WithTimeout(Task.timeout)` 计时，到点由 `exec.CommandContext` 的
     `cmd.Cancel` 直接 `syscall.Kill(-pid, SIGKILL)` 杀整个进程组（Setpgid 建独立进程组）。
   - **超时兜底**：Scheduler 的 `checkTimeouts()` 在 `timeoutGrace` 宽限期后仍未收到结果，
     会 CAS 置失败并**补发 TaskCancel**（`cron.go` 的 `cancelOnWorker()`），
     应对 Worker 本地计时失效的场景。
   - **API 取消**：`POST /job-instances/:id/cancel` → Scheduler 发 `TaskCancel`
     并把 DB 置 `canceled`（终态 CAS 会拒掉后续结果上报）。

   后两者都由 Worker 的 `cancelTask()` 触发该任务 context 取消，
   最终同样走 `CommandContext` 的 `cmd.Cancel` 杀进程组。
   也就是说：早期 Worker 收包循环同步执行、读不到执行中取消指令的限制，
   在改为三段式后已消除——执行中的任务现在能收到取消并被真正终止。
   当前实现里 Worker 采用**接收 / 执行 / 发送三段式**（`internal/worker/client.go`）：
   接收循环只读、`runTask` 在独立 goroutine 执行、所有 `stream.Send` 经 `sendCh`
   由单一 `sendLoop` 串行发出——因此执行中的任务也能及时收到取消指令，
   且避免了 gRPC 同一 stream 跨 goroutine 并发 Send 的帧交错风险。
2. **调度中心是单点**：多实例部署时靠 Redis 锁避免重复调度，但没有选主机制。
3. **路由策略为随机**：未实现一致性哈希或基于负载的加权选择。
4. **cron 精度为分钟级**：仅支持标准 5 段式表达式，不支持秒级触发。
5. **无任务依赖**：不支持 DAG 编排与任务分片。
6. **无认证与限流**：HTTP API 未做鉴权，仅适用于内网或受控环境。
7. **实时日志未实现**：协议中定义了 `LogChunk` 消息，但未实现日志流式回传，
   仅有任务结束后的完整输出。
8. **删除任务不级联清理实例**：实例记录会保留，其状态由启动时的孤儿收敛流程兜底。

### Agent Runtime 的已知限制（有意不做，非遗漏）

这些是评估过规模后主动推迟的能力，均有明确的实现路径：

1. **fencing token 未启用**：当前 epoch 由控制面授予但仅用于观测，未在所有写入路径做 CAS 校验。多 Worker 并发接管同一 run 时需补 fencing：租约带单调递增 epoch，所有 step / 终态写入校验 `epoch == current_epoch`，旧持有者的写入直接拒绝。单机演示下不存在该窗口。
2. **RAG 规模有限**：当前是 34 条故障案例的内存暴力扫描，适合演示规模。生产检索需换向量数据库（如 Milvus）并做召回率评测；换 embedding 模型必须全量重建索引（维度校验通过也不代表语义空间一致）。
3. **外部副作用的 pending 状态机未实现**：工具层用 `args_hash` 缓存保证"成功即幂等"，但外部调用发出后崩溃、结果未落库的窗口无法 100% 覆盖。生产需加 `pending` 占位状态，恢复时按业务选择人工介入或保守重放。
4. **Agent Loop 内联在 scheduler**：Agent 执行未下放到 Worker，单进程互斥防重复，取消 Agent 运行需依赖 run 级控制而非任务级 TaskCancel。Worker 侧的接收 / 执行 / 发送三段式已落地（解决 gRPC 并发 Send 与执行中取消），但 Agent Loop 本身仍是独立执行路径。
5. **评测集规模与指标**：40 条 Agent 回归 + 98 条 RAG 评测（域内 68 / 域外 30）；RAG 多维指标已入库可复现，但查询由知识派生属自生成、域外拒绝率仅 36.7%、阈值未标定，未做 token 成本与大样本标注。

## 后续计划

- [ ] 任务分片：单任务拆分为 N 片并行下发并聚合结果
- [ ] 调度中心选主（etcd / Raft），消除单点
- [x] Worker 执行并发化：三段式（接收/执行/发送分离 + 单一 sendLoop）已落地
- [ ] 路由策略升级：一致性哈希或基于负载的加权选择
- [ ] 任务依赖 DAG 编排
- [ ] 实时日志回传
- [ ] API 认证与限流
- [ ] 删除任务时级联收敛其运行中实例
- [ ] Agent：fencing token 全路径 CAS 校验
- [x] Agent：RAG 检索（已实现，索引与查询同模型）
- [x] Agent：MCP 兼容工具层（已实现 tools/list + tools/call）
- [ ] Agent：外部副作用 pending 状态机
- [x] Agent：三段式 Worker，支持执行中取消（已落地）
- [x] Agent：40 条 badcase 评测集 + RAG 多维指标实测
- [ ] Agent：token 成本量化报告与 recall@5 标注
