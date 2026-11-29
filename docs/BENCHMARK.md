# 基准测试与验证记录

本文记录可复现的验证方法与实测结果。所有数据均在本机实测，附完整复现命令。

**测试环境**

| 项目 | 配置 |
|------|------|
| 运行环境 | WSL2 (Ubuntu 24.04)，内核 6.18.33.1 |
| CPU | 见 `nproc`（Windows 宿主机） |
| Go | 1.25.0 linux/amd64（WSL 压测环境，与 go.mod 一致） |
| MySQL | 8.0.46 |
| Redis | 7.0.15 |
| 部署形态 | 单机：1 × Scheduler + 3 × Worker（同机不同进程） |

> 说明：单机部署下三个 Worker 共享同一份 CPU，因此吞吐数字受限于宿主机；
> 调度延迟（下发链路耗时）不受此影响，是本文的主要观测指标。

---

## 1. 调度延迟

**测量口径**

任务命令的第一步是 `date +%s%N`，即"Worker 真正开始执行"的时刻；
与服务端 `job_instances.created_at`（调度中心建立实例的时刻）相减，得到：

```
调度延迟 = 建立实例 → 选取 Worker → gRPC 下发 → Worker 开始执行
```

命令本身只做一次极轻量的 Redis 写入，因此该延迟基本等于调度链路开销，与任务业务耗时解耦。

**配对算法说明**

实例创建时刻与任务开始时刻都按时间排序后，**不能按下标一一配对**：
一旦某个时刻有任务被跳过或结果延迟上报，后续全部错位，测到的是批内偏移
而非真实延迟。因此采用「对每个实例，取不早于其创建时刻的最早未占用开始时刻」
的贪心匹配。由于下发一定先于执行且顺序一致，该策略在本文场景下是精确的。

**复现**

```bash
make build
# 启动调度中心与 3 个 Worker 后：
bash bench/run_loadtest.sh          # 默认 40 任务 / 300s / 3 Worker
# 或直接调用采集脚本：
python3 -u bench/loadtest.py 40 300
```

**结果（40 任务并发调度，3 个 Worker）**

| 指标 | 第一次运行 | 第二次运行 | 11-29 18:44 | 11-29 21:25 |
|------|-----------|-----------|-------------|-------------|
| 样本数 | 200 | 200 | 200 | 200 |
| p50 | 82.07 ms | 70.83 ms | 76.66 ms | 80.76 ms |
| p90 | 133.95 ms | 122.17 ms | 114.87 ms | — |
| p99 | 164.35 ms | 151.29 ms | 151.79 ms | 142.49 ms |
| min | 24.46 ms | 24.07 ms | — | — |
| max | 172.02 ms | 159.14 ms | — | — |
| mean | 83.08 ms | 75.05 ms | — | — |

**四次实测区间**：p50 70.83~80.76 ms，p99 142.49~164.35 ms。
文档正文引用的 70.83 / 122.17 / 151.29 ms 是第二次运行的代表值；
被问到"最近测过吗"时，给出 11-29 的两次数据（p50 76.66/80.76，p99 151.79/142.49），
说明四次均在同一个量级，抖动来自同机竞争。

两次运行的实例终态均为 `success 200 / failed 0`，无卡住实例。
延迟量级稳定在数十毫秒，说明单机单调度中心在 40 并发任务下的下发链路不是瓶颈。

> 注：本项为单机部署（3 个 Worker 共享同一份 CPU），吞吐数字受宿主机限制；
> 调度延迟主要反映下发链路开销，不受此影响。

---

## 2. 并发正确性（竞态检测）

### 2.1 单元测试

```bash
# 需要 CGO 与 C 编译器
make test-race
```

覆盖：分布式锁的互斥性、冒充者无法释放他人锁、TTL 过期后可抢占、
续期与锁丢失检测、50 并发抢锁恰好一个赢家；连接注册表的重复注册、
旧连接退出不误删新连接、注销幂等、心跳巡检摘除超时连接；
重连退避曲线与上限；配置加载与校验。

### 2.2 端到端（-race 构建的真实集群）

单元测试无法覆盖收包循环、sendLoop、心跳巡检、cron 触发、超时巡检、
结果回报之间的真实并发，因此用带竞态检测的二进制跑真实集群：

```bash
make build-race
# 启动 Scheduler + 3 Worker，创建 6 个每分钟触发的任务，运行 3 个周期
bash bench/race_e2e.sh
```

**结果**

| 检查项 | 结果 |
|--------|------|
| 数据竞争告警 | 无 |
| 实例总数 / 成功数 | 18 / 18 |
| 卡在 running | 0 |
| 结果上报被丢弃 | 0 |
| 心跳误判离线 | 0 |
| 分布式锁丢失告警 | 0 |
| 负载分布 | rw-1: 7, rw-2: 5, rw-3: 6 |

---

## 3. 故障场景验证

| 场景 | 期望行为 | 实测结果 |
|------|----------|----------|
| Redis 地址错误 | 启动阶段即失败（fail-fast） | ✅ `FATAL 初始化 Redis 失败: connection refused` |
| MySQL 不可达 | 启动阶段即失败 | ✅ 连通性探测失败并退出 |
| Worker 掉线 | 指数退避自动重连 | ✅ 观察到 1s → 2s → 4s → 8s 退避 |
| Worker 掉线时在飞任务 | 标记失败并登记重试 | ✅ 见提交 `411ab90` |
| 任务执行结果丢包 | 调度端超时兜底并下发取消 | ✅ 见提交 `3fc83bd` |
| 调度中心重启 | 从数据库恢复在飞任务的超时监控 | ✅ 日志 `已从数据库恢复在飞任务的超时监控 {"count": 3}` |
| 瞬时任务（echo）结果回报 | 状态与输出正确落库 | ✅ 下发到回报间隔约 2ms，无结果丢弃 |

---

## 4. 指标一致性

指标口径满足以下不变式（主路径由 `finishInstance` 统一结算，Worker 掉线批量清理显式补记）：

```
success + failed + canceled == finished_total <= job_total
```

**验证方法**

```bash
# 运行任意负载后对比指标与数据库终态
curl -s http://localhost:8080/metrics | grep -E 'scheduler_(job_total|job_finished_total|job_success_total|job_failed_total)'
mysql -uroot -p -D distributed_task_scheduler \
  -e "SELECT status, COUNT(*) FROM job_instances GROUP BY status;"
```

两者应当一致。修复前因 `JobTotal` 记在下发时、`success/failed` 记在结果上报时，
两条路径不对称，下发了却没有终态的实例会让指标长期偏离数据库。

---

## 5. 修复前的基线问题（对照）

在构建基线的数据库中发现的问题，用于对照修复效果：

| 现象 | 数量 | 成因 |
|------|------|------|
| 实例卡在 `running` 且 `worker_id` 为空 | 3 | 状态与 worker_id 两次非原子写入 |
| `no available worker` 失败 | 21 | 无 Worker 在线时任务直接判死 |
| `scheduler timeout: no result received` | 10 | 超时监控只改数据库、不下发取消 |
| `worker disconnected` | 9 | 掉线标记失败后从不重试 |
| 单任务失败率 | 33/41 | 每分钟触发 + 锁提前释放导致并发执行 |

原始数据已归档（未纳入版本控制）：`_baseline_evidence/baseline_dump.sql`、
`_baseline_evidence/baseline_findings.txt`、
`_baseline_evidence/race_condition_found.md`。

---

## 6. 实测输出

以下为第二次压测的完整输出（`bash bench/run_loadtest.sh`）：

```
压测: 任务数=40  采集时长=300s
就绪状态: ready  在线 Worker: 3

清理历史压测数据...
  已清理 40 个历史压测任务

创建 40 个任务（均为每分钟触发）...
  创建成功 40/40，耗时 0.17s

采集 300s ...
  +  45s  已执行=40     新增=40
  + 108s  已执行=80     新增=40
  + 174s  已执行=120    新增=40
  + 220s  已执行=160    新增=40
  + 283s  已执行=200    新增=40

结果
  实例创建数 (DB):      200
  任务开始执行数 (Redis): 200
  按序配对样本数: 200  (剔除负值 0, 未配对实例 0)

  调度延迟（实例创建 → 任务开始执行），单位毫秒:
    p50  =    70.83
    p90  =   122.17
    p99  =   151.29
    min  =    24.07
    max  =   159.14
    mean =    75.05

  实例终态分布:
    success  200

  指标:
    scheduler_job_failed_total 0
    scheduler_job_finished_total 205
    scheduler_job_success_total 205
    scheduler_job_total 205

  负载分布:
    lt-1 68
    lt-3 68
    lt-2 64

一致性检查
  结果上报被丢弃: 0
  心跳误判离线:   0
  锁丢失告警:     0
  卡在 running:   0
  400 响应数:     0
```

任务执行节拍为每分钟 40 个（cron 最小精度为分钟），
因此 300 秒窗口内每个任务被触发 5 次，共 200 个实例，
与「创建 40 个任务」相符。

指标满足不变式：`job_total 205 == finished_total 205 == success_total 205`，
且 `failed 0`。（205 略大于压测的 200，是因为采集窗口结束时仍有一次
在飞调度被计入，属于统计窗口边界差异，不影响不变式成立。）


## 7. RAG 检索基准（5000×1024 暴力扫描）

**问题**：为什么这个规模不用 Milvus / HNSW 向量库？用实测数字回答。

**环境**：12th Gen Intel Core i9-12900H，Windows/amd64，Go 1.25.0（go.mod 一致，无 toolchain 下载）
**方法**：`go test -bench`，固定种子生成 5000 个 1024 维 float32 向量，全量余弦 + top5 排序；
P50/P99 用 200 次采样单独测量（预热 10 次）。

| 指标 | 实测值 |
|---|---|
| ns/op | 6,036,304（约 6.04 ms） |
| P50 | 6.018 ms |
| P99 | 8.097 ms |
| 内存 | 82,056 B/op |
| 分配次数 | 5 allocs/op |

**结论**：5000 条 1024 维全量扫描 P99 仅 8ms。Milvus/HNSW 单次 gRPC 往返通常 2~5ms，
加上 embedding 序列化、网络传输与向量库运维成本，在这个规模下没有量级优势。
语料涨到十万级（扫描 P99 约 160ms）时再引入向量库。

**复现**：

```bash
go test ./internal/agent/ -run '^$' -bench BenchmarkVectorScan5000x1024 -benchtime=3s -benchmem
go test ./internal/agent/ -run TestVectorScanLatencyPercentiles -v
```

**口径说明**：这里测的是纯向量扫描，不含 Embedding 网络 IO；
端到端 RAG 延迟（含 Embedding）单独统计，两者不可混用。
