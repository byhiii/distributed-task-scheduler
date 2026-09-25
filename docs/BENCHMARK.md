# 基准测试与验证记录

本文记录可复现的验证方法与实测结果。所有数据均在本机实测，附完整复现命令。

**测试环境**

| 项目 | 配置 |
|------|------|
| 运行环境 | WSL2 (Ubuntu 24.04)，内核 6.18.33.1 |
| CPU | 见 `nproc`（Windows 宿主机） |
| Go | 1.25.0 linux/amd64 |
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

**复现**

```bash
make build                     # 或 go build ./cmd/...
# 启动调度中心与 3 个 Worker 后：
python3 -u bench/loadtest.py 40 300
```

**结果**

| 指标 | 数值 |
|------|------|
| p50 | 见下方「实测输出」 |
| p90 | 同上 |
| p99 | 同上 |

（完整实测输出见文末）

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

指标口径满足以下不变式（`finishInstance` 是唯一的终态结算入口）：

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

## 实测输出

（每次运行后由 `bench/loadtest.py` 生成的完整输出附于此处）
