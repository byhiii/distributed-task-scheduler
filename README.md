# 分布式任务调度平台 (Distributed Task Scheduler)

一个轻量级分布式任务调度平台，采用 gRPC 双向流作为调度中心（Scheduler）与执行器（Worker）之间的控制面通信，替代传统 HTTP 轮询。

## 技术栈

| 组件 | 技术 |
|------|------|
| 语言 | Go 1.25 |
| 通信协议 | gRPC + Protobuf（双向流） |
| Web 框架 | Gin |
| ORM | GORM |
| 数据库 | MySQL 8.0 |
| 缓存/分布式锁 | Redis 7 |
| 日志 | Zap（结构化日志） |
| 监控 | Prometheus |
| 定时任务 | robfig/cron |

## 项目架构

```
┌─────────────────────────────────────────────────────────────┐
│                        Scheduler                            │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐   │
│  │  HTTP    │  │  gRPC    │  │  Cron    │  │ Registry │   │
│  │  (Gin)   │  │  Server  │  │ Scheduler│  │          │   │
│  └──────────  └──────────┘  └──────────┘  └──────────┘   │
│       │              │              │              │        │
│       ▼              ▼              ▼              ▼        │
│  ┌──────────────────────────────────────────────────────┐  │
│  │              MySQL + Redis                           │  │
│  └──────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
                          │ gRPC 双向流
                          ▼
┌─────────────────────────────────────────────────────────────
│                        Worker (可水平扩展)                   │
│  ┌──────────┐  ──────────┐  ┌──────────┐                  │
│  │  gRPC    │  │  Task    │  │ Heartbeat│                  │
│  │  Client  │  │  Executor│  │          │                  │
│  └──────────┘  └──────────┘  └──────────┘                  │
└─────────────────────────────────────────────────────────────┘
```

## 核心功能

### 1. 任务调度
- 支持 Cron 表达式定时触发任务
- 随机路由策略分发任务到可用 Worker
- 任务状态机：pending → running → success/failed/timeout/canceled

### 2. 高可用
- **Redis 分布式锁**：防止多 Scheduler 实例重复调度同一任务
- **Worker 断线处理**：Worker 异常断开时自动清理残留任务
- **心跳机制**：3 秒心跳保活，实时感知 Worker 状态

### 3. 可靠性
- **超时控制**：双重超时机制（Worker 端 context 超时 + Scheduler 端监控超时）
- **失败重试**：支持配置最大重试次数，自动重试失败任务
- **任务取消**：基于 context.CancelFunc 实现进程级中断

### 4. 可观测性
- **Zap 结构化日志**：中文日志输出，便于排查问题
- **Prometheus 监控指标**：
  - `scheduler_job_total`：任务执行总次数
  - `scheduler_job_success_total`：成功任务数
  - `scheduler_job_failed_total`：失败任务数
  - `scheduler_worker_online_count`：在线 Worker 数量
  - `scheduler_job_duration_seconds`：任务耗时分布

## 项目结构

```
distributed-task-scheduler/
├── cmd/
│   ├── scheduler/          # Scheduler 入口
│   └── worker/             # Worker 入口
├── internal/
│   ├── api/                # Protobuf 生成的代码
│   ├── database/           # MySQL + Redis 初始化
│   ├── handler/            # HTTP 接口层
│   ├── lock/               # Redis 分布式锁
│   ├── metrics/            # Prometheus 监控指标
│   ├── model/              # 数据模型
│   ├── repository/         # 数据访问层
│   ├── router/             # 路由管理
│   ├── scheduler/          # 调度核心（gRPC Server + Cron + Registry）
│   ├── service/            # 业务逻辑层
│   └── worker/             # Worker 客户端
├── proto/
│   └── schedule.proto      # Protobuf 协议定义
├── scripts/                # 部署脚本（Docker 等）
├── configs/                # 配置文件
├── go.mod
└── go.sum
```

## 快速开始

### 前置条件
- Go 1.25+
- MySQL 8.0
- Redis 7

### 1. 创建数据库
```sql
CREATE DATABASE distributed_task_scheduler CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
```

### 2. 启动 Scheduler
```bash
go run cmd/scheduler/main.go
```

### 3. 启动 Worker
```bash
go run cmd/worker/main.go worker-1
```

### 4. 创建任务
通过 HTTP API 创建任务：
```bash
curl -X POST http://localhost:8080/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "name": "测试任务",
    "command": "echo hello",
    "cron": "*/1 * * * *",
    "timeout": 30,
    "max_retry": 3
  }'
```

## API 接口

### 任务管理
| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/api/v1/jobs` | 创建任务 |
| GET | `/api/v1/jobs` | 获取任务列表 |
| GET | `/api/v1/jobs/:id` | 获取任务详情 |
| PUT | `/api/v1/jobs/:id` | 更新任务 |
| DELETE | `/api/v1/jobs/:id` | 删除任务 |

### 任务实例
| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/v1/job-instances/:jobId` | 获取任务实例列表 |
| POST | `/api/v1/job-instances/:instanceId/cancel` | 取消任务 |
| POST | `/api/v1/job-instances/:instanceId/retry` | 重试任务 |

### 监控
| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/metrics` | Prometheus 监控指标 |

## 监控面板

访问 `http://localhost:8080/metrics` 查看监控指标：

```
# HELP scheduler_job_total 任务执行总次数
# TYPE scheduler_job_total counter
scheduler_job_total 42

# HELP scheduler_job_success_total 成功执行的任务总数
# TYPE scheduler_job_success_total counter
scheduler_job_success_total 38

# HELP scheduler_job_failed_total 失败的任务总数
# TYPE scheduler_job_failed_total counter
scheduler_job_failed_total 4

# HELP scheduler_worker_online_count 当前在线的 Worker 数量
# TYPE scheduler_worker_online_count gauge
scheduler_worker_online_count 1

# HELP scheduler_job_duration_seconds 任务执行耗时分布（秒）
# TYPE scheduler_job_duration_seconds histogram
scheduler_job_duration_seconds_bucket{le="0.1"} 35
scheduler_job_duration_seconds_bucket{le="0.5"} 40
scheduler_job_duration_seconds_bucket{le="1"} 42
```

## 技术亮点

### 1. gRPC 双向流通信
采用 gRPC 双向流（Bidirectional Streaming）替代传统 HTTP 轮询：
- **低延迟**：长连接复用，无需频繁建立连接
- **实时性**：任务下发和结果上报毫秒级响应
- **心跳保活**：3 秒心跳机制，实时感知 Worker 状态

### 2. Redis 分布式锁
基于 `SETNX + Lua 脚本` 实现分布式锁：
- **防重复调度**：多 Scheduler 实例部署时，保证同一任务只被一个实例调度
- **防死锁**：设置过期时间，防止程序异常退出导致锁无法释放
- **原子释放**：Lua 脚本保证"检查 + 删除"的原子性，防止误删他人锁

### 3. 双重超时控制
- **Worker 端**：`context.WithTimeout` 实现进程级超时，超时自动 kill 子进程
- **Scheduler 端**：定时监控器每 10 秒检查超时任务，防止 Worker 假死

### 4. 分层架构设计
```
Handler（HTTP 接口） → Service（业务逻辑） → Repository（数据访问）
```
- **职责清晰**：每层只关注自己的职责
- **依赖注入**：通过构造函数传递依赖，便于测试
- **易于扩展**：新增功能只需在对应层添加代码

## 开发计划

- [x] gRPC 双向流通信
- [x] Cron 定时调度
- [x] 随机路由策略
- [x] Redis 分布式锁
- [x] 任务超时控制
- [x] 失败重试机制
- [x] 任务取消功能
- [x] Zap 结构化日志
- [x] Prometheus 监控
- [ ] Docker 容器化部署
- [ ] 压测与性能优化

## License

MIT