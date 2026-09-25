// Package worker 实现执行器侧：与 Scheduler 建立双向流、接收任务、执行并回报结果。
package worker

import (
	"context"
	"fmt"
	"sync"
	"time"

	"distributed-task-scheduler/internal/api"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Executor 抽象任务执行方式，使执行逻辑可替换、可测试
type Executor interface {
	Execute(ctx context.Context, command string, timeout time.Duration) (string, error)
}

// RetryStrategy 断线重连的退避策略
type RetryStrategy struct {
	Initial time.Duration // 首次重连等待
	Max     time.Duration // 等待上限
	Factor  float64       // 每次退避倍率
}

// DefaultRetry 默认退避：1s 起步，每次翻倍，最长 30s，避免宕机时疯狂重连打爆调度端
func DefaultRetry() RetryStrategy {
	return RetryStrategy{Initial: time.Second, Max: 30 * time.Second, Factor: 2}
}

func (r RetryStrategy) Next(attempt int) time.Duration {
	wait := float64(r.Initial)
	for i := 0; i < attempt; i++ {
		wait *= r.Factor
		if wait >= float64(r.Max) {
			return r.Max
		}
	}
	return time.Duration(wait)
}

type Config struct {
	SchedulerAddr  string
	WorkerID       string
	HeartbeatEvery time.Duration
	DialTimeout    time.Duration
	Retry          RetryStrategy
}

type Client struct {
	cfg      Config
	executor Executor

	mu           sync.Mutex
	runningTasks map[string]context.CancelFunc

	// connected 标记当前是否持有与 Scheduler 的有效连接，供就绪探针读取
	connectedMu sync.RWMutex
	connected   bool
}

// Connected 返回当前是否已与 Scheduler 建立连接
func (c *Client) Connected() bool {
	c.connectedMu.RLock()
	defer c.connectedMu.RUnlock()
	return c.connected
}

func (c *Client) setConnected(v bool) {
	c.connectedMu.Lock()
	c.connected = v
	c.connectedMu.Unlock()
}

func NewClient(cfg Config, executor Executor) *Client {
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 5 * time.Second
	}
	if cfg.Retry.Initial <= 0 {
		cfg.Retry = DefaultRetry()
	}
	return &Client{
		cfg:          cfg,
		executor:     executor,
		runningTasks: make(map[string]context.CancelFunc),
	}
}

// Run 保持与 Scheduler 的长连接，断线后按退避策略自动重连，直到 ctx 取消。
//
// 原实现只尝试连接一次，连不上或中途断开就直接退出进程。Scheduler 重启、
// 网络抖动、容器漂移都会导致 Worker 永久离线，必须由人工重启才能恢复。
func (c *Client) Run(ctx context.Context) error {
	attempt := 0

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		err := c.runOnce(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}

		wait := c.cfg.Retry.Next(attempt)
		attempt++
		zap.L().Warn("与 Scheduler 的连接已断开，准备重连",
			zap.String("scheduler_addr", c.cfg.SchedulerAddr),
			zap.Duration("retry_in", wait),
			zap.Int("attempt", attempt),
			zap.Error(err))

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}

// runOnce 建立一次连接并服务到断开为止
func (c *Client) runOnce(ctx context.Context) error {
	dialCtx, cancel := context.WithTimeout(ctx, c.cfg.DialTimeout)
	defer cancel()

	conn, err := grpc.DialContext(dialCtx, c.cfg.SchedulerAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return fmt.Errorf("连接 Scheduler 失败: %w", err)
	}
	defer conn.Close()

	stream, err := api.NewSchedulerServiceClient(conn).Connect(ctx)
	if err != nil {
		return fmt.Errorf("建立双向流失败: %w", err)
	}

	if err := stream.Send(&api.WorkerMessage{
		Type: &api.WorkerMessage_Register{
			Register: &api.RegisterRequest{
				WorkerId: c.cfg.WorkerID,
			},
		},
	}); err != nil {
		return fmt.Errorf("发送注册消息失败: %w", err)
	}
	zap.L().Info("Worker 注册成功",
		zap.String("worker_id", c.cfg.WorkerID),
		zap.String("scheduler_addr", c.cfg.SchedulerAddr))
	c.setConnected(true)
	defer c.setConnected(false)

	// 独立 goroutine 发送心跳。stream.Send 不允许并发调用，收包循环只读不写，
	// 因此心跳是唯一的发送方，无需额外加锁。
	hbCtx, stopHeartbeat := context.WithCancel(ctx)
	defer stopHeartbeat()
	go c.sendHeartbeat(hbCtx, stream)

	return c.receiveLoop(stream)
}

func (c *Client) sendHeartbeat(ctx context.Context, stream api.SchedulerService_ConnectClient) {
	ticker := time.NewTicker(c.cfg.HeartbeatEvery)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			msg := &api.WorkerMessage{
				Type: &api.WorkerMessage_Heartbeat{
					Heartbeat: &api.HeartbeatRequest{
						WorkerId:  c.cfg.WorkerID,
						Timestamp: time.Now().Unix(),
					},
				},
			}
			if err := stream.Send(msg); err != nil {
				zap.L().Error("发送心跳失败，连接即将重连", zap.Error(err))
				return
			}
		}
	}
}

func (c *Client) receiveLoop(stream api.SchedulerService_ConnectClient) error {
	for {
		msg, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("接收消息失败: %w", err)
		}

		switch v := msg.Type.(type) {
		case *api.SchedulerMessage_Task:
			c.runTask(stream, v.Task)

		case *api.SchedulerMessage_TaskCancel:
			c.cancelTask(v.TaskCancel.InstanceId)

		case *api.SchedulerMessage_HeartbeatAck:
			zap.L().Debug("收到心跳应答")

		default:
			zap.L().Warn("收到未知类型的消息")
		}
	}
}

// runTask 执行任务并回报结果。
//
// 这里刻意保持同步执行：gRPC 的 stream.Send 不支持并发调用，而心跳 goroutine
// 已经在持续 Send，若再把执行放到独立 goroutine 并直接回报结果，就会与心跳
// 竞争同一个 stream，导致数据交错甚至 panic。要支持真正的并发执行，需要引入
// 单一的发送方 goroutine + 发送队列，属于后续独立改造。
//
// 同步执行的已知限制：一个长任务执行期间该 Worker 无法接收新任务，
// 也无法响应取消指令 —— 因此取消只对尚未开始执行的任务有效。
// 执行维度上的并发能力依赖多 Worker 水平扩展来提供。
func (c *Client) runTask(stream api.SchedulerService_ConnectClient, task *api.Task) {
	ctx, cancel := context.WithCancel(context.Background())

	c.mu.Lock()
	c.runningTasks[task.InstanceId] = cancel
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		delete(c.runningTasks, task.InstanceId)
		c.mu.Unlock()
		cancel()
	}()

	zap.L().Info("收到任务",
		zap.String("instance_id", task.InstanceId),
		zap.String("command", task.Command))

	output, err := c.executor.Execute(ctx, task.Command, time.Duration(task.Timeout)*time.Second)

	status := api.TaskStatus_TASK_STATUS_SUCCESS
	errMsg := ""
	if err != nil {
		status = api.TaskStatus_TASK_STATUS_FAILED
		errMsg = err.Error()
		zap.L().Error("任务执行失败",
			zap.String("instance_id", task.InstanceId), zap.Error(err))
	} else {
		zap.L().Info("任务执行成功", zap.String("instance_id", task.InstanceId))
	}

	// 上报失败只记录日志：连接已断时 Scheduler 会由超时兜底判定，
	// 重连后不会补发结果，因此这里不做重试以免产生重复上报。
	if err := c.reportResult(stream, task.InstanceId, status, output, errMsg); err != nil {
		zap.L().Error("上报任务结果失败",
			zap.String("instance_id", task.InstanceId), zap.Error(err))
	}
}

func (c *Client) cancelTask(instanceID string) {
	c.mu.Lock()
	cancel, ok := c.runningTasks[instanceID]
	c.mu.Unlock()

	if !ok {
		zap.L().Warn("任务不在运行中，无法取消", zap.String("instance_id", instanceID))
		return
	}
	// cancel 会触发 context 取消，由进程管理逻辑终止对应进程组
	cancel()
	zap.L().Info("已发送取消信号", zap.String("instance_id", instanceID))
}

func (c *Client) reportResult(stream api.SchedulerService_ConnectClient, instanceID string, status api.TaskStatus, output, errMsg string) error {
	return stream.Send(&api.WorkerMessage{
		Type: &api.WorkerMessage_TaskResult{
			TaskResult: &api.TaskResult{
				InstanceId: instanceID,
				Status:     status,
				Output:     output,
				Error:      errMsg,
			},
		},
	})
}

// IDPrefix 供 main 组装 worker_id 时复用
const IDPrefix = "worker"
