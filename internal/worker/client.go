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

	// 三段式：单一发送方 goroutine + 发送队列。
	// gRPC 规定同一 stream 的 SendMsg 不能跨 goroutine 并发调用；心跳 goroutine
	// 与任务结果上报（原在收包循环里）曾各自 Send，存在帧交错风险。
	// 现在所有发送统一投递 sendCh，由 sendLoop 单一 goroutine 执行 Send。
	sendCh := make(chan *api.WorkerMessage, 64)
	sendCtx, stopSend := context.WithCancel(ctx)
	defer stopSend()
	go c.sendLoop(sendCtx, stream, sendCh)

	hbCtx, stopHeartbeat := context.WithCancel(ctx)
	defer stopHeartbeat()
	go c.sendHeartbeat(hbCtx, sendCh)

	return c.receiveLoop(stream, sendCh)
}

// sendLoop 是 stream 的唯一发送方，串行执行所有 SendMsg。
func (c *Client) sendLoop(ctx context.Context, stream api.SchedulerService_ConnectClient, sendCh <-chan *api.WorkerMessage) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-sendCh:
			if err := stream.Send(msg); err != nil {
				zap.L().Error("发送消息失败，连接即将重连", zap.Error(err))
				return
			}
		}
	}
}

func (c *Client) sendHeartbeat(ctx context.Context, sendCh chan<- *api.WorkerMessage) {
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
			select {
			case sendCh <- msg:
			case <-ctx.Done():
				return
			}
		}
	}
}

func (c *Client) receiveLoop(stream api.SchedulerService_ConnectClient, sendCh chan<- *api.WorkerMessage) error {
	for {
		msg, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("接收消息失败: %w", err)
		}

		switch v := msg.Type.(type) {
		case *api.SchedulerMessage_Task:
			// 执行拆到独立 goroutine：receiveLoop 保持接收，取消指令得以及时处理。
			go c.runTask(v.Task, sendCh)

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
// 由 receiveLoop 在独立 goroutine 中调用；结果通过 sendCh 投递给唯一发送方，
// 不直接调用 stream.Send。这样执行期间 receiveLoop 仍可接收取消指令。
func (c *Client) runTask(task *api.Task, sendCh chan<- *api.WorkerMessage) {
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
	if err := c.reportResult(task.InstanceId, status, output, errMsg, sendCh); err != nil {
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

func (c *Client) reportResult(instanceID string, status api.TaskStatus, output, errMsg string, sendCh chan<- *api.WorkerMessage) error {
	select {
	case sendCh <- &api.WorkerMessage{
		Type: &api.WorkerMessage_TaskResult{
			TaskResult: &api.TaskResult{
				InstanceId: instanceID,
				Status:     status,
				Output:     output,
				Error:      errMsg,
			},
		},
	}:
		return nil
	case <-time.After(5 * time.Second):
		return fmt.Errorf("发送队列已满，结果上报超时")
	}
}

// IDPrefix 供 main 组装 worker_id 时复用
const IDPrefix = "worker"
