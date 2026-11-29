package scheduler

import (
	"errors"
	"fmt"
	"net"
	"regexp"
	"time"

	"distributed-task-scheduler/internal/api"
	"distributed-task-scheduler/internal/metrics"
	"distributed-task-scheduler/internal/model"
	"distributed-task-scheduler/internal/repository"

	"go.uber.org/zap"
	"google.golang.org/grpc"
)

const (
	// heartbeatTimeout 判定 Worker 离线的心跳超时。
	// 巡检周期取超时的三分之一，保证连续 3 个心跳周期未收到消息才判定离线。
	heartbeatTimeout = 10 * time.Second
)

// retryIDSuffixRegexp 匹配重试实例 ID 的 "-retry-N" 后缀，用于生成下一次重试 ID 时剥离，
// 避免 ID 随重试次数累加而超出 job_instances.id 的 varchar(36) 长度。
var retryIDSuffixRegexp = regexp.MustCompile(`(?:-retry-\d+)+$`)

type Server struct {
	api.UnimplementedSchedulerServiceServer
	registry        *Registry
	jobRepo         *repository.JobRePo
	jobInstanceRepo *repository.JobInstanceRepo
	scheduler       *JobScheduler
	Router          Router
	grpcAddr        string
}

func NewServer(
	registry *Registry,
	jobRepo *repository.JobRePo,
	jobInstanceRepo *repository.JobInstanceRepo,
	scheduler *JobScheduler,
	Router Router,
	grpcAddr string,
) *Server {
	if grpcAddr == "" {
		grpcAddr = ":50051"
	}
	return &Server{
		registry:        registry,
		jobRepo:         jobRepo,
		jobInstanceRepo: jobInstanceRepo,
		scheduler:       scheduler,
		Router:          Router,
		grpcAddr:        grpcAddr,
	}
}

func (s *Server) Start() error {
	// 巡检周期取心跳超时的 1/3，由配置统一注入
	s.registry.StartHeartbeatWatch(heartbeatTimeout/3, heartbeatTimeout)

	grpcServer := grpc.NewServer()
	api.RegisterSchedulerServiceServer(grpcServer, s)

	s.scheduler.Start()

	listener, err := net.Listen("tcp", s.grpcAddr)
	if err != nil {
		return err
	}
	zap.L().Info("gRPC 服务启动", zap.String("addr", s.grpcAddr))
	return grpcServer.Serve(listener)
}

func (s *Server) Connect(stream api.SchedulerService_ConnectServer) error {
	msg, err := stream.Recv()
	if err != nil {
		return err
	}
	if msg.GetRegister() == nil {
		return errors.New("first message must be Register")
	}
	workerID := msg.GetRegister().WorkerId
	conn, replaced := s.registry.RegisterOrReplace(workerID, stream)
	defer s.registry.UnRegisterIfCurrent(workerID, conn)
	zap.L().Info("Worker 已注册", zap.String("worker_id", workerID), zap.Bool("replaced", replaced))

	// sendLoop 独占 stream.Send：gRPC 不允许并发 Send，所有下发都经由 SendCh 串行化。
	// 退出时关闭 SendCh 让 sendLoop 收尾，避免 Worker 掉线后 goroutine 悬挂。
	sendDone := make(chan struct{})
	defer close(conn.SendCh)
	defer func() { <-sendDone }()

	go func() {
		defer close(sendDone)
		for msg := range conn.SendCh {
			if err := stream.Send(msg); err != nil {
				zap.L().Error("发送消息失败", zap.String("worker_id", workerID), zap.Error(err))
				return
			}
		}
	}()

	for {
		msg, err = stream.Recv()
		if err != nil {
			zap.L().Info("Worker 断开连接", zap.String("worker_id", workerID))
			s.cleanupWorkerTasks(workerID)
			return err
		}
		conn.Touch()
		s.handleMessage(workerID, msg)
	}
}

func (s *Server) handleMessage(workerID string, msg *api.WorkerMessage) {
	switch {
	case msg.GetHeartbeat() != nil:
		zap.L().Debug("收到心跳", zap.String("worker_id", workerID))

	case msg.GetTaskResult() != nil:
		s.handleTaskResult(workerID, msg.GetTaskResult())

	default:
		zap.L().Warn("收到未知类型的消息", zap.String("worker_id", workerID))
	}
}

func (s *Server) handleTaskResult(workerID string, result *api.TaskResult) {
	zap.L().Info("收到任务结果",
		zap.String("worker_id", workerID),
		zap.String("instance_id", result.InstanceId))

	instance, _ := s.jobInstanceRepo.FindInstanceByInstanceID(result.InstanceId)
	if instance != nil {
		metrics.JobDuration.Observe(time.Since(instance.CreatedAt).Seconds())
	}

	status := "success"
	if result.Status != api.TaskStatus_TASK_STATUS_SUCCESS {
		status = "failed"
	}

	finished, err := s.scheduler.finishInstance(result.InstanceId, status, result.Error)
	if err != nil {
		zap.L().Error("更新任务终态失败",
			zap.String("instance_id", result.InstanceId), zap.Error(err))
		return
	}
	if !finished {
		zap.L().Warn("实例已不处于运行态，忽略本次结果上报",
			zap.String("instance_id", result.InstanceId),
			zap.String("reported_status", status))
		return
	}

	// 输出内容单独写入，不与状态流转耦合
	if result.Output != "" {
		if err := s.jobInstanceRepo.UpdateJobInstanceOutput(result.InstanceId, result.Output); err != nil {
			zap.L().Error("写入任务输出失败",
				zap.String("instance_id", result.InstanceId), zap.Error(err))
		}
	}

	if status == "failed" {
		go s.RetryTask(result.InstanceId)
	}
}

// cleanupWorkerTasks 处理 Worker 断开：标记残留任务并登记重试。
// 只标记失败而不重试，会让"失败自动重试"这条链路在掉线场景下整条失效。
func (s *Server) cleanupWorkerTasks(workerID string) {
	instances, err := s.jobInstanceRepo.FailRunningTasksByWorker(workerID)
	if err != nil {
		zap.L().Error("清理 Worker 残留任务失败", zap.String("worker_id", workerID), zap.Error(err))
		return
	}
	if len(instances) == 0 {
		return
	}
	zap.L().Warn("已清理 Worker 残留任务",
		zap.String("worker_id", workerID),
		zap.Int("count", len(instances)))

	// 批量更新绕过了 finishInstance，这里补记指标以保持口径一致
	metrics.JobTotalFinished.Add(float64(len(instances)))
	metrics.JobFailedTotal.Add(float64(len(instances)))

	for _, id := range instances {
		s.scheduler.clearDeadline(id)
		go s.RetryTask(id)
	}
}

func (s *Server) CancelTask(instanceID string) error {
	zap.L().Info("尝试取消任务实例", zap.String("instance_id", instanceID))

	instance, err := s.jobInstanceRepo.FindInstanceByInstanceID(instanceID)
	if err != nil {
		return fmt.Errorf("任务实例不存在: %s", instanceID)
	}

	if instance.Status != "running" {
		return fmt.Errorf("任务状态为 %s，无法取消", instance.Status)
	}

	workerConn := s.registry.Get(instance.WorkerID)
	if workerConn == nil {
		if _, err := s.scheduler.finishInstance(instanceID, "failed", "worker offline during cancel"); err != nil {
			zap.L().Error("更新任务终态失败", zap.String("instance_id", instanceID), zap.Error(err))
		}
		return fmt.Errorf("Worker %s 已离线，任务已标记为失败", instance.WorkerID)
	}

	cancelMsg := &api.SchedulerMessage{
		Type: &api.SchedulerMessage_TaskCancel{
			TaskCancel: &api.TaskCancel{InstanceId: instanceID},
		},
	}

	select {
	case workerConn.SendCh <- cancelMsg:
		zap.L().Info("取消指令已发送", zap.String("worker_id", instance.WorkerID))
		if _, err := s.scheduler.finishInstance(instanceID, "canceled", "canceled by user"); err != nil {
			zap.L().Error("更新取消状态失败", zap.String("instance_id", instanceID), zap.Error(err))
		}
		return nil
	default:
		return fmt.Errorf("Worker 通道已满，取消失败")
	}
}

func (s *Server) RetryTask(instanceID string) {
	zap.L().Info("开始重试任务实例", zap.String("instance_id", instanceID))

	instance, err := s.jobInstanceRepo.FindInstanceByInstanceID(instanceID)
	if err != nil {
		zap.L().Error("重试失败：找不到任务实例", zap.String("instance_id", instanceID))
		return
	}

	job, err := s.jobRepo.FindByID(instance.JobID)
	if err != nil {
		zap.L().Error("重试失败：找不到任务定义", zap.Uint("job_id", instance.JobID))
		return
	}

	if instance.RetryCount >= job.MaxRetry {
		zap.L().Info("达到最大重试次数，放弃重试",
			zap.String("instance_id", instanceID), zap.Int("max_retry", job.MaxRetry))
		return
	}

	// 重试实例 ID 不能累加 "-retry-N"：原始 ID 约 22 字符，id 列是 varchar(36)，
	// 第二次重试拼出 "...-retry-1-retry-2" 会超长（Error 1406）导致重试永久失败。
	// 先剥掉已有重试后缀，始终用「原始 ID + 本次重试序号」。
	baseID := retryIDSuffixRegexp.ReplaceAllString(instanceID, "")
	newInstanceID := fmt.Sprintf("%s-retry-%d", baseID, instance.RetryCount+1)
	newInstance := &model.JobInstance{
		ID:         newInstanceID,
		JobID:      job.ID,
		Status:     "pending",
		RetryCount: instance.RetryCount + 1,
		CreatedAt:  time.Now(),
		UpdatedAt:  time.Now(),
	}
	if err := s.jobInstanceRepo.CreateJobInstance(newInstance); err != nil {
		zap.L().Error("创建重试实例失败", zap.Error(err))
		return
	}
	// 重试实例也是一次下发，必须计入 JobTotal，否则失败时
	// Finished+Failed 会让 finished_total > job_total，破坏指标不变式。
	metrics.JobTotal.Inc()
	zap.L().Info("创建重试实例成功",
		zap.String("instance_id", newInstanceID), zap.Int("retry_count", newInstance.RetryCount))

	workerConns := s.registry.GetAll()
	workerConn := s.Router.Route(workerConns)
	if workerConn == nil {
		zap.L().Error("没有可用的 Worker 执行重试任务", zap.String("instance_id", newInstanceID))
		// 重试实例从未下发成功，不经过 finishInstance，直接落终态
		s.jobInstanceRepo.UpdateJobInstance(newInstanceID, "failed", "", "no available worker for retry")
		metrics.JobTotalFinished.Inc()
		metrics.JobFailedTotal.Inc()
		return
	}

	taskMsg := &api.SchedulerMessage{
		Type: &api.SchedulerMessage_Task{
			Task: &api.Task{
				InstanceId: newInstanceID,
				Command:    job.Command,
				Timeout:    int64(job.Timeout),
			},
		},
	}

	// 状态流转必须在下发之前完成，与主路径 executeJob 保持一致。
	// Worker 可能在收到任务后毫秒级就回报结果；若先下发再置 running，
	// 上报侧的 CAS 虽接受 pending，但 deadline 会在结果处理之后才登记，
	// 造成残留 deadline 最终被超时巡检判为 "scheduler timeout"。
	// 置 running + 登记 deadline 后再下发，时序上天然安全。
	// 先写 worker_id 再置 running，避免产生"running 但无 worker"的孤儿实例。
	if err := s.jobInstanceRepo.UpdateWorkerID(newInstanceID, workerConn.WorkerID); err != nil {
		zap.L().Error("重试实例写入 Worker ID 失败", zap.String("instance_id", newInstanceID), zap.Error(err))
	}
	s.jobInstanceRepo.UpdateJobInstance(newInstanceID, "running", "", "")
	s.scheduler.trackDeadline(newInstanceID, time.Duration(job.Timeout)*time.Second)

	select {
	case workerConn.SendCh <- taskMsg:
		zap.L().Info("重试任务已下发",
			zap.String("worker_id", workerConn.WorkerID),
			zap.String("instance_id", newInstanceID))
	default:
		zap.L().Error("Worker 通道已满，重试任务丢弃", zap.String("instance_id", newInstanceID))
		// 此时实例已置 running 且登记了 deadline，必须走 finishInstance
		// 统一结算：CAS 落终态 + clearDeadline + 释放锁。
		// 原实现直接 UpdateJobInstance 会残留 deadline，最终被超时巡检
		// 再判一次失败（重复计数）。
		if _, err := s.scheduler.finishInstance(newInstanceID, "failed", "worker channel full"); err != nil {
			zap.L().Error("重试实例终态写入失败", zap.String("instance_id", newInstanceID), zap.Error(err))
		}
	}
}
