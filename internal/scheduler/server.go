package scheduler

import (
	"errors"
	"fmt"
	"net"
	"time"

	"distributed-task-scheduler/internal/api"
	"distributed-task-scheduler/internal/metrics"
	"distributed-task-scheduler/internal/model"
	"distributed-task-scheduler/internal/repository"

	"go.uber.org/zap"
	"google.golang.org/grpc"
)

// heartbeatInterval / heartbeatTimeout 心跳巡检参数：每 3 秒扫描一次，
// 超过 10 秒未收到任何消息的 Worker 判定离线（容忍 3 个心跳周期的抖动）。
const (
	heartbeatInterval = 3 * time.Second
	heartbeatTimeout  = 10 * time.Second
)

type Server struct {
	api.UnimplementedSchedulerServiceServer
	registry        *Registry
	jobRepo         *repository.JobRePo
	jobInstanceRepo *repository.JobInstanceRepo
	Router          Router
}

func NewServer(
	registry *Registry,
	jobRepo *repository.JobRePo,
	jobInstanceRepo *repository.JobInstanceRepo,
	Router Router,
) *Server {
	return &Server{
		registry:        registry,
		jobRepo:         jobRepo,
		jobInstanceRepo: jobInstanceRepo,
		Router:          Router,
	}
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

	// 计算任务耗时
	instance, _ := s.jobInstanceRepo.FindInstanceByInstanceID(result.InstanceId)
	if instance != nil {
		duration := time.Since(instance.CreatedAt)
		metrics.JobDuration.Observe(duration.Seconds())
	}

	status := "success"
	if result.Status != api.TaskStatus_TASK_STATUS_SUCCESS {
		status = "failed"
	}

	s.jobInstanceRepo.UpdateJobInstance(result.InstanceId, status, result.Output, result.Error)

	if status == "success" {
		metrics.JobSuccessTotal.Inc()
	} else {
		metrics.JobFailedTotal.Inc()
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

	for _, id := range instances {
		go s.RetryTask(id)
	}
}

func (s *Server) Start() error {
	s.registry.StartHeartbeatWatch(heartbeatInterval, heartbeatTimeout)

	cronScheduler := NewCronScheduler(s.jobRepo, s.jobInstanceRepo, s.registry, s.Router)

	grpcServer := grpc.NewServer()
	api.RegisterSchedulerServiceServer(grpcServer, s)

	cronScheduler.Start()

	listener, err := net.Listen("tcp", ":50051")
	if err != nil {
		return err
	}
	zap.L().Info("gRPC 服务启动", zap.String("addr", ":50051"))
	return grpcServer.Serve(listener)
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
		s.jobInstanceRepo.UpdateJobInstance(instanceID, "failed", "", "worker offline during cancel")
		return fmt.Errorf("Worker %s 已离线，任务已标记为失败", instance.WorkerID)
	}

	cancelMsg := &api.SchedulerMessage{
		Type: &api.SchedulerMessage_TaskCancel{
			TaskCancel: &api.TaskCancel{
				InstanceId: instanceID,
			},
		},
	}

	select {
	case workerConn.SendCh <- cancelMsg:
		zap.L().Info("取消指令已发送", zap.String("worker_id", instance.WorkerID))
		s.jobInstanceRepo.UpdateJobInstance(instanceID, "canceled", "", "canceled by user")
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
		zap.L().Info("达到最大重试次数，放弃重试", zap.String("instance_id", instanceID), zap.Int("max_retry", job.MaxRetry))
		return
	}

	newInstanceID := fmt.Sprintf("%s-retry-%d", instanceID, instance.RetryCount+1)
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

	zap.L().Info("创建重试实例成功", zap.String("instance_id", newInstanceID), zap.Int("retry_count", newInstance.RetryCount))

	workerconns := s.registry.GetAll()
	workerConn := s.Router.Route(workerconns)
	if workerConn == nil {
		zap.L().Error("没有可用的 Worker 执行重试任务", zap.String("instance_id", newInstanceID))
		s.jobInstanceRepo.UpdateJobInstance(newInstanceID, "failed", "", "no available worker for retry")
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

	select {
	case workerConn.SendCh <- taskMsg:
		zap.L().Info("重试任务已下发", zap.String("worker_id", workerConn.WorkerID), zap.String("instance_id", newInstanceID))
		s.jobInstanceRepo.UpdateJobInstance(newInstanceID, "running", "", "")
		s.jobInstanceRepo.UpdateWorkerID(newInstanceID, workerConn.WorkerID)
	default:
		zap.L().Error("Worker 通道已满，重试任务丢弃", zap.String("instance_id", newInstanceID))
		s.jobInstanceRepo.UpdateJobInstance(newInstanceID, "failed", "", "worker channel full")
	}
}
