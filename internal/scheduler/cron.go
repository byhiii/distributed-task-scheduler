package scheduler

import (
	"context"
	"distributed-task-scheduler/internal/api"
	"distributed-task-scheduler/internal/lock"
	"distributed-task-scheduler/internal/metrics"
	"distributed-task-scheduler/internal/model"
	"distributed-task-scheduler/internal/repository"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/robfig/cron/v3"
	"go.uber.org/zap"
)

type CronScheduler struct {
	cron            *cron.Cron
	jobRepo         *repository.JobRePo
	jobInstanceRepo *repository.JobInstanceRepo
	registry        *Registry
	Router          Router

	taskTimeouts map[string]time.Time
	timeoutmu    sync.Mutex
}

func NewCronScheduler(
	jobRepo *repository.JobRePo,
	jobInstanceRepo *repository.JobInstanceRepo,
	registry *Registry,
	Router Router,
) *CronScheduler {
	return &CronScheduler{
		cron:            cron.New(),
		jobRepo:         jobRepo,
		jobInstanceRepo: jobInstanceRepo,
		registry:        registry,
		Router:          Router,
		taskTimeouts:    make(map[string]time.Time),
	}
}

func (s *CronScheduler) Start() {
	zap.L().Info("CronScheduler 启动中...")

	jobs, err := s.jobRepo.FindAllEnabledJob()
	if err != nil {
		zap.L().Error("加载任务失败", zap.Error(err))
		return
	}
	zap.L().Info("已加载启用任务", zap.Int("count", len(jobs)))

	for _, job := range jobs {
		s.addJob(job)
	}

	s.cron.Start()
	zap.L().Info("CronScheduler 启动成功")
	go s.startTimeoutMonitor()
}

func (s *CronScheduler) addJob(job model.Job) {
	entryID, err := s.cron.AddFunc(job.Cron, func() {
		s.executeJob(job)
	})
	if err != nil {
		zap.L().Error("添加定时任务失败", zap.String("job_name", job.Name), zap.Error(err))
		return
	}
	zap.L().Info("已注册任务", zap.String("job_name", job.Name), zap.String("cron", job.Cron), zap.Int("entry_id", int(entryID)))
}

func (s *CronScheduler) executeJob(job model.Job) {

	lockKey := lock.GenerateLockKey(job.ID)
	lockValue := uuid.New().String()

	ctx := context.Background()
	expire := time.Duration(job.Timeout+10) * time.Second

	sucess, err := lock.TryLock(ctx, lockKey, lockValue, expire)
	if err != nil {
		zap.L().Error("分布式锁获取异常", zap.Error(err))
		return
	}

	if !sucess {
		zap.L().Warn("获取锁失败，其他实例正在执行，跳过", zap.Uint("job_id", job.ID))
		return // 没抢到锁，直接退出，不执行任务
	}
	defer func() {
		lock.UnLock(ctx, lockKey, lockValue)
		zap.L().Info("释放分布式锁", zap.String("key", lockKey))
	}()

	metrics.JobTotal.Inc() // 任务总数 +1

	instanceID := fmt.Sprintf("%d-%d", job.ID, time.Now().Unix())
	instance := &model.JobInstance{
		ID:        instanceID,
		JobID:     job.ID,
		Status:    "pending",
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	err = s.jobInstanceRepo.CreateJobInstance(instance)
	if err != nil {
		zap.L().Error("创建任务实例失败", zap.Error(err))
		return
	}

	workerconns := s.registry.GetAll()
	workerConn := s.Router.Route(workerconns)
	if workerConn == nil {
		zap.L().Error("没有可用的 Worker", zap.String("job_name", job.Name))
		s.jobInstanceRepo.UpdateJobInstance(instanceID, "failed", "", "no available worker")
		return
	}

	taskMsg := &api.SchedulerMessage{
		Type: &api.SchedulerMessage_Task{
			Task: &api.Task{
				InstanceId: instanceID,
				Command:    job.Command,
				Timeout:    int64(job.Timeout),
			},
		},
	}
	select {
	case workerConn.SendCh <- taskMsg:
		zap.L().Info("任务已下发", zap.String("worker_id", workerConn.WorkerID), zap.String("instance_id", instanceID))
		s.jobInstanceRepo.UpdateJobInstance(instanceID, "running", "", "")
		s.jobInstanceRepo.UpdateWorkerID(instanceID, workerConn.WorkerID)

		s.timeoutmu.Lock()
		deadline := time.Now().Add(time.Duration(job.Timeout) * time.Second)
		s.taskTimeouts[instanceID] = deadline
		s.timeoutmu.Unlock()

	default:
		zap.L().Error("Worker 通道已满，任务丢弃", zap.String("worker_id", workerConn.WorkerID))
		s.jobInstanceRepo.UpdateJobInstance(instanceID, "failed", "", "worker channel full")
	}
}

func (s *CronScheduler) startTimeoutMonitor() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	zap.L().Info("超时监控器已启动", zap.String("interval", "10s"))

	for range ticker.C {
		s.checkTimeouts()
	}
}

func (s *CronScheduler) checkTimeouts() {
	s.timeoutmu.Lock()
	defer s.timeoutmu.Unlock()

	now := time.Now()

	for instanceID, deadline := range s.taskTimeouts {
		if now.After(deadline) {

			instance, err := s.jobInstanceRepo.FindInstanceByInstanceID(instanceID)
			if err != nil || instance.Status != "running" {
				delete(s.taskTimeouts, instanceID)
				continue
			}
			zap.L().Warn("任务实例超时，强制标记为失败", zap.String("instance_id", instanceID))
			s.jobInstanceRepo.UpdateJobInstance(instanceID, "failed", "", "scheduler timeout: no result received")
			delete(s.taskTimeouts, instanceID)
		}
	}
}
