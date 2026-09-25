package service

import (
	"distributed-task-scheduler/internal/model"
	"distributed-task-scheduler/internal/repository"

	"github.com/robfig/cron/v3"
)

// JobScheduler 抽象定时任务的注册与摘除能力。
// 在 service 侧定义接口而非直接依赖 scheduler 包，使 service 与调度实现解耦，
// 也让单元测试可以注入假实现。
type JobScheduler interface {
	Schedule(jobID uint, cronExpr string) error
	Unschedule(jobID uint)
}

type JobService struct {
	jobrepo   *repository.JobRePo
	scheduler JobScheduler
}

func NewJobService(jobrepo *repository.JobRePo, scheduler JobScheduler) *JobService {
	return &JobService{jobrepo: jobrepo, scheduler: scheduler}
}

// Create 创建任务并立即注册到调度器。
// 原实现只写数据库不注册，导致通过 API 创建的任务永远不会被调度。
func (s *JobService) Create(name, cronExpr, command string, timeout, maxRetry int) (uint, error) {
	if _, err := cron.ParseStandard(cronExpr); err != nil {
		return 0, err
	}
	if timeout <= 0 {
		timeout = 60
	}
	if maxRetry < 0 {
		maxRetry = 0
	}

	job := &model.Job{
		Name:     name,
		Cron:     cronExpr,
		Command:  command,
		Timeout:  timeout,
		MaxRetry: maxRetry,
		Status:   1,
	}
	if err := s.jobrepo.Create(job); err != nil {
		return 0, err
	}

	if err := s.scheduler.Schedule(job.ID, job.Cron); err != nil {
		// 已落库但注册失败：保留记录并把错误暴露出去，便于调用方修正 cron 表达式
		return job.ID, err
	}
	return job.ID, nil
}

// Delete 删除任务：先摘除调度，再删除记录
func (s *JobService) Delete(jobID uint) error {
	if _, err := s.jobrepo.FindByID(jobID); err != nil {
		return err
	}
	if err := s.jobrepo.Delete(jobID); err != nil {
		return err
	}
	s.scheduler.Unschedule(jobID)
	return nil
}

func (s *JobService) FindByID(jobID uint) (*model.Job, error) {
	return s.jobrepo.FindByID(jobID)
}

// Update 更新任务定义。
// cron 回调每次触发时都会重新读取数据库，因此这里无需重建 entry；
// 仅当任务被禁用或重新启用时才需要增删调度。
func (s *JobService) Update(jobID uint, name, cronExpr, command string, timeout int) error {
	if _, err := cron.ParseStandard(cronExpr); err != nil {
		return err
	}
	job, err := s.jobrepo.FindByID(jobID)
	if err != nil {
		return err
	}

	job.Name = name
	job.Cron = cronExpr
	job.Command = command
	job.Timeout = timeout
	if err := s.jobrepo.Update(job); err != nil {
		return err
	}

	// cron 表达式本身变了也不用重建 entry：entry 的调度周期取自 AddFunc 时
	// 的表达式，因此这里需要按新表达式重新注册。
	if job.Status == 1 {
		return s.scheduler.Schedule(job.ID, job.Cron)
	}
	return nil
}

// SetEnabled 启用/禁用任务：禁用时摘除调度，启用时重新注册
func (s *JobService) SetEnabled(jobID uint, enabled bool) error {
	job, err := s.jobrepo.FindByID(jobID)
	if err != nil {
		return err
	}

	status := 0
	if enabled {
		status = 1
	}
	if err := s.jobrepo.UpdateStatus(jobID, status); err != nil {
		return err
	}

	if enabled {
		return s.scheduler.Schedule(job.ID, job.Cron)
	}
	s.scheduler.Unschedule(jobID)
	return nil
}

func (s *JobService) GetJobList(page, pagesize int) ([]model.Job, int64, error) {
	if page < 1 {
		return nil, 0, nil
	}
	return s.jobrepo.GetJobList((page-1)*pagesize, pagesize)
}
