package service

import (
	"distributed-task-scheduler/internal/model"
	"distributed-task-scheduler/internal/repository"
	"errors"

	"github.com/robfig/cron/v3"
)

type JobService struct {
	jobrepo *repository.JobRePo
}

func NewJobService(jobrepo *repository.JobRePo) *JobService {
	return &JobService{jobrepo: jobrepo}
}
func (s *JobService) Create(name, cronExpr, command string, timeout int) error {
	_, err := cron.ParseStandard(cronExpr)
	if err != nil {
		return errors.New("invalid cron expression")
	}
	job := &model.Job{
		Name:     name,
		Cron:     cronExpr,
		Command:  command,
		Timeout:  timeout,
		MaxRetry: 3,
		Status:   1,
	}
	return s.jobrepo.Create(job)
}

func (s *JobService) Delete(jobID uint) error {
	if _, err := s.jobrepo.FindByID(jobID); err != nil {
		return err
	}
	return s.jobrepo.Delete(jobID)
}
func (s *JobService) FindByID(JobID uint) (*model.Job, error) {
	return s.jobrepo.FindByID(JobID)
}
func (s *JobService) Update(jobID uint, name, cronExpr, command string, timeout int) error {
	_, err := cron.ParseStandard(cronExpr)
	if err != nil {
		return err
	}
	job, err := s.jobrepo.FindByID(jobID)
	if err != nil {
		return errors.New("job not found")
	}
	job.Name = name
	job.Cron = cronExpr
	job.Command = command
	job.Timeout = timeout
	return s.jobrepo.Update(job)
}

func (s *JobService) GetJobList(page, pagesize int) ([]model.Job, int64, error) {
	if page < 1 {
		return nil, 0, nil
	}
	return s.jobrepo.GetJobList((page-1)*pagesize, pagesize)
}
