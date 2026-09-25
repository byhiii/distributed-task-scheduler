package service

import (
	"distributed-task-scheduler/internal/model"
	"distributed-task-scheduler/internal/repository"
)

type JobInstanceService struct {
	jobInstanceRepo *repository.JobInstanceRepo
}

// NewJobInstanceService 构造函数
func NewJobInstanceService(jobInstanceRepo *repository.JobInstanceRepo) *JobInstanceService {
	return &JobInstanceService{jobInstanceRepo: jobInstanceRepo}
}

// GetJobInstances 获取指定任务的执行历史
func (s *JobInstanceService) GetJobInstances(jobID uint) ([]model.JobInstance, error) {
	return s.jobInstanceRepo.FindInstanceByJobID(jobID)
}
