package repository

import (
	"distributed-task-scheduler/internal/model"

	"gorm.io/gorm"
)

type JobInstanceRepo struct {
	db *gorm.DB
}

func NewJobInstanceRepo(db *gorm.DB) *JobInstanceRepo {
	return &JobInstanceRepo{db: db}
}

func (r *JobInstanceRepo) CreateJobInstance(jobinstance *model.JobInstance) error {
	return r.db.Create(jobinstance).Error
}

func (r *JobInstanceRepo) UpdateJobInstance(instanceID, status, output, errMsg string) error {
	return r.db.Model(&model.JobInstance{}).Where("id = ?", instanceID).Updates(map[string]any{
		"status": status,
		"output": output,
		"error":  errMsg,
	}).Error
}

func (r *JobInstanceRepo) FindByJobID(jobID uint) (*model.JobInstance, error) {
	var instance model.JobInstance
	err := r.db.Where("job_id = ?", jobID).Order("created_at DESC").First(&instance).Error
	if err != nil {
		return nil, err
	}
	return &instance, nil
}

func (r *JobInstanceRepo) UpdateWorkerID(instanceID, workerID string) error {
	return r.db.Model(&model.JobInstance{}).Where("id = ?", instanceID).Update("worker_id", workerID).Error
}

func (r *JobInstanceRepo) FailRunningTasksByWorker(workerID string) error {
	return r.db.Model(&model.JobInstance{}).Where("worker_id = ? AND status = ?", workerID, "running").Updates(map[string]interface{}{
		"status": "failed",
		"error":  "worker disconnected",
	}).Error
}

// FindByJobID 根据 JobID 查找所有执行记录（按时间倒序）
func (r *JobInstanceRepo) FindInstanceByJobID(jobID uint) ([]model.JobInstance, error) {
	var instances []model.JobInstance
	// 查询条件：job_id = ?
	// 排序：created_at DESC（最新的排在最前面）
	err := r.db.Where("job_id = ?", jobID).Order("created_at DESC").Find(&instances).Error
	return instances, err
}

// FindByID 根据实例 ID 查找任务实例
func (r *JobInstanceRepo) FindInstanceByInstanceID(instanceID string) (*model.JobInstance, error) {
	var instance model.JobInstance
	err := r.db.Where("id = ?", instanceID).First(&instance).Error
	if err != nil {
		return nil, err
	}
	return &instance, nil
}
