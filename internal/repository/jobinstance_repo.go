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

// FinishJobInstance 把实例从"未终结态"（pending 或 running）流转到终态。
// 并发上报与超时巡检同时到达时，只有第一个能改成功；返回 false 表示状态
// 已被其他路径改过，调用方不应再计入指标或触发重试。
func (r *JobInstanceRepo) UpdateJobInstanceStatus(instanceID, from, to, errMsg string) (bool, error) {
	tx := r.db.Model(&model.JobInstance{}).
		Where("id = ? AND status = ?", instanceID, from).
		Updates(map[string]any{"status": to, "error": errMsg})
	if tx.Error != nil {
		return false, tx.Error
	}
	return tx.RowsAffected > 0, nil
}

// FinishJobInstance 允许 pending / running 两种前置状态，供状态流转使用。
// pending 也要接受：实例在置为 running 之前就可能因 Worker 通道满等原因
// 直接终结，此时前置状态仍是 pending。
func (r *JobInstanceRepo) FinishJobInstance(instanceID, to, errMsg string) (bool, error) {
	tx := r.db.Model(&model.JobInstance{}).
		Where("id = ? AND status IN ?", instanceID, []string{"pending", "running"}).
		Updates(map[string]any{"status": to, "error": errMsg})
	if tx.Error != nil {
		return false, tx.Error
	}
	return tx.RowsAffected > 0, nil
}

// UpdateJobInstanceOutput 单独写入任务输出，不触碰状态字段
func (r *JobInstanceRepo) UpdateJobInstanceOutput(instanceID, output string) error {
	return r.db.Model(&model.JobInstance{}).
		Where("id = ?", instanceID).
		Update("output", output).Error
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

// FailRunningTasksByWorker 把某个 Worker 名下仍在 running 的实例标记为失败，
// 并返回这些实例 ID，供上层触发重试。
// 只标记不返回，会让"Worker 掉线"这条路径完全绕过重试机制。
func (r *JobInstanceRepo) FailRunningTasksByWorker(workerID string) ([]string, error) {
	var ids []string
	err := r.db.Model(&model.JobInstance{}).
		Where("worker_id = ? AND status = ?", workerID, "running").
		Pluck("id", &ids).Error
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, nil
	}

	err = r.db.Model(&model.JobInstance{}).
		Where("worker_id = ? AND status = ?", workerID, "running").
		Updates(map[string]interface{}{
			"status": "failed",
			"error":  "worker disconnected",
		}).Error
	if err != nil {
		return nil, err
	}
	return ids, nil
}

// FindRunningInstances 返回全部 running 实例，用于 Scheduler 重启后
// 从数据库重建超时监控（进程内的超时表在重启后会全部丢失）。
func (r *JobInstanceRepo) FindRunningInstances() ([]model.JobInstance, error) {
	var instances []model.JobInstance
	err := r.db.Where("status = ?", "running").Find(&instances).Error
	return instances, err
}

// FindInstanceByJobID 根据 JobID 查找所有执行记录（按时间倒序）
func (r *JobInstanceRepo) FindInstanceByJobID(jobID uint) ([]model.JobInstance, error) {
	var instances []model.JobInstance
	err := r.db.Where("job_id = ?", jobID).Order("created_at DESC").Find(&instances).Error
	return instances, err
}

// FindInstanceByInstanceID 根据实例 ID 查找任务实例
func (r *JobInstanceRepo) FindInstanceByInstanceID(instanceID string) (*model.JobInstance, error) {
	var instance model.JobInstance
	err := r.db.Where("id = ?", instanceID).First(&instance).Error
	if err != nil {
		return nil, err
	}
	return &instance, nil
}
