package repository

import (
	"distributed-task-scheduler/internal/model"

	"gorm.io/gorm"
)

type JobRePo struct {
	db *gorm.DB
}

func NewJobRePo(db *gorm.DB) *JobRePo {
	return &JobRePo{db: db}
}

func (r *JobRePo) Create(job *model.Job) error {
	return r.db.Create(job).Error
}
func (r *JobRePo) Delete(jobID uint) error {
	return r.db.Delete(&model.Job{}, "id = ?", jobID).Error
}

//	func (r *JobRePo) FindByID(jobID uint) (job *model.Job, err error) {
//		err = r.db.Take(job, "id=?", jobID).Error
//		if err != nil {
//			return nil, err
//		}
//		return job, nil
//	}
func (r *JobRePo) FindByID(jobID uint) (*model.Job, error) {
	job := model.Job{}
	err := r.db.Take(&job, "id=?", jobID).Error
	if err != nil {
		return nil, err
	}
	return &job, nil
}

func (r *JobRePo) Update(job *model.Job) error {
	return r.db.Save(job).Error
}

func (r *JobRePo) GetJobList(offset, limit int) ([]model.Job, int64, error) {
	var total int64
	err := r.db.Model(&model.Job{}).Count(&total).Error
	if err != nil {
		return nil, 0, err
	}
	joblist := []model.Job{}
	err = r.db.Offset(offset).Limit(limit).Order("created_at ASC").Find(&joblist).Error
	if err != nil {
		return nil, 0, err
	}
	return joblist, total, nil
}
func (r *JobRePo) FindAllEnabledJob() ([]model.Job, error) {
	jobs := []model.Job{}
	err := r.db.Where("status = ?", 1).Find(&jobs).Error
	return jobs, err
}
