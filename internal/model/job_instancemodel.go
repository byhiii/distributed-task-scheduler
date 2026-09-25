package model

import "time"

type JobInstance struct {
	ID         string    `gorm:"primaryKey;size:36" json:"id"`
	JobID      uint      `gorm:"not null;index" json:"job_id"`
	WorkerID   string    `gorm:"size:64" json:"worker_id"`
	Status     string    `gorm:"size:16;default:pending" json:"status"`
	Output     string    `gorm:"type:text" json:"output"`
	Error      string    `gorm:"type:text" json:"error"`
	RetryCount int       `gorm:"default:0" json:"retry_count"`
	Version    int       `gorm:"default:0" json:"version"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

func (JobInstance) TableName() string {
	return "job_instances"
}
