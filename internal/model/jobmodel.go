package model

import (
	"time"

	"gorm.io/gorm"
)

type Job struct {
	ID        uint           `gorm:"primaryKey" json:"id"`
	Name      string         `gorm:"size:128;not null" json:"name"`
	Cron      string         `gorm:"size:64;not null" json:"cron"`
	Command   string         `gorm:"type:text;not null" json:"command"`
	Timeout   int            `gorm:"default:60" json:"timeout"`
	MaxRetry  int            `gorm:"default:3" json:"max_retry"`
	Status    int            `gorm:"default:1" json:"status"` // 1=启用, 0=禁用
	CreatedAt time.Time      `json:"created_at"`
	UpdatedAt time.Time      `json:"updated_at"`
	DeletedAt gorm.DeletedAt `gorm:"index" json:"-"`
}

func (Job) TableName() string {
	return "jobs"
}
