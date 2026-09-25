package model

import "time"

type Worker struct {
	ID            string    `gorm:"primaryKey;size:64" json:"id"`
	IP            string    `gorm:"size:64;not null" json:"ip"`
	Port          int       `gorm:"not null" json:"port"`
	LastHeartbeat time.Time `json:"last_heartbeat"`
	Status        string    `gorm:"size:16;default:offline" json:"status"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

func (Worker) TableName() string {
	return "workers"
}
