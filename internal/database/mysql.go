package database

import (
	"distributed-task-scheduler/internal/model"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

var DB *gorm.DB

func InitDB(dsn string) error {
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		return err
	}
	err = db.AutoMigrate(
		&model.Job{},
		&model.JobInstance{},
		&model.Worker{})
	if err != nil {
		return err
	}
	DB = db
	return nil
}
