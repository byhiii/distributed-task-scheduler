package database

import (
	"context"
	"fmt"
	"time"

	"distributed-task-scheduler/internal/config"
	"distributed-task-scheduler/internal/model"

	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

var (
	DB  *gorm.DB
	RDB *redis.Client
)

// InitDB 建立 MySQL 连接并完成表结构迁移
func InitDB(cfg config.MySQLConfig) error {
	db, err := gorm.Open(mysql.Open(cfg.DSN()), &gorm.Config{
		// 忽略 ErrRecordNotFound，避免"记录不存在"这类正常分支被当成错误刷屏。
		// 真正的错误仍由各调用点自行判断。
		Logger: logger.Default.LogMode(logger.Warn),
	})
	if err != nil {
		return fmt.Errorf("连接 MySQL 失败: %w", err)
	}

	sqlDB, err := db.DB()
	if err != nil {
		return fmt.Errorf("获取底层连接池失败: %w", err)
	}
	// 连接池参数：默认的无限连接会在并发压测时打满数据库连接数
	sqlDB.SetMaxOpenConns(50)
	sqlDB.SetMaxIdleConns(10)
	sqlDB.SetConnMaxLifetime(time.Hour)

	if err := db.AutoMigrate(
		&model.Job{},
		&model.JobInstance{},
		&model.Worker{},
	); err != nil {
		return fmt.Errorf("表结构迁移失败: %w", err)
	}

	// AutoMigrate 内部会真正建立连接，但 GORM 的连接是惰性的，
	// 这里再显式 ping 一次，确保"启动成功"等于"数据库确实可用"，
	// 而不是等到第一次业务查询才暴露问题（容器编排依赖这个语义做健康检查）。
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sqlDB.PingContext(ctx); err != nil {
		return fmt.Errorf("MySQL 连通性探测失败: %w", err)
	}

	DB = db
	return nil
}

// InitRedis 建立 Redis 连接并做一次连通性探测
func InitRedis(cfg config.RedisConfig) error {
	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.Addr,
		Password:     cfg.Password,
		DB:           cfg.DB,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
	})

	// 建立客户端时不会真正连接，这里主动 ping 一次，让配置错误在启动阶段暴露
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("连接 Redis %s 失败: %w", cfg.Addr, err)
	}

	RDB = rdb
	return nil
}
