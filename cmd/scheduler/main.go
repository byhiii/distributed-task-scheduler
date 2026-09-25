package main

import (
	"distributed-task-scheduler/internal/database"
	"distributed-task-scheduler/internal/handler"
	"distributed-task-scheduler/internal/repository"
	"distributed-task-scheduler/internal/router"
	"distributed-task-scheduler/internal/scheduler"
	"distributed-task-scheduler/internal/service"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

func main() {
	logger, err := zap.NewDevelopment()
	if err != nil {
		panic("can't initialize zap logger: " + err.Error())
	}
	defer logger.Sync()
	zap.ReplaceGlobals(logger)

	if err := database.InitDB("root:123456@tcp(127.0.0.1:3306)/distributed_task_scheduler?charset=utf8mb4&parseTime=True&loc=Local"); err != nil {
		zap.L().Fatal("初始化 MySQL 失败", zap.Error(err))
	}

	if err := database.InitRedis("127.0.0.1:6379", "", 0); err != nil {
		zap.L().Fatal("初始化 Redis 失败", zap.Error(err))
	}
	zap.L().Info("调度服务启动中...")

	jobRepo := repository.NewJobRePo(database.DB)
	jobService := service.NewJobService(jobRepo)
	jobHandler := handler.NewJobHandler(jobService)

	randomRouter := scheduler.NewRandomRouter()
	registry := scheduler.NewRegistry()
	jobInstanceRepo := repository.NewJobInstanceRepo(database.DB)
	jobInstanceService := service.NewJobInstanceService(jobInstanceRepo)
	server := scheduler.NewServer(registry, jobRepo, jobInstanceRepo, randomRouter)

	jobInstanceHandler := handler.NewJobInstanceHandler(jobInstanceService, server)

	go func() {
		if err := server.Start(); err != nil {
			zap.L().Fatal("启动 gRPC 调度服务失败", zap.Error(err))
		}
	}()

	r := gin.Default()
	router.SetupRouter(r, jobHandler, jobInstanceHandler)

	zap.L().Info("HTTP 服务启动于 :8080...")
	if err := r.Run(":8080"); err != nil {
		zap.L().Fatal("启动 HTTP 服务失败", zap.Error(err))
	}
}
