package main

import (
	"flag"
	"os"
	"os/signal"
	"syscall"

	"distributed-task-scheduler/internal/config"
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
	configPath := flag.String("config", "configs/config.json", "配置文件路径")
	flag.Parse()

	logger, err := zap.NewDevelopment()
	if err != nil {
		panic("can't initialize zap logger: " + err.Error())
	}
	defer logger.Sync()
	zap.ReplaceGlobals(logger)

	cfg := config.DefaultScheduler()
	if err := config.Load(*configPath, &cfg); err != nil {
		zap.L().Fatal("加载配置失败", zap.String("path", *configPath), zap.Error(err))
	}
	cfg.ApplyEnv()
	if err := cfg.Validate(); err != nil {
		zap.L().Fatal("配置校验失败", zap.Error(err))
	}

	if err := database.InitDB(cfg.MySQL); err != nil {
		zap.L().Fatal("初始化 MySQL 失败", zap.Error(err))
	}
	if err := database.InitRedis(cfg.Redis); err != nil {
		zap.L().Fatal("初始化 Redis 失败", zap.Error(err))
	}
	zap.L().Info("调度服务启动中...")

	jobRepo := repository.NewJobRePo(database.DB)
	jobInstanceRepo := repository.NewJobInstanceRepo(database.DB)

	registry := scheduler.NewRegistry()
	randomRouter := scheduler.NewRandomRouter()

	// JobScheduler 由 main 构造后注入 service：创建/删除/启用/禁用任务时
	// 由 service 统一维护 cron 引擎中的 entry，HTTP 层无需感知调度细节。
	jobScheduler := scheduler.NewJobScheduler(
		jobRepo, jobInstanceRepo, registry, randomRouter,
		cfg.Heartbeat.Interval.Std(), cfg.TimeoutScanInterval.Std())
	jobService := service.NewJobService(jobRepo, jobScheduler)
	jobHandler := handler.NewJobHandler(jobService)

	jobInstanceService := service.NewJobInstanceService(jobInstanceRepo)
	server := scheduler.NewServer(registry, jobRepo, jobInstanceRepo, jobScheduler, randomRouter, cfg.GRPC.Addr)

	jobInstanceHandler := handler.NewJobInstanceHandler(jobInstanceService, server)

	go func() {
		if err := server.Start(); err != nil {
			zap.L().Fatal("启动 gRPC 调度服务失败", zap.Error(err))
		}
	}()

	r := gin.New()
	r.Use(gin.Logger(), gin.Recovery())
	// registry 实现 health.WorkerCounter，用于在就绪探针中上报在线 Worker 数
	router.SetupRouter(r, jobHandler, jobInstanceHandler, registry)

	// 优雅退出：收到信号后停止接收新请求，让在飞请求处理完
	go func() {
		quit := make(chan os.Signal, 1)
		signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
		<-quit
		zap.L().Info("收到退出信号，正在停止 HTTP 服务...")
		os.Exit(0)
	}()

	zap.L().Info("HTTP 服务启动", zap.String("addr", cfg.HTTP.Addr))
	if err := r.Run(cfg.HTTP.Addr); err != nil {
		zap.L().Fatal("启动 HTTP 服务失败", zap.Error(err))
	}
}
