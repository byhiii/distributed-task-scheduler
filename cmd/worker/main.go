package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"distributed-task-scheduler/internal/config"
	"distributed-task-scheduler/internal/worker"

	"go.uber.org/zap"
)

func main() {
	configPath := flag.String("config", "configs/config.worker.json", "配置文件路径")
	workerID := flag.String("id", "", "Worker ID，留空则自动生成（主机名-PID）")
	flag.Parse()

	logger, err := zap.NewDevelopment()
	if err != nil {
		panic("can't initialize zap logger: " + err.Error())
	}
	defer logger.Sync()
	zap.ReplaceGlobals(logger)

	cfg := config.DefaultWorker()
	if err := config.Load(*configPath, &cfg); err != nil {
		zap.L().Fatal("加载配置失败", zap.String("path", *configPath), zap.Error(err))
	}
	cfg.ApplyEnv()
	if err := cfg.Validate(); err != nil {
		zap.L().Fatal("配置校验失败", zap.Error(err))
	}

	// 默认 ID 带主机名与 PID：同一台机器起多个 Worker 时不会互相顶替连接
	finalID := *workerID
	if finalID == "" {
		host, err := os.Hostname()
		if err != nil || host == "" {
			host = "worker"
		}
		finalID = fmt.Sprintf("%s-%s-%d", cfg.IDPrefix, host, os.Getpid())
	}

	client := worker.NewClient(worker.Config{
		SchedulerAddr:  cfg.SchedulerAddr,
		WorkerID:       finalID,
		HeartbeatEvery: cfg.Heartbeat.Interval.Std(),
		Retry:          worker.DefaultRetry(),
	}, worker.SysExecutor{})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	zap.L().Info("Worker 启动中",
		zap.String("worker_id", finalID),
		zap.String("scheduler_addr", cfg.SchedulerAddr))

	if err := client.Run(ctx); err != nil && ctx.Err() == nil {
		zap.L().Fatal("Worker 异常退出", zap.Error(err))
	}
	zap.L().Info("Worker 已停止")
}
