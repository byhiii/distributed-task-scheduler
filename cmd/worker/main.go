package main

import (
	"distributed-task-scheduler/internal/worker"
	"os"

	"go.uber.org/zap"
)

func main() {
	logger, err := zap.NewDevelopment()
	if err != nil {
		panic("can't initialize zap logger: " + err.Error())
	}
	defer logger.Sync()
	zap.ReplaceGlobals(logger)

	schedulerAddr := "localhost:50051"
	workerID := "worker-1"

	if len(os.Args) > 1 {
		workerID = os.Args[1]
	}

	client, err := worker.NewClient(schedulerAddr, workerID)
	if err != nil {
		zap.L().Fatal("创建 Worker 客户端失败", zap.Error(err))
	}

	zap.L().Info("Worker 启动中", zap.String("worker_id", workerID), zap.String("scheduler_addr", schedulerAddr))
	err = client.Start()
	if err != nil {
		zap.L().Fatal("Worker 停止", zap.Error(err))
	}
}
