package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"
	"time"

	"distributed-task-scheduler/internal/agent"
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

// buildProvider 按配置构造 Provider。
// 默认 mock：断网也能演示；ollama：本地 qwen2.5 + bge-m3；openai_compatible：外部服务。
func buildProvider(cfg config.AgentConfig) agent.Provider {
	switch cfg.Provider {
	case "ollama":
		return agent.NewOllamaProvider(cfg.BaseURL)
	case "openai_compatible":
		timeout, _ := time.ParseDuration(cfg.Timeout)
		return agent.NewOpenAIProvider(agent.OpenAIConfig{
			BaseURL: cfg.BaseURL, APIKey: cfg.APIKey,
			ChatModel: cfg.ChatModel, EmbedModel: cfg.EmbedModel, Timeout: timeout,
		}, "openai_compatible")
	default:
		// 默认 demo mock：内置完整诊断脚本，断网也能演示工具调用、
		// step 落库与 token 统计，而不是只走"直接收尾"的浅路径。
		return agent.NewDemoMockProvider()
	}
}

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

	// --- Agent Runtime ---
	agentStore := agent.NewStore(database.DB)
	if err := agentStore.AutoMigrate(); err != nil {
		zap.L().Fatal("迁移 Agent 表失败", zap.Error(err))
	}
	provider := buildProvider(cfg.Agent)
	// RAG 索引与查询必须用同一个 Provider（同模型），否则维度相同但语义空间不同。
	ragIndex, err := agent.NewRAGIndex(context.Background(), provider, nil)
	if err != nil {
		zap.L().Warn("构建 RAG 索引失败，诊断工具将不含案例检索", zap.Error(err))
	}
	toolList := []agent.Tool{
		agent.NewQueryFailedInstancesTool(jobInstanceRepo),
		agent.NewQueryWorkerHealthTool(database.DB),
		agent.NewQueryInstanceDetailTool(jobInstanceRepo),
		agent.NewGenerateDiagnosisReportTool(database.DB),
	}
	if ragIndex != nil {
		toolList = append(toolList, agent.NewSearchSolutionsTool(ragIndex))
	}
	agentTools := agent.NewToolRegistry(toolList...)
	agentRuntime := agent.NewRuntime(provider, agentTools, agentStore, agent.DefaultLoopConfig())
	agentHandler := agent.NewHandler(agentStore, agentRuntime, agentTools)
	zap.L().Info("Agent Runtime 已就绪", zap.String("provider", provider.Name()))
	// 控制面重启后自动续跑未终结的 run
	agentHandler.RecoverRunning(context.Background())

	go func() {
		if err := server.Start(); err != nil {
			zap.L().Fatal("启动 gRPC 调度服务失败", zap.Error(err))
		}
	}()

	r := gin.New()
	r.Use(gin.Logger(), gin.Recovery())
	// registry 实现 health.WorkerCounter，用于在就绪探针中上报在线 Worker 数
	router.SetupRouter(r, jobHandler, jobInstanceHandler, registry, agentHandler)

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
