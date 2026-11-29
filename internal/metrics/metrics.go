package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// JobTotal 已下发的任务实例数（含后续判定为失败/超时的）
	JobTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "scheduler_job_total",
		Help: "已下发的任务实例总数",
	})

	// JobTotalFinished 已回收终态的任务实例数
	JobTotalFinished = promauto.NewCounter(prometheus.CounterOpts{
		Name: "scheduler_job_finished_total",
		Help: "已写入终态（成功/失败/取消/超时）的任务实例总数",
	})

	// JobSuccessTotal 成功完成的任务实例数
	JobSuccessTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "scheduler_job_success_total",
		Help: "成功执行的任务总数",
	})

	// JobFailedTotal 判定为失败的任务实例数
	JobFailedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "scheduler_job_failed_total",
		Help: "失败的任务总数",
	})

	// JobCanceledTotal 被用户取消的任务实例数。
	// 不变式 success + failed + canceled == finished_total 依赖此计数器。
	JobCanceledTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "scheduler_job_canceled_total",
		Help: "被用户取消的任务总数",
	})

	// WorkerOnlineCount 当前在线的 Worker 数量
	WorkerOnlineCount = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "scheduler_worker_online_count",
		Help: "当前在线的 Worker 数量",
	})

	// JobDuration 任务从实例创建到结果落库的耗时分布（秒）
	JobDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "scheduler_job_duration_seconds",
		Help:    "任务执行耗时分布（秒）",
		Buckets: []float64{0.1, 0.5, 1, 2, 5, 10, 30, 60},
	})

	// ---- Agent Runtime 指标 ----

	// AgentRunTotal 按终态统计 Agent run，Agent 任务成功率的 SLI 来源。
	AgentRunTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "agent_run_total", Help: "Agent run 按终态计数",
	}, []string{"status"})

	// AgentResumeTotal 断点续跑触发次数——最能反映运行时稳定性的指标。
	AgentResumeTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "agent_resume_total", Help: "从断点恢复执行的 run 次数",
	})

	// AgentTokensTotal token 消耗，按类型区分。Agent 成本治理的核心指标。
	AgentTokensTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "agent_tokens_total", Help: "LLM token 消耗总量",
	}, []string{"type"})

	// AgentTokensPerRun 单个 run 的 token 消耗分布，用于成本闸门与异常检测。
	AgentTokensPerRun = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "agent_tokens_per_run", Help: "单个 Agent run 的 token 消耗",
		Buckets: []float64{1000, 5000, 10000, 30000, 50000, 100000},
	})

	// AgentToolTotal 工具调用按工具名与结果计数，工具失败率的 SLI 来源。
	AgentToolTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "agent_tool_total", Help: "工具调用次数（status=success/error）",
	}, []string{"tool", "status"})

	// AgentToolRetryTotal 工具错误回灌重试次数，超过 2 次触发告警。
	AgentToolRetryTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "agent_tool_retry_total", Help: "工具参数/格式错误的回灌重试次数",
	}, []string{"tool"})

	// AgentPhaseDuration 分阶段耗时，用于定位 P99 长尾卡在哪个环节。
	AgentPhaseDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "agent_phase_duration_seconds",
		Help:    "Agent 各阶段耗时（llm/tool/persist）",
		Buckets: []float64{0.01, 0.05, 0.1, 0.5, 1, 2, 5, 10, 30},
	}, []string{"phase"})

	// AgentDecisionLostTotal 决策落库失败导致工具未执行的次数（两阶段提交的安全指标）。
	AgentDecisionLostTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "agent_decision_lost_total", Help: "决策落库失败、拒绝执行工具的次数",
	})

	// HTTPRequestsTotal HTTP 请求按状态码计数，服务可用性 SLI 的分母。
	HTTPRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "http_requests_total", Help: "HTTP 请求总数（status 维度）",
	}, []string{"status"})
)
