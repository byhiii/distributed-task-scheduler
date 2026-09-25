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
)
