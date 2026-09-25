package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// Counter（计数器）：只增不减，记录任务执行总数
	JobTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "scheduler_job_total", // 指标名称
		Help: "任务执行总次数",             // 指标描述
	})

	// Counter：记录成功任务数
	JobSuccessTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "scheduler_job_success_total",
		Help: "成功执行的任务总数",
	})

	// Counter：记录失败任务数
	JobFailedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "scheduler_job_failed_total",
		Help: "失败的任务总数",
	})

	// Gauge（仪表盘）：可增可减，记录当前在线 Worker 数量
	WorkerOnlineCount = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "scheduler_worker_online_count",
		Help: "当前在线的 Worker 数量",
	})

	// Histogram（直方图）：记录任务执行耗时分布（单位：秒）
	JobDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "scheduler_job_duration_seconds",
		Help:    "任务执行耗时分布（秒）",
		Buckets: []float64{0.1, 0.5, 1, 2, 5, 10}, // 耗时区间划分
	})
)
