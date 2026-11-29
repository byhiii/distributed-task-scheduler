package router

import (
	"strconv"

	"distributed-task-scheduler/internal/agent"
	"distributed-task-scheduler/internal/handler"
	"distributed-task-scheduler/internal/health"
	"distributed-task-scheduler/internal/metrics"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// requestCounter 给每个响应打 status 标签，为 http_requests_total 提供数据，
// 使服务可用性 SLI (status!~5xx / total) 可被真实查询。
func requestCounter() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Next()
		metrics.HTTPRequestsTotal.WithLabelValues(strconv.Itoa(c.Writer.Status())).Inc()
	}
}

func SetupRouter(
	r *gin.Engine,
	jobHandler *handler.JobHandler,
	jobInstanceHandler *handler.JobInstanceHandler,
	workerCounter health.WorkerCounter,
	agentHandler *agent.Handler,
) {
	// 请求计数中间件：为可用性 SLI 提供 http_requests_total{status}
	r.Use(requestCounter())

	// 运维端点：监控抓取、就绪探针。它们服务于基础设施而非业务，
	// 因此不放在 /api/v1 业务前缀下。
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))
	r.GET("/readyz", health.Handler(workerCounter))

	// MCP 兼容端点：JSON-RPC 2.0，暴露 tools/list 与 tools/call。
	if agentHandler != nil {
		r.POST("/mcp", agentHandler.MCP().Handle)
	}

	v := r.Group("/api/v1")
	{
		jobs := v.Group("/jobs")
		{
			jobs.POST("", jobHandler.Create)
			jobs.GET("", jobHandler.GetJobList)
			jobs.GET("/:id", jobHandler.FindByID)
			jobs.PUT("/:id", jobHandler.Update)
			jobs.DELETE("/:id", jobHandler.Delete)
			jobs.PUT("/:id/enabled", jobHandler.SetEnabled)
			jobs.GET("/:id/instances", jobInstanceHandler.GetList)
		}

		instances := v.Group("/job-instances")
		{
			instances.POST("/:id/cancel", jobInstanceHandler.Cancel)
		}

		// Agent Runtime：诊断 run 的提交、查询与断点续跑。
		if agentHandler != nil {
			runs := v.Group("/runs")
			{
				runs.POST("", agentHandler.Create)
				runs.GET("/:id", agentHandler.Get)
				runs.GET("/:id/report", agentHandler.GetReport)
				runs.POST("/:id/resume", agentHandler.Resume)
			}
		}
	}
}
