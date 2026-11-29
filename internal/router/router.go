package router

import (
	"distributed-task-scheduler/internal/agent"
	"distributed-task-scheduler/internal/handler"
	"distributed-task-scheduler/internal/health"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func SetupRouter(
	r *gin.Engine,
	jobHandler *handler.JobHandler,
	jobInstanceHandler *handler.JobInstanceHandler,
	workerCounter health.WorkerCounter,
	agentHandler *agent.Handler,
) {
	// 运维端点：监控抓取、就绪探针。它们服务于基础设施而非业务，
	// 因此不放在 /api/v1 业务前缀下。
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))
	r.GET("/readyz", health.Handler(workerCounter))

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
				runs.POST("/:id/resume", agentHandler.Resume)
			}
		}
	}
}
