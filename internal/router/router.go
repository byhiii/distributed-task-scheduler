package router

import (
	"distributed-task-scheduler/internal/handler"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func SetupRouter(r *gin.Engine, jobHandler *handler.JobHandler, jobInstanceHandler *handler.JobInstanceHandler) {
	// 监控端点是给 Prometheus 抓取的，不放在 /api/v1 业务前缀下
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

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
	}
}
