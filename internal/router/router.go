package router

import (
	"distributed-task-scheduler/internal/handler"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func SetupRouter(r *gin.Engine, jobHandler *handler.JobHandler, jobInstanceHandler *handler.JobInstanceHandler) {
	v := r.Group("/api/v1")
	{
		v.POST("/job/create", jobHandler.Create)
		v.GET("/job/find/:id", jobHandler.FindByID)
		v.GET("/job/query", jobHandler.GetJobList)
		v.PUT("/job/update/:id", jobHandler.Update)
		v.DELETE("/job/delete/:id", jobHandler.Delete)
		v.GET("/job/:id/instances", jobInstanceHandler.GetList)
		v.POST("/:id/cancel", jobInstanceHandler.Cancel)
		v.GET("/metrics", gin.WrapH(promhttp.Handler()))
	}
}
