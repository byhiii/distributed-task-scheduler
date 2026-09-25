package handler

import (
	"distributed-task-scheduler/internal/scheduler"
	"distributed-task-scheduler/internal/service"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
)

type JobInstanceHandler struct {
	jobInstanceService *service.JobInstanceService
	schedulerServer    *scheduler.Server // 👈 新增
}

func NewJobInstanceHandler(jobInstanceService *service.JobInstanceService, schedulerServer *scheduler.Server) *JobInstanceHandler {
	return &JobInstanceHandler{
		jobInstanceService: jobInstanceService,
		schedulerServer:    schedulerServer,
	}
}

// GetList 获取指定任务的执行历史列表
func (h *JobInstanceHandler) GetList(c *gin.Context) {
	// 1. 从 URL 路径获取 job_id
	idStr := c.Param("id")
	jobID, err := strconv.ParseUint(idStr, 10, 32)
	if err != nil {
		c.JSON(http.StatusBadRequest, Error(400, "无效的任务 ID"))
		return
	}

	// 2. 调用 Service 查询数据
	instances, err := h.jobInstanceService.GetJobInstances(uint(jobID))
	if err != nil {
		c.JSON(http.StatusInternalServerError, Error(500, err.Error()))
		return
	}

	// 3. 返回结果（使用你封装的 Success）
	c.JSON(http.StatusOK, Success(instances))
}

// Cancel 取消指定的任务实例
func (h *JobInstanceHandler) Cancel(c *gin.Context) {
	instanceID := c.Param("id")

	err := h.schedulerServer.CancelTask(instanceID)
	if err != nil {
		c.JSON(http.StatusBadRequest, Error(400, err.Error()))
		return
	}

	c.JSON(http.StatusOK, Success("任务取消指令已发送"))
}
