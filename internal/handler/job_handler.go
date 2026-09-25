package handler

import (
	"distributed-task-scheduler/internal/service"
	"fmt"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
)

type Response struct {
	Code int         `json:"code"`
	Msg  string      `json:"msg"`
	Data interface{} `json:"data"`
}

func Error(code int, msg string) *Response {
	return &Response{
		Code: code,
		Msg:  msg,
		Data: nil,
	}
}

func Success(data interface{}) *Response {
	return &Response{
		Code: 0,
		Msg:  "操作成功",
		Data: data,
	}
}

type JobHandler struct {
	jobService *service.JobService
}

func NewJobHandler(jobService *service.JobService) *JobHandler {
	return &JobHandler{jobService: jobService}
}

func (h *JobHandler) Create(ctx *gin.Context) {
	type Req struct {
		Name     string `json:"name" binding:"required"`
		Cron     string `json:"cron" binding:"required"`
		Command  string `json:"command" binding:"required"`
		Timeout  int    `json:"timeout"`
		MaxRetry int    `json:"max_retry"`
	}
	var req Req
	if err := ctx.ShouldBindJSON(&req); err != nil {
		ctx.JSON(http.StatusBadRequest, Error(400, "请求参数错误: "+err.Error()))
		return
	}

	// max_retry 原实现收下了却没有传给 service，用户配置的重试次数被静默丢弃
	jobID, err := h.jobService.Create(req.Name, req.Cron, req.Command, req.Timeout, req.MaxRetry)
	if err != nil {
		ctx.JSON(http.StatusBadRequest, Error(400, "创建失败: "+err.Error()))
		return
	}

	job, err := h.jobService.FindByID(jobID)
	if err != nil {
		ctx.JSON(http.StatusOK, Success(gin.H{"id": jobID}))
		return
	}
	ctx.JSON(http.StatusOK, Success(job))
}

func (h *JobHandler) Delete(ctx *gin.Context) {
	jobID, ok := parseIDParam(ctx)
	if !ok {
		return
	}

	if err := h.jobService.Delete(jobID); err != nil {
		ctx.JSON(http.StatusInternalServerError, Error(500, "删除失败: "+err.Error()))
		return
	}
	ctx.JSON(http.StatusOK, Success(fmt.Sprintf("%d  删除成功", jobID)))
}

func (h *JobHandler) FindByID(ctx *gin.Context) {
	jobID, ok := parseIDParam(ctx)
	if !ok {
		return
	}

	job, err := h.jobService.FindByID(jobID)
	if err != nil {
		ctx.JSON(http.StatusNotFound, Error(404, "任务不存在"))
		return
	}
	ctx.JSON(http.StatusOK, Success(job))
}

func (h *JobHandler) Update(ctx *gin.Context) {
	jobID, ok := parseIDParam(ctx)
	if !ok {
		return
	}

	type Req struct {
		Name    string `json:"name" binding:"required"`
		Cron    string `json:"cron" binding:"required"`
		Command string `json:"command" binding:"required"`
		Timeout int    `json:"timeout"`
	}
	var req Req
	if err := ctx.ShouldBindJSON(&req); err != nil {
		ctx.JSON(http.StatusBadRequest, Error(400, "请求参数错误: "+err.Error()))
		return
	}

	if err := h.jobService.Update(jobID, req.Name, req.Cron, req.Command, req.Timeout); err != nil {
		ctx.JSON(http.StatusBadRequest, Error(400, "更新失败: "+err.Error()))
		return
	}
	ctx.JSON(http.StatusOK, Success("更新成功"))
}

// SetEnabled 启用/禁用任务。
// jobs.status 字段此前从未被读写，README 中的"启用/禁用"实际不存在。
func (h *JobHandler) SetEnabled(ctx *gin.Context) {
	jobID, ok := parseIDParam(ctx)
	if !ok {
		return
	}

	type Req struct {
		Enabled *bool `json:"enabled" binding:"required"`
	}
	var req Req
	if err := ctx.ShouldBindJSON(&req); err != nil {
		ctx.JSON(http.StatusBadRequest, Error(400, "请求参数错误: "+err.Error()))
		return
	}

	if err := h.jobService.SetEnabled(jobID, *req.Enabled); err != nil {
		ctx.JSON(http.StatusInternalServerError, Error(500, "操作失败: "+err.Error()))
		return
	}

	action := "已禁用"
	if *req.Enabled {
		action = "已启用"
	}
	ctx.JSON(http.StatusOK, Success(fmt.Sprintf("任务 %d %s", jobID, action)))
}

func (h *JobHandler) GetJobList(ctx *gin.Context) {
	// 使用 DefaultQuery，不传参数时使用默认值
	page, _ := strconv.Atoi(ctx.DefaultQuery("page", "1"))
	pageSize, _ := strconv.Atoi(ctx.DefaultQuery("page_size", "10"))

	// 边界检查
	if page < 1 {
		page = 1
	}
	if pageSize < 1 || pageSize > 100 {
		pageSize = 10
	}

	joblist, total, err := h.jobService.GetJobList(page, pageSize)
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, Error(500, "查询失败"))
		return
	}
	ctx.JSON(http.StatusOK, Success(gin.H{
		"total":   total,
		"page":    page,
		"size":    pageSize,
		"joblist": joblist,
	}))
}

// parseIDParam 解析并校验路径参数 :id，失败时直接写响应并返回 false
func parseIDParam(ctx *gin.Context) (uint, bool) {
	raw := ctx.Param("id")
	if raw == "" {
		ctx.JSON(http.StatusBadRequest, Error(400, "参数不能为空"))
		return 0, false
	}
	id, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		ctx.JSON(http.StatusBadRequest, Error(400, "参数格式错误"))
		return 0, false
	}
	return uint(id), true
}
