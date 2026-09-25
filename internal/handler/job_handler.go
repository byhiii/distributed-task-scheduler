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
	err := ctx.ShouldBindJSON(&req)
	if err != nil {
		ctx.JSON(http.StatusBadRequest, Error(400, "请求参数错误"))
		return
	}
	err = h.jobService.Create(req.Name, req.Cron, req.Command, req.Timeout)
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, Error(500, "创建失败"))
		return
	}
	ctx.JSON(http.StatusOK, Success(req))
}

func (h *JobHandler) Delete(ctx *gin.Context) {
	jobIDstr := ctx.Param("id")
	if jobIDstr == "" {
		ctx.JSON(http.StatusBadRequest, Error(400, "删除参数不能为空"))
		return
	}
	jobID, err := strconv.ParseUint(jobIDstr, 10, 64)
	if err != nil {
		ctx.JSON(http.StatusBadRequest, Error(400, "删除参数格式错误"))
		return
	}
	err = h.jobService.Delete(uint(jobID))
	if err != nil {
		ctx.JSON(500, Error(500, "删除失败"))
		return
	}
	ctx.JSON(http.StatusOK, Success(fmt.Sprintf("%d  删除成功", jobID)))
}

func (h *JobHandler) FindByID(ctx *gin.Context) {
	jobIDstr := ctx.Param("id")
	if jobIDstr == "" {
		ctx.JSON(http.StatusBadRequest, Error(400, "查询参数不能为空"))
		return
	}
	jobID, err := strconv.ParseUint(jobIDstr, 10, 64)
	if err != nil {
		ctx.JSON(http.StatusBadRequest, Error(400, "查询参数格式错误"))
		return
	}
	job, err := h.jobService.FindByID(uint(jobID))
	if err != nil {
		ctx.JSON(500, Error(500, "查询失败"))
		return
	}
	ctx.JSON(200, Success(job))
}

func (h *JobHandler) Update(ctx *gin.Context) {
	jobIDstr := ctx.Param("id")
	if jobIDstr == "" {
		ctx.JSON(http.StatusBadRequest, Error(400, "更新参数不能为空"))
		return
	}
	jobID, err := strconv.ParseUint(jobIDstr, 10, 64)
	if err != nil {
		ctx.JSON(http.StatusBadRequest, Error(400, "更新参数格式错误"))
		return
	}
	type Req struct {
		Name    string `json:"name" binding:"required"`
		Cron    string `json:"cron" binding:"required"`
		Command string `json:"command" binding:"required"`
		Timeout int    `json:"timeout"`
	}
	var req Req
	err = ctx.ShouldBindJSON(&req)
	if err != nil {
		ctx.JSON(http.StatusBadRequest, Error(400, "请求参数错误"))
		return
	}
	err = h.jobService.Update(uint(jobID), req.Name, req.Cron, req.Command, req.Timeout)
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, Error(500, "更新失败"))
		return
	}
	ctx.JSON(http.StatusOK, Success("更新成功"))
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
		ctx.JSON(500, Error(500, "查询失败"))
		return
	}
	ctx.JSON(200, Success(gin.H{
		"total":   total,
		"joblist": joblist,
	}))
}
