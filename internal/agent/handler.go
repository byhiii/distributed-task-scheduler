package agent

import (
	"context"
	"net/http"
	"strconv"
	"sync"

	"distributed-task-scheduler/internal/handler"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

// Handler 暴露 Agent Run 的 HTTP 接口。
type Handler struct {
	store   *Store
	runtime *Runtime
	mcp     *MCPHandler
	// running 防止同一 run 被并发执行两次（fencing 的简化版：单进程内互斥）。
	running sync.Map
}

func NewHandler(store *Store, runtime *Runtime, tools *ToolRegistry) *Handler {
	return &Handler{
		store: store, runtime: runtime,
		mcp: NewMCPHandler(tools, store),
	}
}

// MCP 返回 MCP 兼容处理器，供路由层挂载。
func (h *Handler) MCP() *MCPHandler { return h.mcp }

// Create 提交诊断目标并异步执行。
func (h *Handler) Create(c *gin.Context) {
	var req struct {
		Goal string `json:"goal" binding:"required"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, handler.Error(400, "goal 不能为空"))
		return
	}
	run, err := h.store.CreateRun(req.Goal)
	if err != nil {
		c.JSON(http.StatusInternalServerError, handler.Error(500, err.Error()))
		return
	}
	// 异步任务必须用后台 context：request context 会在响应返回后被 Gin 取消，
	// 传给 goroutine 会导致 Agent 执行到一半收到 context canceled 而失败。
	h.launch(context.Background(), run.ID)
	c.JSON(http.StatusOK, handler.Success(run))
}

// Get 查询 run 状态与步骤。
func (h *Handler) Get(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, handler.Error(400, "无效的 run ID"))
		return
	}
	run, err := h.store.GetRun(id)
	if err != nil {
		if err == ErrRunNotFound {
			c.JSON(http.StatusNotFound, handler.Error(404, "run 不存在"))
			return
		}
		c.JSON(http.StatusInternalServerError, handler.Error(500, err.Error()))
		return
	}
	steps, err := h.store.ListSteps(id)
	if err != nil {
		c.JSON(http.StatusInternalServerError, handler.Error(500, err.Error()))
		return
	}
	c.JSON(http.StatusOK, handler.Success(map[string]any{"run": run, "steps": steps}))
}

// GetReport 返回该 run 落库的诊断报告，让 generate_diagnosis_report 的产物可查。
func (h *Handler) GetReport(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, handler.Error(400, "无效的 run ID"))
		return
	}
	reports, err := h.store.GetReport(id)
	if err != nil {
		c.JSON(http.StatusInternalServerError, handler.Error(500, err.Error()))
		return
	}
	c.JSON(http.StatusOK, handler.Success(map[string]any{"run_id": id, "reports": reports}))
}

// Resume 手动触发断点续跑（演示 kill -9 后重启的场景）。
func (h *Handler) Resume(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, handler.Error(400, "无效的 run ID"))
		return
	}
	if err := h.runtime.Resume(context.Background(), id); err != nil {
		c.JSON(http.StatusBadRequest, handler.Error(400, err.Error()))
		return
	}
	run, _ := h.store.GetRun(id)
	c.JSON(http.StatusOK, handler.Success(run))
}

// RecoverRunning 在 scheduler 启动时调用：扫描所有未终结的 run 并续跑。
func (h *Handler) RecoverRunning(ctx context.Context) {
	runs, err := h.store.ListUnfinished()
	if err != nil {
		zap.L().Warn("扫描未完成 run 失败", zap.Error(err))
		return
	}
	for _, run := range runs {
		h.launch(ctx, run.ID)
	}
}

func (h *Handler) launch(ctx context.Context, runID uint64) {
	if _, loaded := h.running.LoadOrStore(runID, true); loaded {
		return
	}
	go func() {
		defer h.running.Delete(runID)
		if err := h.runtime.Execute(ctx, runID); err != nil {
			zap.L().Warn("Agent run 执行失败", zap.Uint64("run_id", runID), zap.Error(err))
			// 兜底落终态：Execute 内部错误（如列名写错、DB 抖动）不能让 run
			// 永远停在 pending——否则客户端永远等不到结果，监控也看不出来。
			if _, finErr := h.store.FinishRun(runID, "failed", err.Error(), 0, 0); finErr != nil {
				zap.L().Error("兜底写入终态失败", zap.Uint64("run_id", runID), zap.Error(finErr))
			}
		}
	}()
}
