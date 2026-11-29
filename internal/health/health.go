// Package health 提供就绪探针：用于容器编排判断实例是否可以接收流量。
//
// 与存活探针（进程还在不在）不同，就绪探针要回答的是"依赖是否可用"。
// 容器编排据此决定是否把实例接入负载均衡，因此必须真实检查下游依赖，
// 而不是简单返回 200。
package health

import (
	"context"
	"net/http"
	"time"

	"distributed-task-scheduler/internal/database"

	"github.com/gin-gonic/gin"
)

// ComponentStatus 单个依赖的健康状态
type ComponentStatus struct {
	OK      bool   `json:"ok"`
	Latency string `json:"latency"`
	Error   string `json:"error,omitempty"`
}

// Response 就绪探针响应体
type Response struct {
	Status     string                     `json:"status"`
	Components map[string]ComponentStatus `json:"components"`
	Workers    int                        `json:"workers_online"`
}

// WorkerCounter 由调度层实现，用于上报在线 Worker 数量
type WorkerCounter interface {
	OnlineCount() int
}

// Handler 构造 /readyz 的 gin 处理函数
func Handler(counter WorkerCounter) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
		defer cancel()

		components := map[string]ComponentStatus{
			"mysql": checkMySQL(ctx),
			"redis": checkRedis(ctx),
		}

		ready := true
		for _, comp := range components {
			if !comp.OK {
				ready = false
				break
			}
		}

		status := http.StatusOK
		state := "ready"
		if !ready {
			status = http.StatusServiceUnavailable
			state = "not_ready"
		}

		resp := Response{Status: state, Components: components}
		if counter != nil {
			resp.Workers = counter.OnlineCount()
		}
		c.JSON(status, resp)
	}
}

// ConnChecker 由 Worker 实现，用于上报与 Scheduler 的连接状态
type ConnChecker func() bool

// WorkerHandler 构造 Worker 的 /readyz 处理函数。
//
// Worker 的健康语义与 Scheduler 不同：它没有下游数据库依赖，
// 唯一的关键状态是"是否已与 Scheduler 建立连接"。未连接时返回 503，
// 让容器编排能够发现掉线的 Worker 而不是误判为健康。
func WorkerHandler(conn ConnChecker, workerID string) gin.HandlerFunc {
	return func(c *gin.Context) {
		connected := conn != nil && conn()

		status := http.StatusOK
		state := "ready"
		if !connected {
			status = http.StatusServiceUnavailable
			state = "not_ready"
		}

		c.JSON(status, gin.H{
			"status":     state,
			"worker_id":  workerID,
			"connected":  connected,
			"scheduler":  "见 worker 日志中的 scheduler_addr",
			"checked_at": time.Now().Format(time.RFC3339),
		})
	}
}

func checkMySQL(ctx context.Context) ComponentStatus {
	if database.DB == nil {
		return ComponentStatus{OK: false, Error: "未初始化"}
	}
	sqlDB, err := database.DB.DB()
	if err != nil {
		return ComponentStatus{OK: false, Error: err.Error()}
	}

	start := time.Now()
	if err := sqlDB.PingContext(ctx); err != nil {
		return ComponentStatus{OK: false, Latency: time.Since(start).String(), Error: err.Error()}
	}
	return ComponentStatus{OK: true, Latency: time.Since(start).String()}
}

func checkRedis(ctx context.Context) ComponentStatus {
	if database.RDB == nil {
		return ComponentStatus{OK: false, Error: "未初始化"}
	}

	start := time.Now()
	if err := database.RDB.Ping(ctx).Err(); err != nil {
		return ComponentStatus{OK: false, Latency: time.Since(start).String(), Error: err.Error()}
	}
	return ComponentStatus{OK: true, Latency: time.Since(start).String()}
}
