package scheduler

import (
	"sync"
	"time"

	"distributed-task-scheduler/internal/api"
	"distributed-task-scheduler/internal/metrics"

	"go.uber.org/zap"
)

type WorkerConn struct {
	WorkerID string
	Stream   api.SchedulerService_ConnectServer
	SendCh   chan *api.SchedulerMessage

	// lastSeen 由收包循环写入、心跳巡检 goroutine 读取，用 mu 保护
	mu       sync.RWMutex
	lastSeen time.Time
}

// Touch 记录最近一次收到该 Worker 消息的时间
func (c *WorkerConn) Touch() {
	c.mu.Lock()
	c.lastSeen = time.Now()
	c.mu.Unlock()
}

// LastSeen 返回最近一次收到该 Worker 消息的时间
func (c *WorkerConn) LastSeen() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.lastSeen
}

type Registry struct {
	mu      sync.RWMutex           //并发安全
	workers map[string]*WorkerConn //存储连接
}

func NewRegistry() *Registry {
	return &Registry{
		workers: make(map[string]*WorkerConn),
	}
}

// RegisterOrReplace 注册 Worker 连接。
//
// 同一 worker_id 重复连接时顶掉旧连接：Worker 重启后的新连接可能先于旧连接的
// TCP 超时到达，若不作区分，旧连接后续的退出流程会把新连接一并删除，
// 同时让在线 Worker 计数持续漂移。
// 返回值 replaced 为 true 表示这是顶替而非新增，此时不累加在线计数。
func (r *Registry) RegisterOrReplace(workerID string, stream api.SchedulerService_ConnectServer) (conn *WorkerConn, replaced bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	_, replaced = r.workers[workerID]

	conn = &WorkerConn{
		WorkerID: workerID,
		Stream:   stream,
		SendCh:   make(chan *api.SchedulerMessage, 100),
		lastSeen: time.Now(),
	}
	r.workers[workerID] = conn

	if replaced {
		zap.L().Warn("Worker ID 重复注册，已顶替旧连接", zap.String("worker_id", workerID))
		return conn, true
	}

	metrics.WorkerOnlineCount.Inc() // 在线数 +1
	return conn, false
}

// UnRegisterIfCurrent 仅当 map 中仍是当前这条连接时才摘除，避免旧连接的
// 退出流程误删顶替它的新连接；重复调用是幂等的，不会让在线计数变负。
func (r *Registry) UnRegisterIfCurrent(workerID string, conn *WorkerConn) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if cur, ok := r.workers[workerID]; !ok || cur != conn {
		return
	}
	delete(r.workers, workerID)
	metrics.WorkerOnlineCount.Dec()
}

// Get 根据 WorkerID 获取连接
func (r *Registry) Get(workerID string) *WorkerConn {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.workers[workerID]
}

// GetAll 返回当前所有在线连接的快照
func (r *Registry) GetAll() []*WorkerConn {
	r.mu.RLock()
	defer r.mu.RUnlock()

	conns := make([]*WorkerConn, 0, len(r.workers))
	for _, conn := range r.workers {
		conns = append(conns, conn)
	}
	return conns
}

// OnlineCount 返回当前在线 Worker 数量，供就绪探针使用
func (r *Registry) OnlineCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.workers)
}

// StartHeartbeatWatch 心跳巡检：超过 offlineAfter 未收到任何消息的 Worker
// 视为离线（进程假死、网络分区时 TCP 不会及时断开），主动摘除并记日志。
func (r *Registry) StartHeartbeatWatch(interval, offlineAfter time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		zap.L().Info("心跳巡检已启动",
			zap.Duration("interval", interval),
			zap.Duration("offline_after", offlineAfter))

		for range ticker.C {
			for _, id := range r.reapStale(offlineAfter) {
				zap.L().Warn("Worker 心跳超时，判定离线", zap.String("worker_id", id))
			}
		}
	}()
}

// reapStale 摘除心跳超时的连接并返回其 worker_id。
// Go 允许在 range 迭代 map 时删除当前元素，因此这里无需先收集再删除。
func (r *Registry) reapStale(offlineAfter time.Duration) []string {
	now := time.Now()

	r.mu.Lock()
	defer r.mu.Unlock()

	var stale []string
	for id, conn := range r.workers {
		if now.Sub(conn.LastSeen()) <= offlineAfter {
			continue
		}
		delete(r.workers, id)
		metrics.WorkerOnlineCount.Dec()
		stale = append(stale, id)
	}
	return stale
}
