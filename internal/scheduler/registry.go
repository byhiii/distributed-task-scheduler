package scheduler

import (
	"distributed-task-scheduler/internal/api"
	"distributed-task-scheduler/internal/metrics"
	"sync"
)

type WorkerConn struct {
	WorkerID string
	Stream   api.SchedulerService_ConnectServer
	SendCh   chan *api.SchedulerMessage
}

type Registry struct {
	mu      sync.RWMutex           //并发安全
	workers map[string]*WorkerConn //存储连接
}

func (r *Registry) Register(workerid string, stream api.SchedulerService_ConnectServer) *WorkerConn {
	r.mu.Lock()
	defer r.mu.Unlock()

	conn := &WorkerConn{
		WorkerID: workerid,
		Stream:   stream,
		SendCh:   make(chan *api.SchedulerMessage, 100),
	}

	r.workers[workerid] = conn
	metrics.WorkerOnlineCount.Inc() // 在线数 +1
	return conn
}

func NewRegistry() *Registry {
	return &Registry{
		workers: make(map[string]*WorkerConn),
	}
}

func (r *Registry) UnRegister(workerid string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.workers, workerid)
	metrics.WorkerOnlineCount.Dec() // 在线数 -1
}

// Get 根据 WorkerID 获取连接
func (r *Registry) Get(workerID string) *WorkerConn {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.workers[workerID]
}

func (r *Registry) GetAll() []*WorkerConn {
	r.mu.RLock()
	defer r.mu.RUnlock()
	conns := make([]*WorkerConn, 0, len(r.workers))
	for _, conn := range r.workers {
		conns = append(conns, conn)
	}
	return conns
}
