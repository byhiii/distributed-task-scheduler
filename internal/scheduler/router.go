package scheduler

import (
	"math/rand"
	"time"
)

type Router interface {
	Route(workers []*WorkerConn) *WorkerConn
}

type RandomRouter struct{}

func NewRandomRouter() *RandomRouter {
	rand.Seed(time.Now().Unix())
	return &RandomRouter{}
}

func (r *RandomRouter) Route(workers []*WorkerConn) *WorkerConn {
	if len(workers) == 0 {
		return nil
	}
	index := rand.Intn(len(workers))
	return workers[index]
}
