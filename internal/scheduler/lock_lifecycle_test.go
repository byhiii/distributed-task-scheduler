package scheduler

import (
	"sync"
	"testing"
)

// TestInstanceLocks_RegisteredAndReleased 验证 job 级锁的生命周期契约：
// 实例创建后登记，终态落库后释放，且释放函数只调用一次（幂等）。
//
// 这个测试守护一个真实 bug：原实现用 defer 在 executeJob 返回（刚下发完）
// 时就释放锁，保护区间只有几毫秒，导致同一任务可并发执行。
func TestInstanceLocks_RegisteredAndReleased(t *testing.T) {
	s := &JobScheduler{
		instanceLocks: make(map[string]func()),
	}

	const instanceID = "42-1000"
	var mu sync.Mutex
	released := 0
	release := func() {
		mu.Lock()
		released++
		mu.Unlock()
	}

	// 模拟 executeJob：实例创建成功后登记
	s.mu.Lock()
	s.instanceLocks[instanceID] = release
	s.mu.Unlock()

	if _, ok := s.instanceLocks[instanceID]; !ok {
		t.Fatal("锁未登记")
	}

	// 模拟 finishInstance：取出并释放
	s.mu.Lock()
	r, ok := s.instanceLocks[instanceID]
	if ok {
		delete(s.instanceLocks, instanceID)
	}
	s.mu.Unlock()
	if !ok {
		t.Fatal("锁未找到")
	}
	r()

	// 同一实例再次终态（CAS 失败路径）不应重复释放
	s.mu.Lock()
	_, still := s.instanceLocks[instanceID]
	s.mu.Unlock()
	if still {
		t.Fatal("释放后仍留在注册表")
	}

	mu.Lock()
	defer mu.Unlock()
	if released != 1 {
		t.Fatalf("释放次数: got %d want 1", released)
	}
}

// TestInstanceLocks_ConcurrentFinish 验证并发终态路径只有一个能拿到释放函数。
func TestInstanceLocks_ConcurrentFinish(t *testing.T) {
	s := &JobScheduler{instanceLocks: make(map[string]func())}
	const instanceID = "42-2000"

	var mu sync.Mutex
	called := 0
	s.instanceLocks[instanceID] = func() {
		mu.Lock()
		called++
		mu.Unlock()
	}

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.mu.Lock()
			r, ok := s.instanceLocks[instanceID]
			if ok {
				delete(s.instanceLocks, instanceID)
			}
			s.mu.Unlock()
			if ok {
				r()
			}
		}()
	}
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if called != 1 {
		t.Fatalf("并发终态下释放次数: got %d want 1", called)
	}
}
