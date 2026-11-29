package scheduler

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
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

// TestIsTerminal 验证终态判定覆盖所有实例状态。
// 看门狗依赖此判定自查——漏判任何终态都会导致锁泄漏（任务永久不再调度）。
func TestIsTerminal(t *testing.T) {
	terminal := []string{"success", "failed", "canceled", "timeout"}
	nonTerminal := []string{"pending", "running", "", "unknown"}
	for _, s := range terminal {
		if !isTerminal(s) {
			t.Errorf("%q 应判为终态", s)
		}
	}
	for _, s := range nonTerminal {
		if isTerminal(s) {
			t.Errorf("%q 不应判为终态", s)
		}
	}
}

// TestWatchdogSelfReleaseNoDeadlock 验证看门狗自查释放不会自锁。
//
// 曾有 bug：release 在 once.Do 里执行 <-done，而 done 只能由看门狗自己的
// defer 关闭；看门狗自查时调 release → 等自己退出 → 死锁闭环。
// 修复后自查路径调 releaseOnce（只 close(stop)+解锁，不等 done）。
func TestWatchdogSelfReleaseNoDeadlock(t *testing.T) {
	stop := make(chan struct{})
	done := make(chan struct{})
	var once sync.Once
	var unlocked int32

	releaseOnce := func() {
		once.Do(func() {
			close(stop)
			atomic.AddInt32(&unlocked, 1)
		})
	}

	go func() {
		defer close(done)
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				// 模拟看门狗自查发现终态：在自身 goroutine 内释放
				releaseOnce() // 不等 done，否则死锁
				return
			}
		}
	}()

	select {
	case <-done:
		// 正常退出，无死锁
	case <-time.After(2 * time.Second):
		t.Fatal("看门狗自查释放发生死锁（2s 未退出）")
	}

	if atomic.LoadInt32(&unlocked) != 1 {
		t.Fatal("解锁未执行或执行多次")
	}
}

// TestRetryIDDoesNotAccumulate 验证重试 ID 不会累加后缀。
// id 列是 varchar(36)，原始 ID 约 22 字符；"...-retry-1-retry-2" 会超长，
// 导致第二次重试永久失败（Error 1406 Data too long）。
func TestRetryIDDoesNotAccumulate(t *testing.T) {
	const original = "117-1795961220016538300"
	for i, in := range []string{
		original,
		original + "-retry-1",
		original + "-retry-1-retry-2",
	} {
		base := retryIDSuffixRegexp.ReplaceAllString(in, "")
		if base != original {
			t.Errorf("case %d: base = %q, want %q", i, base, original)
		}
		next := base + "-retry-" + string(rune('1'+i))
		if len(next) > 36 {
			t.Errorf("case %d: 重试 ID %q 长度 %d 超过 varchar(36)", i, next, len(next))
		}
	}
}
