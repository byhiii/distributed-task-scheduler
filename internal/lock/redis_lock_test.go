package lock_test

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"distributed-task-scheduler/internal/config"
	"distributed-task-scheduler/internal/database"
	"distributed-task-scheduler/internal/lock"
)

// setupRedis 连接本地 Redis；不可用时跳过测试而不是失败，
// 保证没有 Redis 的环境（如 CI）也能执行 go test ./...
func setupRedis(t *testing.T) context.Context {
	t.Helper()

	addr := os.Getenv("DTS_TEST_REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	if err := database.InitRedis(config.RedisConfig{Addr: addr}); err != nil {
		t.Skipf("跳过：Redis 不可用 (%v)", err)
	}
	return context.Background()
}

func uniqueKey(t *testing.T) string {
	t.Helper()
	// 用纳秒时间戳隔离用例，避免并发测试互相干扰
	return lock.GenerateLockKey(uint(time.Now().UnixNano() % 1_000_000_000))
}

// TestTryLock_互斥 验证同一把锁只能被一个持有者获取
func TestTryLock_互斥(t *testing.T) {
	ctx := setupRedis(t)
	key := uniqueKey(t)

	ok, err := lock.TryLock(ctx, key, "holder-a", 5*time.Second)
	if err != nil {
		t.Fatalf("首次加锁出错: %v", err)
	}
	if !ok {
		t.Fatal("首次加锁应成功")
	}
	t.Cleanup(func() { lock.UnLock(ctx, key, "holder-a") })

	// 另一个持有者必须失败
	ok, err = lock.TryLock(ctx, key, "holder-b", 5*time.Second)
	if err != nil {
		t.Fatalf("二次加锁出错: %v", err)
	}
	if ok {
		t.Fatal("锁已被持有，二次加锁必须失败")
	}
}

// TestUnLock_只删自己的锁 验证 Lua 脚本的持有者校验：
// 持有者不匹配时不能删除他人的锁，这是"原子释放"的核心语义
func TestUnLock_只删自己的锁(t *testing.T) {
	ctx := setupRedis(t)
	key := uniqueKey(t)

	if ok, err := lock.TryLock(ctx, key, "owner", 30*time.Second); err != nil || !ok {
		t.Fatalf("加锁失败: ok=%v err=%v", ok, err)
	}
	t.Cleanup(func() { lock.UnLock(ctx, key, "owner") })

	// 冒充者尝试释放：必须失败
	deleted, err := lock.UnLock(ctx, key, "impostor")
	if err != nil {
		t.Fatalf("释放出错: %v", err)
	}
	if deleted {
		t.Fatal("冒充者不应能删除他人的锁")
	}

	// 锁应仍然存在，真正的持有者仍能续期
	renewed, err := lock.Renew(ctx, key, "owner", 30*time.Second)
	if err != nil {
		t.Fatalf("续期出错: %v", err)
	}
	if !renewed {
		t.Fatal("锁被他人的释放操作误删了")
	}

	// 真正持有者释放应成功
	deleted, err = lock.UnLock(ctx, key, "owner")
	if err != nil {
		t.Fatalf("持有者释放出错: %v", err)
	}
	if !deleted {
		t.Fatal("持有者应能释放自己的锁")
	}
}

// TestLock_TTL过期后可被抢占 验证锁会过期，不会因持锁方崩溃而永久死锁
func TestLock_TTL过期后可被抢占(t *testing.T) {
	ctx := setupRedis(t)
	key := uniqueKey(t)

	if ok, err := lock.TryLock(ctx, key, "crashed-holder", 300*time.Millisecond); err != nil || !ok {
		t.Fatalf("加锁失败: ok=%v err=%v", ok, err)
	}

	// TTL 未到时不可抢占
	if ok, _ := lock.TryLock(ctx, key, "newcomer", time.Second); ok {
		t.Fatal("TTL 未过期时不应能抢占")
	}

	time.Sleep(500 * time.Millisecond)

	// TTL 过期后应可抢占——这是"防死锁"的保证
	ok, err := lock.TryLock(ctx, key, "newcomer", 5*time.Second)
	if err != nil {
		t.Fatalf("过期后加锁出错: %v", err)
	}
	if !ok {
		t.Fatal("TTL 过期后应能抢占，否则持锁方崩溃会导致永久死锁")
	}
	t.Cleanup(func() { lock.UnLock(ctx, key, "newcomer") })
}

// TestRenew_续期与丢失检测 验证看门狗依赖的两个语义：
// 持锁者能续期延长存活；锁被他人接管后续期必须返回 false 让调用方感知
func TestRenew_续期与丢失检测(t *testing.T) {
	ctx := setupRedis(t)
	key := uniqueKey(t)

	// 续期间隔（500ms）要明显小于 TTL（5s），留出 4.5s 余量。
	// 曾因 TTL=1s / 间隔=150ms 余量仅 850ms，Redis 往返 + goroutine 调度抖动
	// 导致约 30% 概率偶发失败（TTL 读到 -2ns 锁已消失）。放大余量消除 flaky。
	const ttl = 5 * time.Second
	const renewEvery = 500 * time.Millisecond

	if ok, err := lock.TryLock(ctx, key, "holder", ttl); err != nil || !ok {
		t.Fatalf("加锁失败: ok=%v err=%v", ok, err)
	}

	// 持续续期到超过原始 TTL（7s > 5s），验证锁的存活时间被不断延长。
	// 用时间驱动循环而不是固定次数：改 TTL 时不会破坏"超过一个 TTL"的前提。
	var lastRenew time.Time
	deadline := time.Now().Add(ttl + 2*time.Second)
	for i := 1; time.Now().Before(deadline); i++ {
		time.Sleep(renewEvery)
		renewed, err := lock.Renew(ctx, key, "holder", ttl)
		if err != nil {
			t.Fatalf("第 %d 次续期出错: %v", i, err)
		}
		if !renewed {
			t.Fatalf("第 %d 次续期失败，锁不应提前过期", i)
		}
		lastRenew = time.Now()
	}

	// 最近一次续期距现在不应超过 TTL，锁仍应被持有
	if time.Since(lastRenew) > ttl {
		t.Fatal("测试自身超时，续期间隔设置不合理")
	}
	if ok, _ := lock.TryLock(ctx, key, "intruder", 5*time.Second); ok {
		t.Fatal("持续续期期间不应能抢占")
	}

	// 停止续期并等锁过期，由新持有者接管
	time.Sleep(ttl + 300*time.Millisecond)
	if ok, _ := lock.TryLock(ctx, key, "intruder", 5*time.Second); !ok {
		t.Fatal("停止续期且 TTL 过后应可被接管")
	}
	t.Cleanup(func() { lock.UnLock(ctx, key, "intruder") })

	// 原持有者续期必须失败，从而让看门狗能检测到互斥保护已失效
	renewed, err := lock.Renew(ctx, key, "holder", 5*time.Second)
	if err != nil {
		t.Fatalf("丢失后的续期调用出错: %v", err)
	}
	if renewed {
		t.Fatal("锁已被他人持有，续期必须返回 false")
	}
}

// TestTryLock_并发只有一个成功 验证高并发抢锁时不会出现两个赢家
func TestTryLock_并发只有一个成功(t *testing.T) {
	ctx := setupRedis(t)
	key := uniqueKey(t)

	const goroutines = 50
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		winners []string
	)

	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func(n int) {
			defer wg.Done()
			value := string(rune('A' + n%26))
			ok, err := lock.TryLock(ctx, key, value, 5*time.Second)
			if err != nil {
				return
			}
			if ok {
				mu.Lock()
				winners = append(winners, value)
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	t.Cleanup(func() { lock.UnLock(ctx, key, "A") })

	if len(winners) != 1 {
		t.Fatalf("并发抢锁应恰好有 1 个赢家，实际 %d 个: %v", len(winners), winners)
	}
}

// TestRenew_亚秒TTL不删锁 回归测试：Renew 必须用 PEXPIRE + 毫秒。
// 旧实现用 EXPIRE + int(expire.Seconds())，传 500ms 会截断成 0，
// Redis 的 EXPIRE key 0 立即删除锁，但 Lua 返回 1 伪装成续期成功。
func TestRenew_亚秒TTL不删锁(t *testing.T) {
	ctx := setupRedis(t)
	key := uniqueKey(t)

	// 用较长 TTL 加锁，再用亚秒 TTL 续期——验证续期值不被截断。
	if ok, err := lock.TryLock(ctx, key, "holder", 10*time.Second); err != nil || !ok {
		t.Fatalf("加锁失败: ok=%v err=%v", ok, err)
	}
	renewed, err := lock.Renew(ctx, key, "holder", 500*time.Millisecond)
	if err != nil {
		t.Fatalf("续期出错: %v", err)
	}
	if !renewed {
		t.Fatal("续期应返回 true")
	}

	// 关键断言：锁必须还在，且 TTL 接近 500ms 而不是被删（0/-2）。
	ttl, err := database.RDB.PTTL(ctx, key).Result()
	if err != nil {
		t.Fatalf("查询 TTL 失败: %v", err)
	}
	if ttl <= 0 {
		t.Fatalf("亚秒 TTL 续期不应删除锁: PTTL=%d", ttl)
	}
	if ttl > 600*time.Millisecond {
		t.Fatalf("续期 TTL 应接近 500ms，实际 %s", ttl)
	}
	t.Logf("亚秒续期正确: PTTL=%s", ttl)
	t.Cleanup(func() { lock.UnLock(ctx, key, "holder") })
}
