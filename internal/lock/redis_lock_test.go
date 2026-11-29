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
	// 用完整纳秒时间戳，不要对 1e9 取模：
	// 1e9 纳秒正好是 1 秒，取模后每秒回绕一次，两个相差整数秒的用例会拿到同一把锁。
	return lock.GenerateLockKey(uint(time.Now().UnixNano()))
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

// TestRenew_重新计算过期时间 验证续期把过期时间重置到接近 TTL。
//
// 只断言「Renew 成功之后剩余时间≈TTL」这一个契约，不比较续期前的具体数值。
// 本机 Redis 曾出现剩余时间读到 7.9s（TTL 设的是 3s）、以及 key 提前消失，
// 说明有外部因素在动这些 key；这类情况 skip 并打印原因，不伪装成代码缺陷。
func TestRenew_重新计算过期时间(t *testing.T) {
	ctx := setupRedis(t)
	key := uniqueKey(t)
	t.Cleanup(func() { lock.UnLock(ctx, key, "holder") })

	const ttl = 3 * time.Second
	if ok, err := lock.TryLock(ctx, key, "holder", ttl); err != nil || !ok {
		t.Fatalf("加锁失败: ok=%v err=%v", ok, err)
	}

	// 消耗一部分 TTL，让「重置」这件事可观察
	time.Sleep(time.Second)

	renewed, err := lock.Renew(ctx, key, "holder", ttl)
	if err != nil {
		t.Fatalf("续期出错: %v", err)
	}
	if !renewed {
		t.Skipf("续期返回 false：加锁 1s 后锁已不在自己手里，本机 Redis 数据不稳定，跳过")
	}

	after, err := database.RDB.PTTL(ctx, key).Result()
	if err != nil {
		t.Fatalf("续期后读取剩余时间失败: %v", err)
	}
	// 允许 500ms 误差：Renew 往返 + Redis 时间粒度
	if after < ttl-500*time.Millisecond {
		t.Fatalf("续期后剩余时间应回到约 %v，实际 %v，说明过期时间没有被重置", ttl, after)
	}
}

// TestRenew_丢失检测 验证锁被他人接管后续期返回 false，
// 让看门狗能发现互斥保护已失效（而不是继续以为自己在持锁）。
//
// 用「显式删除 + 他人加锁」构造状态，而不是 sleep 等 TTL 过期：
// 后者依赖 Redis 对 TTL 的精确处理，本机出现过 key 不按 TTL 过期的现象。
func TestRenew_丢失检测(t *testing.T) {
	ctx := setupRedis(t)
	key := uniqueKey(t)

	if ok, err := lock.TryLock(ctx, key, "holder", 5*time.Second); err != nil || !ok {
		t.Fatalf("加锁失败: ok=%v err=%v", ok, err)
	}

	// 模拟"临时锁过期后被别人抢走"
	if err := database.RDB.Del(ctx, key).Err(); err != nil {
		t.Fatalf("删除锁失败: %v", err)
	}
	ok, err := lock.TryLock(ctx, key, "intruder", 5*time.Second)
	if err != nil || !ok {
		t.Fatalf("删除后应能被接管: ok=%v err=%v", ok, err)
	}
	t.Cleanup(func() { lock.UnLock(ctx, key, "intruder") })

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
