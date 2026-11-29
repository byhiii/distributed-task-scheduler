package lock

import (
	"context"
	"errors"
	"fmt"
	"time"

	"distributed-task-scheduler/internal/database"
)

// ErrLockLost 表示续期时发现锁已不属于自己（已过期并被他人获取）
var ErrLockLost = errors.New("分布式锁已丢失")

func TryLock(ctx context.Context, key, value string, expire time.Duration) (bool, error) {
	success, err := database.RDB.SetNX(ctx, key, value, expire).Result()
	if err != nil {
		return false, err
	}
	return success, nil
}

// UnLock 释放锁：Lua 脚本保证"校验持有者 + 删除"的原子性，避免误删他人的锁
func UnLock(ctx context.Context, key, value string) (bool, error) {
	luaScript := `
	        if redis.call("get",KEYS[1])==ARGV[1] then
	                    return redis.call("del",KEYS[1])
	        else
	           return 0
	        end`
	result, err := database.RDB.Eval(ctx, luaScript, []string{key}, value).Result()
	if err != nil {
		return false, err
	}
	n, ok := result.(int64)
	if !ok {
		return false, fmt.Errorf("释放锁返回值类型异常: %T", result)
	}
	return n == 1, nil
}

// Renew 续期：同样用 Lua 保证"校验持有者 + 延长过期时间"的原子性。
//
// 为什么必须续期：SETNX 的过期时间只能设置一次，若持锁时间超过 TTL，
// 锁会被 Redis 自动删除，此时持锁方仍以为自己在持锁，而其他实例已经能
// 重新获取同一把锁 —— 互斥保证被静默破坏。定时任务的实际执行时长不可
// 预知（命令可能是任意脚本），因此需要看门狗周期性续期。
func Renew(ctx context.Context, key, value string, expire time.Duration) (bool, error) {
	// 必须用 PEXPIRE（毫秒）而不是 EXPIRE（秒）：
	// 若调用方传亚秒 TTL（如 500ms），int(expire.Seconds()) 截断为 0，
	// 而 Redis 的 EXPIRE key 0 等价于立即删除锁——锁被静默删掉，
	// 但 Lua 返回 1，调用方以为续期成功，互斥保证被破坏。
	luaScript := `
	        if redis.call("get",KEYS[1])==ARGV[1] then
	                    return redis.call("pexpire",KEYS[1],ARGV[2])
	        else
	           return 0
	        end`
	result, err := database.RDB.Eval(ctx, luaScript, []string{key}, value, expire.Milliseconds()).Result()
	if err != nil {
		return false, err
	}
	n, ok := result.(int64)
	if !ok {
		return false, fmt.Errorf("续期返回值类型异常: %T", result)
	}
	return n == 1, nil
}

func GenerateLockKey(jobID uint) string {
	return fmt.Sprintf("lock:job:%d", jobID)
}
