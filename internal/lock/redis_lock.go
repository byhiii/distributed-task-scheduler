package lock

import (
	"context"
	"distributed-task-scheduler/internal/database"
	"fmt"
	"time"
)

func TryLock(ctx context.Context, key, value string, expire time.Duration) (bool, error) {
	sucess, err := database.RDB.SetNX(ctx, key, value, expire).Result()
	if err != nil {
		return false, err
	}
	return sucess, nil
}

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
	return result.(int64) == 1, nil
}

func GenerateLockKey(jobID uint) string {
	return fmt.Sprintf("lock:job:%d", jobID)
}
