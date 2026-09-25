package worker

import (
	"testing"
	"time"
)

// TestRetryStrategy_指数退避与上限 验证断线重连的退避曲线。
// 退避是必要的：Scheduler 长时间不可用时，固定间隔的密集重连会持续消耗
// 两端资源并刷满日志。
func TestRetryStrategy_指数退避与上限(t *testing.T) {
	r := RetryStrategy{Initial: time.Second, Max: 8 * time.Second, Factor: 2}

	want := []time.Duration{
		1 * time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		8 * time.Second, // 到达上限后保持
		8 * time.Second,
	}

	for attempt, expected := range want {
		if got := r.Next(attempt); got != expected {
			t.Errorf("第 %d 次重连等待应为 %v，实际 %v", attempt+1, expected, got)
		}
	}
}

// TestRetryStrategy_退避单调不减 保证等待时间不会出现回退导致重连风暴
func TestRetryStrategy_退避单调不减(t *testing.T) {
	r := DefaultRetry()

	prev := time.Duration(0)
	for attempt := 0; attempt < 30; attempt++ {
		got := r.Next(attempt)
		if got < prev {
			t.Fatalf("第 %d 次等待 %v 小于上一次 %v，退避应单调不减", attempt, got, prev)
		}
		if got > r.Max {
			t.Fatalf("第 %d 次等待 %v 超过上限 %v", attempt, got, r.Max)
		}
		prev = got
	}
}

// TestDefaultRetry_有上限 确保默认策略不会无限增长
func TestDefaultRetry_有上限(t *testing.T) {
	r := DefaultRetry()
	if r.Max <= 0 {
		t.Fatal("默认策略必须设置等待上限")
	}
	if r.Initial <= 0 {
		t.Fatal("首次重连等待必须为正")
	}
	if r.Factor <= 1 {
		t.Fatal("退避倍率应大于 1，否则不是退避")
	}
	if got := r.Next(100); got != r.Max {
		t.Fatalf("足够多次重试后应稳定在上限 %v，实际 %v", r.Max, got)
	}
}

// TestNewClient_填充默认值 避免零值配置导致忙轮询
func TestNewClient_填充默认值(t *testing.T) {
	c := NewClient(Config{WorkerID: "w"}, SysExecutor{})

	if c.cfg.DialTimeout <= 0 {
		t.Error("DialTimeout 应被填充默认值，否则连接会无限等待")
	}
	if c.cfg.Retry.Initial <= 0 || c.cfg.Retry.Max <= 0 {
		t.Error("Retry 应被填充默认值，否则退避策略失效")
	}
}
