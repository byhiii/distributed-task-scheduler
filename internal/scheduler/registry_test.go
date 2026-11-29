package scheduler

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"distributed-task-scheduler/internal/api"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// fakeStream 实现 gRPC 双向流的服务端接口。
// 内嵌的 grpc.ServerStream 接口为 nil，仅用于满足方法集；
// 未实现的方法在测试中被调用会 panic，从而暴露测试覆盖的缺口。
type fakeStream struct {
	grpc.ServerStream

	mu     sync.Mutex
	sent   int
	failAt int // 第几次 Send 开始返回错误（0 表示不失败）
}

func (f *fakeStream) Send(*api.SchedulerMessage) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sent++
	if f.failAt > 0 && f.sent >= f.failAt {
		return fmt.Errorf("模拟发送失败")
	}
	return nil
}

func (f *fakeStream) Recv() (*api.WorkerMessage, error) {
	return nil, fmt.Errorf("未使用")
}

func (f *fakeStream) Context() context.Context { return context.Background() }

func (f *fakeStream) SendMsg(any) error { return nil }
func (f *fakeStream) RecvMsg(any) error { return nil }

func (f *fakeStream) SetHeader(metadata.MD) error  { return nil }
func (f *fakeStream) SendHeader(metadata.MD) error { return nil }
func (f *fakeStream) SetTrailer(metadata.MD)       {}

// sentCount 读取已发送消息数（加锁避免与 sendLoop 竞争）
func (f *fakeStream) sentCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sent
}

// TestRegisterOrReplace_重复注册只计一次在线数
// 原实现用 map 直接覆盖且无条件 Inc，重复注册会让在线 Worker 计数持续漂移
func TestRegisterOrReplace_重复注册只计一次在线数(t *testing.T) {
	r := NewRegistry()

	first, replaced := r.RegisterOrReplace("worker-1", &fakeStream{})
	if replaced {
		t.Fatal("首次注册不应标记为顶替")
	}
	if first == nil {
		t.Fatal("首次注册应返回连接")
	}

	second, replaced := r.RegisterOrReplace("worker-1", &fakeStream{})
	if !replaced {
		t.Fatal("同一 ID 再次注册应标记为顶替")
	}
	if second == first {
		t.Fatal("重复注册应返回新的连接对象")
	}
	if got := r.Get("worker-1"); got != second {
		t.Fatal("注册表应指向最新连接")
	}
	if n := len(r.GetAll()); n != 1 {
		t.Fatalf("同一 ID 只应保留 1 条连接，实际 %d", n)
	}
}

// TestUnRegisterIfCurrent_旧连接不能误删新连接
// 这是重复注册场景下最容易出错的地方：Worker 重启后旧连接的退出流程
// 若不加判断地 delete，会把刚建立的新连接一并摘除。
func TestUnRegisterIfCurrent_旧连接不能误删新连接(t *testing.T) {
	r := NewRegistry()

	oldConn, _ := r.RegisterOrReplace("worker-1", &fakeStream{})
	newConn, _ := r.RegisterOrReplace("worker-1", &fakeStream{})

	// 旧连接的退出流程
	r.UnRegisterIfCurrent("worker-1", oldConn)

	if got := r.Get("worker-1"); got != newConn {
		t.Fatal("旧连接退出不应删除新连接")
	}

	// 新连接退出后应被摘除
	r.UnRegisterIfCurrent("worker-1", newConn)
	if got := r.Get("worker-1"); got != nil {
		t.Fatal("当前连接退出后应被摘除")
	}
	if n := len(r.GetAll()); n != 0 {
		t.Fatalf("全部退出后注册表应为空，实际 %d", n)
	}
}

// TestUnRegisterIfCurrent_重复调用幂等
// 在线计数是 Gauge，重复 Dec 会让指标变成负数并永久失真
func TestUnRegisterIfCurrent_重复调用幂等(t *testing.T) {
	r := NewRegistry()
	conn, _ := r.RegisterOrReplace("worker-1", &fakeStream{})

	for i := 0; i < 5; i++ {
		r.UnRegisterIfCurrent("worker-1", conn)
	}

	if got := r.Get("worker-1"); got != nil {
		t.Fatal("重复注销后连接应已摘除")
	}
	if n := len(r.GetAll()); n != 0 {
		t.Fatalf("注册表应为空，实际 %d", n)
	}

	// 注销不存在的 ID 不应 panic
	r.UnRegisterIfCurrent("never-existed", conn)
}

// TestReapStale_只摘除心跳超时的连接
// 心跳巡检是进程假死（TCP 未断开）场景下唯一的离线发现手段
func TestReapStale_只摘除心跳超时的连接(t *testing.T) {
	r := NewRegistry()

	fresh, _ := r.RegisterOrReplace("fresh", &fakeStream{})
	stale, _ := r.RegisterOrReplace("stale", &fakeStream{})

	// 把 stale 的 lastSeen 手工推回到很久以前
	stale.mu.Lock()
	stale.lastSeen = time.Now().Add(-time.Hour)
	stale.mu.Unlock()

	reaped := r.reapStale(10 * time.Second)

	if len(reaped) != 1 || reaped[0] != "stale" {
		t.Fatalf("应只摘除 stale，实际 %v", reaped)
	}
	if r.Get("stale") != nil {
		t.Fatal("超时连接应被摘除")
	}
	if r.Get("fresh") != fresh {
		t.Fatal("心跳正常的连接不应被摘除")
	}
}

// TestTouch_更新心跳时间 验证收到任意消息都会刷新 lastSeen
func TestTouch_更新心跳时间(t *testing.T) {
	conn, _ := NewRegistry().RegisterOrReplace("w", &fakeStream{})

	conn.mu.Lock()
	conn.lastSeen = time.Now().Add(-time.Hour)
	conn.mu.Unlock()

	conn.Touch()

	if age := time.Since(conn.LastSeen()); age > time.Second {
		t.Fatalf("Touch 后 lastSeen 应为当前时间，实际已过去 %v", age)
	}
}

// TestRegistry_并发注册与注销 配合 -race 检测数据竞争
func TestRegistry_并发注册与注销(t *testing.T) {
	r := NewRegistry()

	const workers = 20
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			id := fmt.Sprintf("worker-%d", n%5)

			conn, _ := r.RegisterOrReplace(id, &fakeStream{})
			r.Get(id)
			r.GetAll()
			conn.Touch()
			conn.LastSeen()
			r.UnRegisterIfCurrent(id, conn)
		}(i)
	}
	wg.Wait()

	// 最终状态一致即可：不 panic、不竞态、不残留
	if n := len(r.GetAll()); n > 5 {
		t.Fatalf("注册表残留异常: %d", n)
	}
}
