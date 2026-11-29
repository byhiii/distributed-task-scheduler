package worker

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"distributed-task-scheduler/internal/api"

	"google.golang.org/grpc"
)

// recordingStream 记录 Send 调用。嵌入 grpc.ClientStream 避免实现全部方法，
// 测试只触达 Send/Recv。
type recordingStream struct {
	grpc.ClientStream
	mu     sync.Mutex
	sent   []*api.WorkerMessage
	inRecv chan *api.SchedulerMessage
}

func (s *recordingStream) Send(m *api.WorkerMessage) error {
	s.mu.Lock()
	s.sent = append(s.sent, m)
	s.mu.Unlock()
	return nil
}

func (s *recordingStream) Recv() (*api.SchedulerMessage, error) {
	return nil, io.EOF
}

func (s *recordingStream) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sent)
}

// TestSendLoop_SingleSender 验证三段式发送：多个 goroutine 并发投递到 sendCh，
// 只有 sendLoop 一个 goroutine 执行 stream.Send。消息不丢、不重复。
// 这是 gRPC "同一 stream 不支持跨 goroutine 并发 SendMsg" 的回归测试。
func TestSendLoop_SingleSender(t *testing.T) {
	stream := &recordingStream{}
	sendCh := make(chan *api.WorkerMessage, 256)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := &Client{}
	go c.sendLoop(ctx, stream, sendCh)

	const senders, perSender = 8, 20
	var wg sync.WaitGroup
	for i := 0; i < senders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perSender; j++ {
				sendCh <- &api.WorkerMessage{
					Type: &api.WorkerMessage_Heartbeat{
						Heartbeat: &api.HeartbeatRequest{WorkerId: "w-test"},
					},
				}
			}
		}()
	}
	wg.Wait()

	// 等待 sendLoop 消费完队列
	for i := 0; i < 100 && stream.count() < senders*perSender; i++ {
		time.Sleep(10 * time.Millisecond)
	}
	if got := stream.count(); got != senders*perSender {
		t.Fatalf("消息丢失: got %d want %d", got, senders*perSender)
	}
}
