package worker

import (
	"context"
	"distributed-task-scheduler/internal/api"
	"fmt"
	"os/exec"
	"sync"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Client struct {
	conn     *grpc.ClientConn
	client   api.SchedulerServiceClient
	workerID string
	mu       sync.Mutex

	runningTasks map[string]context.CancelFunc
}

func NewClient(scheduleraddr, workerID string) (*Client, error) {
	conn, err := grpc.Dial(scheduleraddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &Client{
		conn:         conn,
		client:       api.NewSchedulerServiceClient(conn),
		workerID:     workerID,
		runningTasks: make(map[string]context.CancelFunc),
	}, nil
}

func (c *Client) Start() error {
	stream, err := c.client.Connect(context.Background())
	if err != nil {
		return err
	}
	err = stream.Send(&api.WorkerMessage{
		Type: &api.WorkerMessage_Register{
			Register: &api.RegisterRequest{
				WorkerId: c.workerID,
				Ip:       "127.0.0.1",
				Port:     8080,
			},
		},
	})
	if err != nil {
		return err
	}
	zap.L().Info("Worker 注册成功", zap.String("worker_id", c.workerID))
	go c.sendHeartbeat(stream)
	return c.receiveLoop(stream)
}

func (c *Client) sendHeartbeat(stream api.SchedulerService_ConnectClient) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		msg := &api.WorkerMessage{
			Type: &api.WorkerMessage_Heartbeat{
				Heartbeat: &api.HeartbeatRequest{
					WorkerId:  c.workerID,
					Timestamp: time.Now().Unix(),
				},
			},
		}
		c.mu.Lock()
		err := stream.Send(msg)
		c.mu.Unlock()
		if err != nil {
			zap.L().Error("发送心跳失败", zap.Error(err))
			return
		}
	}
}

func (c *Client) receiveLoop(stream api.SchedulerService_ConnectClient) error {
	for {
		msg, err := stream.Recv()
		if err != nil {
			zap.L().Error("接收消息失败", zap.Error(err))
			return err
		}
		switch v := msg.Type.(type) {
		case *api.SchedulerMessage_Task:
			task := v.Task
			zap.L().Info("收到任务", zap.String("instance_id", task.InstanceId), zap.String("command", task.Command))
			output, err := c.executeTask(task)
			if err != nil {
				zap.L().Error("任务执行失败", zap.String("instance_id", task.InstanceId), zap.Error(err))
				err = c.reportResult(stream, task.InstanceId, api.TaskStatus_TASK_STATUS_FAILED, "", err.Error())
				if err != nil {
					zap.L().Error("发送任务结果失败", zap.String("instance_id", task.InstanceId), zap.Error(err))
				}
			} else {
				zap.L().Info("任务执行成功", zap.String("instance_id", task.InstanceId))
				err = c.reportResult(stream, task.InstanceId, api.TaskStatus_TASK_STATUS_SUCCESS, output, "")
				if err != nil {
					zap.L().Error("发送任务结果失败", zap.String("instance_id", task.InstanceId), zap.Error(err))
				}
			}

		case *api.SchedulerMessage_TaskCancel:
			instanceID := v.TaskCancel.InstanceId
			zap.L().Info("收到取消任务请求", zap.String("instance_id", instanceID))

			c.mu.Lock()
			cancel, ok := c.runningTasks[instanceID]
			if ok {
				cancel()
				zap.L().Info("已发送取消信号", zap.String("instance_id", instanceID))
			} else {
				zap.L().Warn("任务不在运行中，无法取消", zap.String("instance_id", instanceID))
			}
			c.mu.Unlock()

		default:
			zap.L().Warn("收到未知类型的消息")
		}
	}
}

func (c *Client) executeTask(task *api.Task) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(task.Timeout)*time.Second)

	c.mu.Lock()
	c.runningTasks[task.InstanceId] = cancel
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		delete(c.runningTasks, task.InstanceId)
		c.mu.Unlock()
		cancel()
	}()

	cmd := exec.CommandContext(ctx, "sh", "-c", task.Command)

	output, err := cmd.CombinedOutput()

	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			return "", fmt.Errorf("任务执行超时(%d秒)", task.Timeout)
		}
		return "", err
	}
	return string(output), nil
}

func (c *Client) reportResult(stream api.SchedulerService_ConnectClient, instanceID string, status api.TaskStatus, output string, errMSg string) error {
	msg := &api.WorkerMessage{
		Type: &api.WorkerMessage_TaskResult{
			TaskResult: &api.TaskResult{
				InstanceId: instanceID,
				Status:     status,
				Output:     output,
				Error:      errMSg,
			},
		},
	}
	c.mu.Lock()
	err := stream.Send(msg)
	c.mu.Unlock()
	return err
}
