//go:build !windows

package worker

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"syscall"
	"time"
)

// SysExecutor 在类 Unix 系统上通过 sh -c 执行命令，
// 并把子进程放入独立进程组，以便超时/取消时终止整棵进程树。
type SysExecutor struct{}

func (SysExecutor) Execute(ctx context.Context, command string, timeout time.Duration) (string, error) {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	cmd := exec.CommandContext(ctx, "sh", "-c", command)
	// Setpgid 让子进程成为新进程组的组长：直接用 CommandContext 只会终止
	// 直接子进程，命令里 fork 出的后代进程会残留下来变成孤儿。
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		// 负号表示向整个进程组发送信号
		if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil {
			if errors.Is(err, syscall.ESRCH) {
				return nil
			}
			return err
		}
		return nil
	}

	output, err := cmd.CombinedOutput()
	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			return string(output), fmt.Errorf("任务执行超时(%s)", timeout)
		}
		if ctx.Err() == context.Canceled {
			return string(output), errors.New("任务已被取消")
		}
		return string(output), fmt.Errorf("%w: %s", err, string(output))
	}
	return string(output), nil
}
