//go:build windows

package worker

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"time"
)

// SysExecutor 在 Windows 上通过 cmd /c 执行命令。
//
// 原实现固定使用 sh -c，在 Windows 上 sh 不存在，任务会 100% 失败。
// 注意：Windows 下 CommandContext 使用 TerminateProcess 只终止直接子进程，
// 由 cmd 再派生的孙进程不会被一并终止；如需严格清理进程树需要 Job Object，
// 这超出当前范围，此处保证基本可用性。
type SysExecutor struct{}

func (SysExecutor) Execute(ctx context.Context, command string, timeout time.Duration) (string, error) {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	cmd := exec.CommandContext(ctx, "cmd", "/c", command)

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
