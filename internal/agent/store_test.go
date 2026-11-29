package agent

import (
	"testing"
)

// TestComputeResumeFrom_MultiCallPerStep 是上一版致命 bug 的回归测试：
// 一个 step_index 含多个 call 时，必须整组都 success 才能推进。
// 旧算法按行遍历，会在第一个 step 的第二个 call 处错误地 break。
func TestComputeResumeFrom_MultiCallPerStep(t *testing.T) {
	steps := []Step{
		{StepIndex: 1, CallID: "c1", Status: "success"},
		{StepIndex: 1, CallID: "c2", Status: "success"},
		{StepIndex: 2, CallID: "c3", Status: "success"},
		{StepIndex: 2, CallID: "c4", Status: "decided"}, // step 2 未完成
		{StepIndex: 3, CallID: "c5", Status: "success"}, // 乱序到达，不能跳过缺口
	}
	if got := ComputeResumeFrom(steps); got != 2 {
		t.Fatalf("连续前缀应为 2，实际 %d", got)
	}
}

func TestComputeResumeFrom_AllSuccess(t *testing.T) {
	steps := []Step{
		{StepIndex: 1, CallID: "c1", Status: "success"},
		{StepIndex: 1, CallID: "c2", Status: "success"},
		{StepIndex: 2, CallID: "c3", Status: "success"},
	}
	if got := ComputeResumeFrom(steps); got != 3 {
		t.Fatalf("全部成功后应从 3 继续，实际 %d", got)
	}
}

func TestComputeResumeFrom_Empty(t *testing.T) {
	if got := ComputeResumeFrom(nil); got != 1 {
		t.Fatalf("空表应从 1 开始，实际 %d", got)
	}
}

func TestHashArgs_OrderIndependent(t *testing.T) {
	a := HashArgs("query_failed_instances", []byte(`{"hours":1,"scope":"all"}`))
	b := HashArgs("query_failed_instances", []byte(`{"scope":"all","hours":1}`))
	if a != b {
		t.Fatal("参数顺序不同不应影响幂等键")
	}
	c := HashArgs("query_failed_instances", []byte(`{"hours":2,"scope":"all"}`))
	if a == c {
		t.Fatal("参数不同必须产生不同幂等键")
	}
	if a == HashArgs("other_tool", []byte(`{"hours":1,"scope":"all"}`)) {
		t.Fatal("工具名不同必须产生不同幂等键")
	}
}
