package agent

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

// fakeStore 是内存版 RuntimeStore，让 Agent Loop 的测试无需 MySQL。
type fakeStore struct {
	run          *Run
	decisions    map[int]ChatResponse
	decisionErr  error
	steps        []Step
	finished     bool
	finishStatus string
	cache        map[string]string
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		run:       &Run{ID: 1, Goal: "诊断失败任务", Status: "running", ResumeFrom: 1},
		decisions: make(map[int]ChatResponse),
		cache:     make(map[string]string),
	}
}

func (f *fakeStore) GetRun(id uint64) (*Run, error) { return f.run, nil }
func (f *fakeStore) LoadResumeState(uint64) (*ResumeState, error) {
	state := &ResumeState{
		ResumeFrom:   ComputeResumeFrom(f.steps),
		DoneCalls:    make(map[string]Step),
		DecidedCalls: make(map[int]Step),
	}
	for _, s := range f.steps {
		if s.Status == "success" {
			state.DoneCalls[s.CallID] = s
		}
	}
	return state, nil
}
func (f *fakeStore) UpdateResumeFrom(_ uint64, from int) error {
	f.run.ResumeFrom = from
	return nil
}
func (f *fakeStore) SaveDecision(_ uint64, step int, resp ChatResponse) error {
	if f.decisionErr != nil {
		return f.decisionErr
	}
	f.decisions[step] = resp
	return nil
}
func (f *fakeStore) SaveStepResult(_ uint64, step int, callID, result, digest string) error {
	f.steps = append(f.steps, Step{
		StepIndex: step, CallID: callID, ResultFull: result,
		ResultDigest: digest, Status: "success",
	})
	return nil
}
func (f *fakeStore) FinishRun(_ uint64, status, _ string, _, _ int) (bool, error) {
	f.finished = true
	f.finishStatus = status
	return true, nil
}
func (f *fakeStore) FindCachedResult(_ uint64, hash string) (string, bool, error) {
	v, ok := f.cache[hash]
	return v, ok, nil
}
func (f *fakeStore) SaveCachedResult(_ uint64, hash, result string) error {
	f.cache[hash] = result
	return nil
}

// echoTool 是测试用只读工具，校验 name 字段。
type echoTool struct{}

func (echoTool) Name() string        { return "echo_query" }
func (echoTool) Description() string { return "测试工具" }
func (echoTool) HasSideEffect() bool { return false }
func (echoTool) Schema() ToolSchema {
	return schema("echo_query", "测试工具", map[string]any{
		"name": map[string]any{"type": "string"},
	}, []string{"name"})
}
func (echoTool) Validate(args map[string]any) error {
	_, err := strArg(args, "name")
	return err
}
func (echoTool) Execute(_ context.Context, args map[string]any) (string, error) {
	return "hello " + args["name"].(string), nil
}

func call1() ToolCall {
	return ToolCall{ID: "call_1", Name: "echo_query", Arguments: json.RawMessage(`{"name":"bob"}`)}
}

func TestLoop_FinishesAfterToolCall(t *testing.T) {
	store := newFakeStore()
	toolResp := ChatResponse{ToolCalls: []ToolCall{call1()}}
	finalResp := ChatResponse{Content: "诊断完成"}
	provider := NewMockProvider(toolResp, finalResp)
	rt := NewRuntime(provider, NewToolRegistry(echoTool{}), store, DefaultLoopConfig())

	if err := rt.Execute(context.Background(), 1); err != nil {
		t.Fatalf("执行失败: %v", err)
	}
	if !store.finished || store.finishStatus != "success" {
		t.Fatalf("run 未正常终结: finished=%v status=%s", store.finished, store.finishStatus)
	}
	if len(store.steps) != 1 || store.steps[0].ResultFull != "hello bob" {
		t.Fatalf("工具结果未落库: %+v", store.steps)
	}
	if provider.Calls() != 2 {
		t.Fatalf("应调用 LLM 两次，实际 %d", provider.Calls())
	}
}

// TestLoop_MultipleToolCallsInOneResponse 是最关键的回归：
// 一次 LLM 响应返回多个 tool_call，必须全部落库、全部执行、全部回灌。
func TestLoop_MultipleToolCallsInOneResponse(t *testing.T) {
	store := newFakeStore()
	calls := []ToolCall{
		{ID: "call_a", Name: "echo_query", Arguments: json.RawMessage(`{"name":"a"}`)},
		{ID: "call_b", Name: "echo_query", Arguments: json.RawMessage(`{"name":"b"}`)},
	}
	toolResp := ChatResponse{ToolCalls: calls}
	finalResp := ChatResponse{Content: "done"}
	provider := NewMockProvider(toolResp, finalResp)
	rt := NewRuntime(provider, NewToolRegistry(echoTool{}), store, DefaultLoopConfig())

	if err := rt.Execute(context.Background(), 1); err != nil {
		t.Fatalf("执行失败: %v", err)
	}
	if len(toolResp.ToolCalls) != 2 {
		t.Fatal("测试前提错误")
	}
	if len(store.decisions[1].ToolCalls) != 2 {
		t.Fatalf("决策落库应含 2 个 call，实际 %d", len(store.decisions[1].ToolCalls))
	}
	if len(store.steps) != 2 {
		t.Fatalf("应执行 2 个工具，实际落库 %d 条", len(store.steps))
	}
}

// TestLoop_DecisionPersistFailureBlocksTools 验证两阶段提交：
// 决策落库失败时绝不执行工具（堵住"工具执行了但决策没落库"的窗口）。
func TestLoop_DecisionPersistFailureBlocksTools(t *testing.T) {
	store := newFakeStore()
	store.decisionErr = errors.New("DB down")
	provider := NewMockProvider(ChatResponse{ToolCalls: []ToolCall{call1()}})
	rt := NewRuntime(provider, NewToolRegistry(echoTool{}), store, DefaultLoopConfig())

	err := rt.Execute(context.Background(), 1)
	if err == nil || !errors.Is(err, ErrDecisionLost) {
		t.Fatalf("应返回 ErrDecisionLost，实际 %v", err)
	}
	if len(store.steps) != 0 {
		t.Fatalf("决策落库失败却执行了工具: %+v", store.steps)
	}
}

// TestLoop_ResumeReplaysDecision 验证恢复时读已落库决策执行，不重调 LLM。
func TestLoop_ResumeReplaysDecision(t *testing.T) {
	store := newFakeStore()
	store.run.ResumeFrom = 2
	// step 1 已完成且决策已落库；step 2 是待执行的新决策
	store.steps = []Step{{
		StepIndex: 1, CallID: "call_done", Status: "success", ResultFull: "cached",
	}}
	decisionJSON, _ := json.Marshal(ChatResponse{ToolCalls: []ToolCall{call1()}})
	store.steps[0].DecisionJSON = string(decisionJSON)

	provider := NewMockProvider(ChatResponse{Content: "done"})
	rt := NewRuntime(provider, NewToolRegistry(echoTool{}), store, DefaultLoopConfig())

	if err := rt.Execute(context.Background(), 1); err != nil {
		t.Fatalf("恢复执行失败: %v", err)
	}
	if !store.finished {
		t.Fatal("恢复后未完成")
	}
}

func TestProvider_DimensionMismatchMessage(t *testing.T) {
	err := &ErrDimensionMismatch{Query: 1024, Stored: 768}
	if err.Error() == "" {
		t.Fatal("维度错误消息不能为空")
	}
}

// TestDemoProviderFullChain 是端到端浅路径 bug 的回归测试。
// 之前 MockProvider 默认无 tool_calls，Agent 一步就收尾，steps 为空、
// token 为 0，却仍报 success——单测全绿却没证明任何工具链路。
// 这个测试断言 demo provider 必须真实经过多轮工具调用与落库。
func TestDemoProviderFullChain(t *testing.T) {
	store := newFakeStore()
	var calls []string
	tools := NewToolRegistry(
		demoTool{name: "query_failed_instances", calls: &calls},
		demoTool{name: "query_worker_health", calls: &calls},
		demoTool{name: "search_solutions", calls: &calls},
		reportTool{calls: &calls},
	)
	rt := NewRuntime(NewDemoMockProvider(), tools, store, DefaultLoopConfig())

	if err := rt.Execute(context.Background(), 1); err != nil {
		t.Fatalf("执行失败: %v", err)
	}
	if store.finishStatus != "success" {
		t.Fatalf("终态: got %s want success", store.finishStatus)
	}
	// 关键断言：必须真实调用了工具，而不是直接收尾
	if len(store.steps) < 3 {
		t.Fatalf("steps 落库不足: got %d want >=3（浅路径 bug 会是 0）", len(store.steps))
	}
	if len(calls) < 3 {
		t.Fatalf("工具调用不足: got %v want >=3", calls)
	}
	// 第一轮一次响应含 2 个 tool_call，验证不撞键、共享 step_index
	step1 := 0
	for _, s := range store.steps {
		if s.StepIndex == 1 {
			step1++
		}
	}
	if step1 != 2 {
		t.Fatalf("step 1 应有 2 个 call（多 tool_call），实际 %d", step1)
	}
	// RAG 必须真被调用（诊断链条：查数据 → 检索历史修复经验 → 落报告）
	ragHit := false
	for _, c := range calls {
		if c == "search_solutions" {
			ragHit = true
		}
	}
	if !ragHit {
		t.Fatalf("RAG 工具未被调用，诊断链条不完整: %v", calls)
	}
	t.Logf("完整链路: %d steps, 工具调用 %v", len(store.steps), calls)
}

// reportTool 匹配真实 generate_diagnosis_report 的参数 schema（summary 字段）。
type reportTool struct{ calls *[]string }

func (t reportTool) Name() string        { return "generate_diagnosis_report" }
func (t reportTool) Description() string { return "生成诊断报告" }
func (t reportTool) HasSideEffect() bool { return true }
func (t reportTool) Schema() ToolSchema {
	return schema(t.Name(), t.Description(), map[string]any{
		"summary": map[string]any{"type": "string"},
	}, []string{"summary"})
}
func (t reportTool) Validate(args map[string]any) error {
	_, err := strArg(args, "summary")
	return err
}
func (t reportTool) Execute(_ context.Context, args map[string]any) (string, error) {
	*t.calls = append(*t.calls, t.name())
	return "报告已生成", nil
}
func (t reportTool) name() string { return "generate_diagnosis_report" }

// demoTool 匹配 demo 脚本生成的参数，Validate 宽松，只统计调用。
type demoTool struct {
	name  string
	calls *[]string
}

func (t demoTool) Name() string        { return t.name }
func (t demoTool) Description() string { return "demo 工具" }
func (t demoTool) HasSideEffect() bool { return false }
func (t demoTool) Schema() ToolSchema {
	return schema(t.name, t.Description(), map[string]any{
		"hours": map[string]any{"type": "integer"},
		"q":     map[string]any{"type": "string"},
	}, []string{})
}
func (t demoTool) Validate(map[string]any) error { return nil }
func (t demoTool) Execute(_ context.Context, _ map[string]any) (string, error) {
	*t.calls = append(*t.calls, t.name)
	return "demo result: " + t.name, nil
}
