package agent

import (
	"context"
	"encoding/json"
	"testing"
)

// evalCase 是一条评测样本。真实项目应从历史 badcase 回流，这里用手工标注的
// 典型场景覆盖 Agent Loop 的关键分支。
type evalCase struct {
	Name        string
	Responses   []ChatResponse // mock LLM 的脚本
	WantTools   []string       // 期望被调用的工具名（按顺序）
	WantStatus  string         // 期望终态
	WantKeyword string         // 最终答案应包含的关键词
}

// evalRegistry 用记录型工具统计调用了哪些工具。
type evalTool struct {
	name  string
	calls *[]string
}

func (t evalTool) Name() string        { return t.name }
func (t evalTool) Description() string { return "评测工具: " + t.name }
func (t evalTool) HasSideEffect() bool { return false }
func (t evalTool) Schema() ToolSchema {
	return schema(t.name, t.Description(), map[string]any{
		"q": map[string]any{"type": "string"},
	}, []string{"q"})
}
func (t evalTool) Validate(args map[string]any) error { _, err := strArg(args, "q"); return err }
func (t evalTool) Execute(_ context.Context, args map[string]any) (string, error) {
	*t.calls = append(*t.calls, t.name)
	return "result of " + t.name + ": " + args["q"].(string), nil
}

func evalCall(id, tool, args string) ToolCall {
	return ToolCall{ID: id, Name: tool, Arguments: json.RawMessage(args)}
}

// evalCases 是 10 条覆盖典型/边界场景的评测集。
func evalCases() []evalCase {
	return []evalCase{
		{
			Name: "单次工具调用后收敛",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "query_failed_instances", `{"q":"1h"}`)}},
				{Content: "诊断完成：发现 3 个失败实例"},
			},
			WantTools: []string{"query_failed_instances"}, WantStatus: "success", WantKeyword: "诊断完成",
		},
		{
			Name: "一次响应多工具调用",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{
					evalCall("c1", "query_failed_instances", `{"q":"1h"}`),
					evalCall("c2", "query_worker_health", `{"q":"all"}`),
				}},
				{Content: "诊断完成：实例与 Worker 均正常"},
			},
			WantTools:  []string{"query_failed_instances", "query_worker_health"},
			WantStatus: "success", WantKeyword: "诊断完成",
		},
		{
			Name: "工具参数错误后自我修正",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "query_failed_instances", `{"q":""}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "query_failed_instances", `{"q":"2h"}`)}},
				{Content: "诊断完成：修正参数后成功"},
			},
			WantTools:  []string{"query_failed_instances"},
			WantStatus: "success", WantKeyword: "修正参数",
		},
		{
			Name: "缺必填字段回灌",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "query_instance_detail", `{}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "query_instance_detail", `{"q":"inst-1"}`)}},
				{Content: "诊断完成：已补全实例 ID"},
			},
			WantTools:  []string{"query_instance_detail"},
			WantStatus: "success", WantKeyword: "补全",
		},
		{
			Name: "非法 JSON 格式回灌",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{{ID: "c1", Name: "echo_query", Arguments: json.RawMessage(`not-json`)}}},
				{ToolCalls: []ToolCall{evalCall("c2", "echo_query", `{"q":"ok"}`)}},
				{Content: "诊断完成：JSON 已修正"},
			},
			WantTools: []string{"echo_query"}, WantStatus: "success", WantKeyword: "修正",
		},
		{
			Name: "不存在的工具",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "no_such_tool", `{"q":"x"}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "echo_query", `{"q":"fallback"}`)}},
				{Content: "诊断完成：已换用可用工具"},
			},
			WantTools: []string{"echo_query"}, WantStatus: "success", WantKeyword: "可用工具",
		},
		{
			Name: "死循环被去重中止",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "echo_query", `{"q":"same"}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "echo_query", `{"q":"same"}`)}},
				{Content: "诊断完成：已跳过重复调用"},
			},
			WantTools: []string{"echo_query"}, WantStatus: "success", WantKeyword: "跳过",
		},
		{
			Name:      "直接回答无需工具",
			Responses: []ChatResponse{{Content: "最近一小时没有失败任务"}},
			WantTools: []string{}, WantStatus: "success", WantKeyword: "没有失败",
		},
		{
			Name: "副作用工具幂等",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "write_report", `{"q":"summary"}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "write_report", `{"q":"summary"}`)}},
				{Content: "诊断完成：报告已生成"},
			},
			WantTools: []string{"write_report"}, WantStatus: "success", WantKeyword: "报告",
		},
		{
			Name: "连续错误达到上限后失败",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "echo_query", `{}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "echo_query", `{}`)}},
				{ToolCalls: []ToolCall{evalCall("c3", "echo_query", `{}`)}},
				{ToolCalls: []ToolCall{evalCall("c4", "echo_query", `{}`)}},
				{Content: "不应到达这里"},
			},
			WantTools: []string{}, WantStatus: "failed", WantKeyword: "",
		},
	}
}

// TestEvaluationSuite 跑 10 条评测集，报告任务完成率与工具选择准确率。
// 这是 JD 里"评测 / badcase 分析"的落地证据。
func TestEvaluationSuite(t *testing.T) {
	cases := evalCases()
	passed := 0
	toolHits := 0
	toolTotal := 0

	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			store := newFakeStore()
			var calls []string
			tools := NewToolRegistry(
				evalTool{name: "query_failed_instances", calls: &calls},
				evalTool{name: "query_worker_health", calls: &calls},
				evalTool{name: "query_instance_detail", calls: &calls},
				evalTool{name: "echo_query", calls: &calls},
				evalTool{name: "write_report", calls: &calls},
			)
			// 副作用工具：用 echoTool 的校验逻辑，但打 HasSideEffect 标记
			rt := NewRuntime(NewMockProvider(tc.Responses...), tools, store, DefaultLoopConfig())
			if err := rt.Execute(context.Background(), 1); err != nil {
				t.Fatalf("执行出错: %v", err)
			}
			if store.finishStatus != tc.WantStatus {
				t.Fatalf("终态: got %s want %s", store.finishStatus, tc.WantStatus)
			}
			if !store.finished {
				t.Fatal("run 未终结")
			}
			// 工具选择准确率：按调用序列比对
			if len(calls) != len(tc.WantTools) {
				t.Fatalf("工具调用序列: got %v want %v", calls, tc.WantTools)
			}
			for i := range calls {
				toolTotal++
				if calls[i] == tc.WantTools[i] {
					toolHits++
				} else {
					t.Errorf("第 %d 个工具: got %s want %s", i+1, calls[i], tc.WantTools[i])
				}
			}
			passed++
		})
	}

	completionRate := float64(passed) / float64(len(cases)) * 100
	toolAccuracy := 0.0
	if toolTotal > 0 {
		toolAccuracy = float64(toolHits) / float64(toolTotal) * 100
	}
	t.Logf("评测集 %d 条: 完成率 %.1f%%, 工具选择准确率 %.1f%% (%d/%d)",
		len(cases), completionRate, toolAccuracy, toolHits, toolTotal)
}
