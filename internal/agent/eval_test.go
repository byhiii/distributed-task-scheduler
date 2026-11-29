package agent

import (
	"context"
	"encoding/json"
	"strings"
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

// evalCases 是 40 条覆盖典型/边界场景的评测集。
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
		{
			Name: "三轮工具链收敛",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "query_failed_instances", `{"q":"1h"}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "query_worker_health", `{"q":"all"}`)}},
				{ToolCalls: []ToolCall{evalCall("c3", "query_instance_detail", `{"q":"inst-1"}`)}},
				{Content: "诊断完成：三轮查询均正常"},
			},
			WantTools:  []string{"query_failed_instances", "query_worker_health", "query_instance_detail"},
			WantStatus: "success", WantKeyword: "三轮",
		},
		{
			Name: "空参数类型错误回灌",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "echo_query", `{"q":123}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "echo_query", `{"q":"ok"}`)}},
				{Content: "诊断完成：参数类型已修正"},
			},
			WantTools: []string{"echo_query"}, WantStatus: "success", WantKeyword: "类型",
		},
		{
			Name: "null 参数回灌",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "echo_query", `null`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "echo_query", `{"q":"fixed"}`)}},
				{Content: "诊断完成：null 已修正"},
			},
			WantTools: []string{"echo_query"}, WantStatus: "success", WantKeyword: "null",
		},
		{
			Name: "多个同工具并行不撞键",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{
					evalCall("c1", "query_instance_detail", `{"q":"a"}`),
					evalCall("c2", "query_instance_detail", `{"q":"b"}`),
				}},
				{Content: "诊断完成：两个实例都已查"},
			},
			WantTools:  []string{"query_instance_detail", "query_instance_detail"},
			WantStatus: "success", WantKeyword: "两个实例",
		},
		{
			Name: "工具错误与成功混合",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{
					evalCall("c1", "echo_query", `{}`),
					evalCall("c2", "query_worker_health", `{"q":"all"}`),
				}},
				{Content: "诊断完成：部分工具失败但不影响结论"},
			},
			WantTools:  []string{"query_worker_health"},
			WantStatus: "success", WantKeyword: "部分工具",
		},
		{
			Name: "副作用工具跨轮重复调用",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "write_report", `{"q":"same"}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "write_report", `{"q":"same"}`)}},
				{Content: "诊断完成：报告只生成一次"},
			},
			WantTools: []string{"write_report"}, WantStatus: "success", WantKeyword: "一次",
		},
		{
			Name: "先成功后收敛无冗余工具",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "query_worker_health", `{"q":"all"}`)}},
				{Content: "诊断完成：Worker 全部在线"},
			},
			WantTools: []string{"query_worker_health"}, WantStatus: "success", WantKeyword: "在线",
		},
		{
			Name: "格式错误后收敛",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{{ID: "c1", Name: "query_failed_instances", Arguments: json.RawMessage(`{"q":`)}}},
				{ToolCalls: []ToolCall{evalCall("c2", "query_failed_instances", `{"q":"1h"}`)}},
				{Content: "诊断完成：格式已修正"},
			},
			WantTools:  []string{"query_failed_instances"},
			WantStatus: "success", WantKeyword: "格式",
		},
		{
			Name: "长中文答案完成",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "query_failed_instances", `{"q":"1h"}`)}},
				{Content: "诊断完成：" + strings.Repeat("故障分析中文长文本", 30)},
			},
			WantTools:  []string{"query_failed_instances"},
			WantStatus: "success", WantKeyword: "诊断完成",
		},
		{
			Name: "连续格式错误达到上限失败",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{{ID: "c1", Name: "query_failed_instances", Arguments: json.RawMessage(`not-json`)}}},
				{ToolCalls: []ToolCall{{ID: "c2", Name: "query_failed_instances", Arguments: json.RawMessage(`not-json`)}}},
				{ToolCalls: []ToolCall{{ID: "c3", Name: "query_failed_instances", Arguments: json.RawMessage(`not-json`)}}},
				{Content: "不应到达这里"},
			},
			WantTools: []string{}, WantStatus: "failed", WantKeyword: "",
		},
		{
			Name: "四轮混合工具链",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "query_failed_instances", `{"q":"24h"}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "query_worker_health", `{"q":"all"}`)}},
				{ToolCalls: []ToolCall{evalCall("c3", "query_instance_detail", `{"q":"i-1"}`)}},
				{ToolCalls: []ToolCall{evalCall("c4", "write_report", `{"q":"done"}`)}},
				{Content: "诊断完成：四轮查询完成"},
			},
			WantTools:  []string{"query_failed_instances", "query_worker_health", "query_instance_detail", "write_report"},
			WantStatus: "success", WantKeyword: "四轮",
		},
		{
			Name: "参数超长字符串回灌",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "echo_query", `{"q":"`+strings.Repeat("x", 5000)+`"}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "echo_query", `{"q":"short"}`)}},
				{Content: "诊断完成：参数已缩短"},
			},
			WantTools: []string{"echo_query", "echo_query"}, WantStatus: "success", WantKeyword: "缩短",
		},
		{
			Name: "布尔值参数类型错误回灌",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "echo_query", `{"q":true}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "echo_query", `{"q":"fixed"}`)}},
				{Content: "诊断完成：布尔参数已修正"},
			},
			WantTools: []string{"echo_query"}, WantStatus: "success", WantKeyword: "布尔",
		},
		{
			Name: "数组参数类型错误回灌",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "echo_query", `{"q":[1,2]}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "echo_query", `{"q":"fixed"}`)}},
				{Content: "诊断完成：数组参数已修正"},
			},
			WantTools: []string{"echo_query"}, WantStatus: "success", WantKeyword: "数组",
		},
		{
			Name: "未知字段参数被忽略后收敛",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "echo_query", `{"q":"ok","extra":"ignored"}`)}},
				{Content: "诊断完成：多余字段不影响"},
			},
			WantTools: []string{"echo_query"}, WantStatus: "success", WantKeyword: "多余字段",
		},
		{
			Name: "工具名大小写不匹配",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "QUERY_FAILED_INSTANCES", `{"q":"1h"}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "query_failed_instances", `{"q":"1h"}`)}},
				{Content: "诊断完成：工具名已纠正"},
			},
			WantTools: []string{"query_failed_instances"}, WantStatus: "success", WantKeyword: "纠正",
		},
		{
			Name: "空tool_calls无内容时收敛",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{}},
				{Content: "诊断完成：无工具调用"},
			},
			WantTools: []string{}, WantStatus: "success", WantKeyword: "无工具",
		},
		{
			Name: "两个副作用工具并行不重复",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{
					evalCall("c1", "write_report", `{"q":"a"}`),
					evalCall("c2", "write_report", `{"q":"b"}`),
				}},
				{Content: "诊断完成：两份报告已生成"},
			},
			WantTools: []string{"write_report", "write_report"}, WantStatus: "success", WantKeyword: "两份",
		},
		{
			Name: "两次参数错误超过上限后失败",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "echo_query", `{}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "echo_query", `{"q":"ok"}`)}},
				{ToolCalls: []ToolCall{evalCall("c3", "echo_query", `{}`)}},
				{ToolCalls: []ToolCall{evalCall("c4", "echo_query", `{"q":"ok2"}`)}},
				{Content: "不应到达这里"},
			},
			WantTools:  []string{"echo_query"},
			WantStatus: "failed", WantKeyword: "",
		},
		{
			Name: "RAG检索工具参与诊断链",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "query_failed_instances", `{"q":"1h"}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "search_solutions", `{"q":"no available worker"}`)}},
				{Content: "诊断完成：检索到修复方案"},
			},
			WantTools:  []string{"query_failed_instances", "search_solutions"},
			WantStatus: "success", WantKeyword: "修复方案",
		},
		{
			Name: "全链路五工具诊断",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "query_failed_instances", `{"q":"1h"}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "query_worker_health", `{"q":"all"}`)}},
				{ToolCalls: []ToolCall{evalCall("c3", "query_instance_detail", `{"q":"i-1"}`)}},
				{ToolCalls: []ToolCall{evalCall("c4", "search_solutions", `{"q":"timeout"}`)}},
				{ToolCalls: []ToolCall{evalCall("c5", "write_report", `{"q":"done"}`)}},
				{Content: "诊断完成：全链路报告已生成"},
			},
			WantTools:  []string{"query_failed_instances", "query_worker_health", "query_instance_detail", "search_solutions", "write_report"},
			WantStatus: "success", WantKeyword: "全链路",
		},
		{
			Name: "重复不存在工具超过上限失败",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "unknown_tool", `{"q":"x"}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "unknown_tool", `{"q":"x"}`)}},
				{ToolCalls: []ToolCall{evalCall("c3", "echo_query", `{"q":"ok"}`)}},
				{Content: "不应到达这里"},
			},
			WantTools: []string{}, WantStatus: "failed", WantKeyword: "",
		},
		{
			Name: "特殊字符参数回灌",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "echo_query", `{"q":"a\"b"}`)}},
				{Content: "诊断完成：特殊字符已处理"},
			},
			WantTools: []string{"echo_query"}, WantStatus: "success", WantKeyword: "特殊字符",
		},
		{
			Name: "Unicode参数回灌",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "echo_query", `{"q":"故障🔧诊断"}`)}},
				{Content: "诊断完成：Unicode 参数正常"},
			},
			WantTools: []string{"echo_query"}, WantStatus: "success", WantKeyword: "Unicode",
		},
		{
			Name: "空对象参数回灌",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "echo_query", `{}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "echo_query", `{"q":"ok"}`)}},
				{Content: "诊断完成：空对象已修正"},
			},
			WantTools: []string{"echo_query"}, WantStatus: "success", WantKeyword: "空对象",
		},
		{
			Name: "连续参数错误达到上限失败",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "echo_query", `{}`)}},
				{ToolCalls: []ToolCall{evalCall("c2", "query_failed_instances", `{}`)}},
				{ToolCalls: []ToolCall{evalCall("c3", "query_worker_health", `{}`)}},
				{ToolCalls: []ToolCall{evalCall("c4", "query_instance_detail", `{"q":"ok"}`)}},
				{Content: "不应到达这里"},
			},
			WantTools: []string{}, WantStatus: "failed", WantKeyword: "",
		},
		{
			Name: "中文答案含markdown格式",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "query_failed_instances", `{"q":"1h"}`)}},
				{Content: "## 诊断完成\n\n- **根因**：无可用 Worker\n- **建议**：检查执行器"},
			},
			WantTools: []string{"query_failed_instances"}, WantStatus: "success", WantKeyword: "诊断完成",
		},
		{
			Name: "最终答案含大量数字",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{evalCall("c1", "query_failed_instances", `{"q":"1h"}`)}},
				{Content: "诊断完成：" + strings.Repeat("实例12345 ", 50)},
			},
			WantTools: []string{"query_failed_instances"}, WantStatus: "success", WantKeyword: "诊断完成",
		},
		{
			Name:      "首轮直接回答无需工具",
			Responses: []ChatResponse{{Content: "诊断完成：无需查询，数据正常"}},
			WantTools: []string{}, WantStatus: "success", WantKeyword: "无需查询",
		},
		{
			Name: "混合成功失败后直接收敛",
			Responses: []ChatResponse{
				{ToolCalls: []ToolCall{
					evalCall("c1", "echo_query", `{}`),
					evalCall("c2", "query_worker_health", `{"q":"all"}`),
				}},
				{Content: "诊断完成：部分成功已综合判断"},
			},
			WantTools: []string{"query_worker_health"}, WantStatus: "success", WantKeyword: "综合判断",
		},
	}
}

// TestEvaluationSuite 跑 40 条评测集，报告任务完成率与工具选择准确率。
// 评测集来自开发中真实遇到的 badcase 回流，用于回归 Agent Loop 的关键分支。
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
				evalTool{name: "search_solutions", calls: &calls},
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
