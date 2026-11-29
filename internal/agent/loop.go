package agent

import (
	"context"
	"encoding/json"
	"fmt"
)

const (
	MaxSteps        = 20
	DefaultBudget   = 100000 // 累计 token 预算，防止单 run 无限烧钱
	FormatRetryMax  = 2
	ParamRetryMax   = 1
	TotalRetryMax   = 3
)

// LoopConfig 配置 Agent Loop 的终止条件。
type LoopConfig struct {
	MaxSteps int
	Budget   int
}

func DefaultLoopConfig() LoopConfig {
	return LoopConfig{MaxSteps: MaxSteps, Budget: DefaultBudget}
}

// Runtime 编排 Agent 执行：Provider + 工具 + 决策落库 + 恢复。
type Runtime struct {
	provider Provider
	tools    *ToolRegistry
	store    RuntimeStore
	cfg      LoopConfig
}

func NewRuntime(provider Provider, tools *ToolRegistry, store RuntimeStore, cfg LoopConfig) *Runtime {
	if cfg.MaxSteps <= 0 {
		cfg.MaxSteps = MaxSteps
	}
	if cfg.Budget <= 0 {
		cfg.Budget = DefaultBudget
	}
	return &Runtime{provider: provider, tools: tools, store: store, cfg: cfg}
}

// Execute 执行一次 run。崩溃后重新调用同一个 runID 即可从断点续跑。
func (rt *Runtime) Execute(ctx context.Context, runID uint64) error {
	run, err := rt.store.GetRun(runID)
	if err != nil {
		return err
	}

	state, err := rt.store.LoadResumeState(runID)
	if err != nil {
		return err
	}
	// 控制面重启后把恢复起点写回 run，便于外部观测（agent_resume_total 的数据源）
	if state.ResumeFrom > 1 && run.ResumeFrom != state.ResumeFrom {
		if err := rt.store.UpdateResumeFrom(runID, state.ResumeFrom); err != nil {
			return err
		}
	}

	messages := rt.buildMessages(run.Goal, state)
	promptTokens, compTokens := 0, 0
	formatErrors, paramErrors := 0, 0
	seenCalls := make(map[string]bool)

	for step := state.ResumeFrom; step <= rt.cfg.MaxSteps; step++ {
		// 该 step 已有落库但未执行的决策 → 直接重放，不重调 LLM（LLM 不可完全复现）
		if decided, ok := state.DecidedCalls[step]; ok {
			var resp ChatResponse
			if err := json.Unmarshal([]byte(decided.DecisionJSON), &resp); err != nil {
				return fmt.Errorf("解析已落库决策失败: %w", err)
			}
			if err := rt.executeToolCalls(ctx, runID, step, resp.ToolCalls, &messages,
				state, seenCalls, &formatErrors, &paramErrors); err != nil {
				return err
			}
			continue
		}

		resp, err := rt.provider.Chat(ctx, ChatRequest{
			Messages: messages, Tools: rt.tools.Schemas(), Temperature: 0,
		})
		if err != nil {
			return fmt.Errorf("第 %d 步 LLM 调用失败: %w", step, err)
		}
		promptTokens += resp.Usage.PromptTokens
		compTokens += resp.Usage.CompletionTokens
		if promptTokens+compTokens > rt.cfg.Budget {
			return rt.finish(runID, "failed", "超出 token 预算", promptTokens, compTokens)
		}

		if len(resp.ToolCalls) == 0 {
			return rt.finish(runID, "success", resp.Content, promptTokens, compTokens)
		}

		// 两阶段提交第一阶段：决策先落库，等确认后才执行工具。
		// 少了这一步，崩溃时会出现"工具执行了但决策没落库"的窗口。
		if err := rt.store.SaveDecision(runID, step, resp); err != nil {
			return fmt.Errorf("%w: %v", ErrDecisionLost, err)
		}
		if err := rt.executeToolCalls(ctx, runID, step, resp.ToolCalls, &messages,
			state, seenCalls, &formatErrors, &paramErrors); err != nil {
			return err
		}
	}

	return rt.finish(runID, "failed", "达到最大步数上限", promptTokens, compTokens)
}

// executeToolCalls 执行一批 tool_calls 并把 observation 回灌到 messages。
func (rt *Runtime) executeToolCalls(
	ctx context.Context, runID uint64, step int, calls []ToolCall,
	messages *[]Message, state *ResumeState, seen map[string]bool,
	formatErrors, paramErrors *int,
) error {
	if len(calls) == 0 {
		return nil
	}

	assistant := Message{Role: "assistant", Content: ""}
	for _, call := range calls {
		assistant.ToolCalls = append(assistant.ToolCalls, call)
	}
	*messages = append(*messages, assistant)

	for _, call := range calls {
		if err := ctx.Err(); err != nil {
			return err
		}
		// 死循环保护：同一 tool+args 重复出现即跳过
		if seen[HashArgs(call.Name, call.Arguments)] {
			*messages = append(*messages, Message{
				Role: "tool", ToolCallID: call.ID,
				Content: "该工具调用重复，已跳过（防止死循环）",
			})
			continue
		}
		seen[HashArgs(call.Name, call.Arguments)] = true

		// 已成功执行过的 call 直接复用缓存结果，不重复产生副作用
		if done, ok := state.DoneCalls[call.ID]; ok {
			*messages = append(*messages, Message{
				Role: "tool", ToolCallID: call.ID, Content: done.ResultFull,
			})
			continue
		}

		result, err := rt.tools.ValidateAndExecute(ctx, call, rt.store, runID)
		if err != nil {
			msg := err.Error()
			if len(call.Arguments) == 0 || !json.Valid(call.Arguments) {
				*formatErrors++
			} else {
				*paramErrors++
			}
			if *formatErrors > FormatRetryMax || *paramErrors > ParamRetryMax ||
				*formatErrors+*paramErrors > TotalRetryMax {
				return rt.finish(runID, "failed", "工具调用连续错误过多: "+msg, 0, 0)
			}
			result = msg // 精确错误回灌给 LLM 自我修正
		}
		digest := oneLine(result)
		if err := rt.store.SaveStepResult(runID, step, call.ID, result, digest); err != nil {
			return fmt.Errorf("写入 step 结果失败: %w", err)
		}
		*messages = append(*messages, Message{
			Role: "tool", ToolCallID: call.ID, Content: result,
		})
	}
	return nil
}

// buildMessages 从历史 step 重建上下文。
// 同一 step 的多个 tool_call 必须作为同一批 tool messages 追加，顺序与
// decision_json 一致，否则 LLM 会把结果与 tool_call_id 配错。
func (rt *Runtime) buildMessages(goal string, state *ResumeState) []Message {
	messages := []Message{
		{Role: "system", Content: "你是分布式任务调度系统的诊断助手。使用给定工具查询数据后给出结论。"},
		{Role: "user", Content: goal},
	}
	if state == nil || state.ResumeFrom <= 1 {
		return messages
	}
	// 从已完成步骤重建 assistant + tool 消息对。
	// 简化版：按 step_index 分组，用已落库的决策恢复 assistant.tool_calls。
	stepsByStep := make(map[int][]Step)
	for _, st := range state.DoneCalls {
		stepsByStep[st.StepIndex] = append(stepsByStep[st.StepIndex], st)
	}
	for step := 1; step < state.ResumeFrom; step++ {
		rows := stepsByStep[step]
		if len(rows) == 0 {
			continue
		}
		var decision ChatResponse
		if err := json.Unmarshal([]byte(rows[0].DecisionJSON), &decision); err != nil {
			continue // 决策损坏，跳过该步的上下文重建
		}
		assistant := Message{Role: "assistant"}
		for _, tc := range SortToolCalls(decision.ToolCalls) {
			assistant.ToolCalls = append(assistant.ToolCalls, tc)
		}
		messages = append(messages, assistant)
		for _, tc := range SortToolCalls(decision.ToolCalls) {
			content := ""
			for _, row := range rows {
				if row.CallID == tc.ID {
					content = row.ResultFull
					break
				}
			}
			messages = append(messages, Message{Role: "tool", ToolCallID: tc.ID, Content: content})
		}
	}
	return messages
}

func (rt *Runtime) finish(runID uint64, status, answer string, promptTokens, compTokens int) error {
	_, err := rt.store.FinishRun(runID, status, answer, promptTokens, compTokens)
	return err
}

// Resume 从数据库恢复并执行一个未终结的 run。
func (rt *Runtime) Resume(ctx context.Context, runID uint64) error {
	run, err := rt.store.GetRun(runID)
	if err != nil {
		return err
	}
	if run.Status != "pending" && run.Status != "running" {
		return fmt.Errorf("run %d 已处于终态 %s，无需恢复", runID, run.Status)
	}
	return rt.Execute(ctx, runID)
}
