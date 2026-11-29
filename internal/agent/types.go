// Package agent 实现 Agent Runtime：Provider 抽象、手写 Agent Loop、
// 决策落库与连续前缀恢复。它只依赖 OpenAI 兼容协议，不绑定任何厂商。
package agent

import (
	"context"
	"encoding/json"
	"strconv"
)

// ToolCall 是 LLM 返回的一次工具调用。
type ToolCall struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

// Message 是对话消息。ToolCalls 与 ToolCallID 分别对应 assistant 与 tool 角色。
type Message struct {
	Role       string     `json:"role"`
	Content    string     `json:"content,omitempty"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
}

// ToolSchema 是 Function Calling 暴露给模型的工具定义。
type ToolSchema struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
}

// ChatRequest 是 Provider 的统一请求。
type ChatRequest struct {
	Messages    []Message    `json:"messages"`
	Tools       []ToolSchema `json:"tools,omitempty"`
	Temperature float64      `json:"temperature"`
}

// Usage 记录 token 用量，供成本观测。
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
}

// ChatResponse 是 Provider 的统一响应。
type ChatResponse struct {
	Content   string     `json:"content"`
	ToolCalls []ToolCall `json:"tool_calls,omitempty"`
	Usage     Usage      `json:"usage"`
}

// Provider 屏蔽 LLM 厂商差异。只依赖 OpenAI 兼容协议这个事实标准。
type Provider interface {
	Chat(ctx context.Context, req ChatRequest) (ChatResponse, error)
	Embed(ctx context.Context, texts []string) ([][]float32, error)
	Name() string
}

// ErrDimensionMismatch 表示查询向量与库内向量维度不一致。
// 注意：同维度不同模型同样不可用（语义空间不同），因此实际部署必须
// 保证索引与查询使用同一模型；这里只做最基本的维度守卫。
type ErrDimensionMismatch struct {
	Query  int
	Stored int
}

func (e *ErrDimensionMismatch) Error() string {
	return "维度不匹配: query=" + strconv.Itoa(e.Query) + " stored=" + strconv.Itoa(e.Stored) + "，换模型必须重建索引"
}
