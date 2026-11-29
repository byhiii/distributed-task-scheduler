package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode"
)

// OpenAIConfig 是 OpenAI 兼容 Provider 的配置。
type OpenAIConfig struct {
	BaseURL    string // 例如 https://dashscope.aliyuncs.com/compatible-mode/v1
	APIKey     string
	ChatModel  string
	EmbedModel string
	Timeout    time.Duration
}

// OpenAIProvider 实现 OpenAI 兼容协议，可用于百炼 / DeepSeek / 本地 Ollama。
// 只依赖 /chat/completions 与 /embeddings 两个事实标准端点。
type OpenAIProvider struct {
	cfg    OpenAIConfig
	client *http.Client
	name   string
}

func NewOpenAIProvider(cfg OpenAIConfig, name string) *OpenAIProvider {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return &OpenAIProvider{
		cfg:    cfg,
		name:   name,
		client: &http.Client{Timeout: timeout},
	}
}

func (p *OpenAIProvider) Name() string { return p.name }

type oaiToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type oaiMessage struct {
	Role       string        `json:"role"`
	Content    string        `json:"content"`
	ToolCalls  []oaiToolCall `json:"tool_calls,omitempty"`
	ToolCallID string        `json:"tool_call_id,omitempty"`
}

type oaiChatRequest struct {
	Model       string       `json:"model"`
	Messages    []oaiMessage `json:"messages"`
	Tools       []oaiTool    `json:"tools,omitempty"`
	Temperature float64      `json:"temperature"`
}

type oaiTool struct {
	Type     string     `json:"type"`
	Function ToolSchema `json:"function"`
}

type oaiUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
}

type oaiChatResponse struct {
	Choices []struct {
		Message oaiMessage `json:"message"`
	} `json:"choices"`
	Usage oaiUsage `json:"usage"`
}

// Chat 调用 /chat/completions。429/5xx 按指数退避重试 3 次。
func (p *OpenAIProvider) Chat(ctx context.Context, req ChatRequest) (ChatResponse, error) {
	msgs := make([]oaiMessage, 0, len(req.Messages))
	for _, m := range req.Messages {
		msgs = append(msgs, oaiMessage{
			Role: m.Role, Content: m.Content, ToolCallID: m.ToolCallID,
		})
		for _, tc := range m.ToolCalls {
			msgs[len(msgs)-1].ToolCalls = append(msgs[len(msgs)-1].ToolCalls, oaiToolCall{
				ID: tc.ID, Type: "function",
				Function: struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				}{Name: tc.Name, Arguments: string(tc.Arguments)},
			})
		}
	}
	tools := make([]oaiTool, 0, len(req.Tools))
	for _, t := range req.Tools {
		tools = append(tools, oaiTool{Type: "function", Function: t})
	}
	body := oaiChatRequest{
		Model: p.cfg.ChatModel, Messages: msgs, Tools: tools,
		Temperature: req.Temperature,
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return ChatResponse{}, fmt.Errorf("序列化 chat 请求失败: %w", err)
	}

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ChatResponse{}, ctx.Err()
			case <-time.After(time.Duration(1<<attempt) * 500 * time.Millisecond):
			}
		}
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost,
			p.cfg.BaseURL+"/chat/completions", bytes.NewReader(payload))
		if err != nil {
			return ChatResponse{}, err
		}
		httpReq.Header.Set("Content-Type", "application/json")
		if p.cfg.APIKey != "" {
			httpReq.Header.Set("Authorization", "Bearer "+p.cfg.APIKey)
		}
		resp, err := p.client.Do(httpReq)
		if err != nil {
			lastErr = err
			continue
		}
		data, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			continue
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			lastErr = fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(data))
			continue
		}
		if resp.StatusCode != http.StatusOK {
			return ChatResponse{}, fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(data))
		}
		var out oaiChatResponse
		if err := json.Unmarshal(data, &out); err != nil {
			return ChatResponse{}, fmt.Errorf("解析 chat 响应失败: %w", err)
		}
		result := ChatResponse{Usage: Usage{
			PromptTokens: out.Usage.PromptTokens, CompletionTokens: out.Usage.CompletionTokens,
		}}
		if len(out.Choices) > 0 {
			m := out.Choices[0].Message
			result.Content = m.Content
			for _, tc := range m.ToolCalls {
				result.ToolCalls = append(result.ToolCalls, ToolCall{
					ID: tc.ID, Name: tc.Function.Name,
					Arguments: json.RawMessage(tc.Function.Arguments),
				})
			}
		}
		return result, nil
	}
	return ChatResponse{}, fmt.Errorf("chat 重试 3 次仍失败: %w", lastErr)
}

type oaiEmbeddingResponse struct {
	Data []struct {
		Index     int       `json:"index"`
		Embedding []float32 `json:"embedding"`
	} `json:"data"`
}

// Embed 调用 /embeddings。
func (p *OpenAIProvider) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	// 分批：多数 OpenAI 兼容端点限制单次 embedding 的 input 数量（千问平台为 20）。
	// 单批超过端点上限（千问为 20）会 HTTP 400，必须分批再按序拼装。
	const embedBatchSize = 20
	if len(texts) == 0 {
		return nil, nil
	}
	result := make([][]float32, len(texts))
	for start := 0; start < len(texts); start += embedBatchSize {
		end := start + embedBatchSize
		if end > len(texts) {
			end = len(texts)
		}
		batch, err := p.embedBatch(ctx, texts[start:end])
		if err != nil {
			return nil, err
		}
		copy(result[start:end], batch)
	}
	return result, nil
}

func (p *OpenAIProvider) embedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	payload, err := json.Marshal(map[string]any{
		"model": p.cfg.EmbedModel, "input": texts,
	})
	if err != nil {
		return nil, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost,
		p.cfg.BaseURL+"/embeddings", bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if p.cfg.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+p.cfg.APIKey)
	}
	resp, err := p.client.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("embed HTTP %d: %s", resp.StatusCode, string(data))
	}
	var out oaiEmbeddingResponse
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, fmt.Errorf("解析 embed 响应失败: %w", err)
	}
	vecs := make([][]float32, len(out.Data))
	for _, d := range out.Data {
		if d.Index < 0 || d.Index >= len(vecs) {
			return nil, fmt.Errorf("embed 返回非法 index=%d", d.Index)
		}
		vecs[d.Index] = d.Embedding
	}
	return vecs, nil
}

// MockProvider 用固定脚本返回，单元测试不依赖外网。
// responses 按调用顺序消费；耗尽后返回无 tool_calls 的收尾响应。
type MockProvider struct {
	responses []ChatResponse
	calls     int
	embedDim  int
	demo      bool // 为 true 时按请求动态生成诊断脚本
}

func NewMockProvider(responses ...ChatResponse) *MockProvider {
	return &MockProvider{responses: responses, embedDim: 1024}
}

// NewDemoMockProvider 内置一段完整的诊断脚本，用于断网演示与端到端验证。
// 它让 mock 模式不再只走"直接收尾"的浅路径，而是真实经过：
// 工具调用 → 决策落库 → step 落库 → token 统计 → 上下文回灌 → 最终回答。
//
// 脚本根据请求里的 tools 动态生成对应 tool_call，避免写死工具名
// 导致换工具集后校验失败。
func NewDemoMockProvider() *MockProvider {
	return &MockProvider{responses: nil, embedDim: 1024, demo: true}
}

func (m *MockProvider) Name() string { return "mock" }

func (m *MockProvider) Chat(_ context.Context, req ChatRequest) (ChatResponse, error) {
	if m.demo {
		resp := demoScript(m.calls, req)
		m.calls++
		return resp, nil
	}
	if m.calls < len(m.responses) {
		resp := m.responses[m.calls]
		m.calls++
		return resp, nil
	}
	m.calls++
	return ChatResponse{Content: "诊断完成：未发现异常。"}, nil
}

// demoScript 按轮次返回诊断脚本。参数按真实工具的 schema 生成，确保校验通过。
func demoScript(call int, req ChatRequest) ChatResponse {
	// 从请求里找可用工具，避免写死名字
	has := func(name string) bool {
		for _, t := range req.Tools {
			if t.Name == name {
				return true
			}
		}
		return false
	}
	mkCall := func(id, name, args string) ToolCall {
		return ToolCall{ID: id, Name: name, Arguments: json.RawMessage(args)}
	}
	usage := Usage{PromptTokens: 120, CompletionTokens: 40}

	switch call {
	case 0:
		// 第一轮：并行查失败实例与 Worker 健康（一次响应多个 tool_call，
		// 正好验证 (run_id, call_id) 唯一键与连续前缀恢复）
		calls := make([]ToolCall, 0, 2)
		if has("query_failed_instances") {
			calls = append(calls, mkCall("demo_call_1", "query_failed_instances", `{"hours":1}`))
		}
		if has("query_worker_health") {
			calls = append(calls, mkCall("demo_call_2", "query_worker_health", `{}`))
		}
		if len(calls) == 0 {
			return ChatResponse{Content: "当前没有可用的诊断工具。", Usage: usage}
		}
		return ChatResponse{ToolCalls: calls, Usage: usage}
	case 1:
		// 第二轮：检索历史修复经验（RAG 与诊断链条挂钩）
		if has("search_solutions") {
			return ChatResponse{
				ToolCalls: []ToolCall{mkCall("demo_call_3", "search_solutions",
					`{"symptom":"任务卡在 running 与锁丢失","top_k":2}`)},
				Usage: usage,
			}
		}
		// 没有 RAG 工具时退回直接落报告
		if has("generate_diagnosis_report") {
			return ChatResponse{
				ToolCalls: []ToolCall{mkCall("demo_call_4", "generate_diagnosis_report",
					`{"summary":"已查询调度数据，未发现持续失败的任务"}`)},
				Usage: usage,
			}
		}
		return ChatResponse{Content: "诊断完成：未发现异常。", Usage: usage}
	case 2:
		// 第三轮：把诊断结论落为报告（带副作用工具，验证幂等缓存）
		if has("generate_diagnosis_report") {
			return ChatResponse{
				ToolCalls: []ToolCall{mkCall("demo_call_5", "generate_diagnosis_report",
					`{"summary":"已查询调度数据并检索历史修复经验，未发现持续失败的任务"}`)},
				Usage: usage,
			}
		}
		return ChatResponse{Content: "诊断完成：未发现异常。", Usage: usage}
	default:
		return ChatResponse{
			Content: "诊断完成：已查询失败实例与 Worker 状态，并生成诊断报告。",
			Usage:   usage,
		}
	}
}

// Calls 返回已消费的响应数量，供测试断言。
func (m *MockProvider) Calls() int { return m.calls }

// Embed 生成确定性的伪向量（词 hash 词袋），让 mock 模式下的 RAG 检索
// 能真实反映文本相似度，而不是依赖 chunk 顺序——演示结果才有可信度。
// 真实语义检索由 OpenAIProvider 用 bge-m3 完成。
func (m *MockProvider) Embed(_ context.Context, texts []string) ([][]float32, error) {
	vecs := make([][]float32, len(texts))
	for i, text := range texts {
		v := make([]float32, m.embedDim)
		// 中文按 2-gram 切分（无须分词库），英文按空格切分
		tokens := pseudoTokens(text)
		for _, tok := range tokens {
			h := fnv32(tok) % uint32(m.embedDim)
			v[h] += 1
		}
		vecs[i] = v
	}
	return vecs, nil
}

// pseudoTokens 把文本切成伪 token：中文用 2-gram，英文/数字用空白分隔。
func pseudoTokens(s string) []string {
	s = strings.ToLower(s)
	var out []string
	var runes []rune
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			runes = append(runes, r)
		} else {
			if len(runes) >= 2 {
				for i := 0; i+1 < len(runes); i++ {
					out = append(out, string(runes[i:i+2]))
				}
			}
			runes = nil
		}
	}
	if len(runes) >= 2 {
		for i := 0; i+1 < len(runes); i++ {
			out = append(out, string(runes[i:i+2]))
		}
	}
	return out
}

// fnv32 是稳定的 32 位哈希，保证同文本永远得到同向量。
func fnv32(s string) uint32 {
	const prime = 16777619
	h := uint32(2166136261)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= prime
	}
	return h
}

// OllamaProvider 是 OpenAIProvider 的离线配置快捷构造。
// Chat 用 qwen2.5:7b，Embed 必须用 bge-m3（同为 1024 维，避免换模型导致全量重建）。
func NewOllamaProvider(baseURL string) *OpenAIProvider {
	if baseURL == "" {
		baseURL = "http://127.0.0.1:11434/v1"
	}
	return NewOpenAIProvider(OpenAIConfig{
		BaseURL: baseURL, ChatModel: "qwen2.5:7b", EmbedModel: "bge-m3",
		Timeout: 60 * time.Second,
	}, "ollama")
}
