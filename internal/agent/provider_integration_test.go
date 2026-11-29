package agent

import (
	"context"
	"os"
	"testing"
	"time"
)

// TestRealLLMProvider 用真实 OpenAI 兼容服务验证 Provider 链路。
//
// 运行条件（满足任一）：
//   - DTS_LLM_BASE_URL + DTS_LLM_API_KEY + DTS_LLM_MODEL 环境变量齐全
//   - 本机 Ollama：DTS_LLM_BASE_URL=http://127.0.0.1:11434/v1，MODEL=qwen2.5:7b
//
// 未配置时跳过——但这条测试路径的代码是真实存在的，
// 有凭据的环境下一分钟就能验证真实 LLM，不需要改代码。
func TestRealLLMProvider(t *testing.T) {
	baseURL := os.Getenv("DTS_LLM_BASE_URL")
	apiKey := os.Getenv("DTS_LLM_API_KEY")
	model := os.Getenv("DTS_LLM_MODEL")
	if baseURL == "" || model == "" {
		t.Skip("未设置 DTS_LLM_BASE_URL / DTS_LLM_MODEL，跳过真实 LLM 测试")
	}

	p := NewOpenAIProvider(OpenAIConfig{
		BaseURL: baseURL, APIKey: apiKey, ChatModel: model,
		Timeout: 30 * time.Second,
	}, "real-llm")

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	resp, err := p.Chat(ctx, ChatRequest{
		Messages: []Message{{Role: "user", Content: "只回复两个字：收到"}},
	})
	if err != nil {
		t.Fatalf("真实 LLM 调用失败: %v", err)
	}
	if resp.Content == "" {
		t.Fatal("真实 LLM 返回空内容")
	}
	if resp.Usage.PromptTokens <= 0 {
		t.Fatalf("未返回 token 用量: %+v", resp.Usage)
	}
	t.Logf("真实 LLM 响应: %q, usage=%+v", resp.Content, resp.Usage)
}
