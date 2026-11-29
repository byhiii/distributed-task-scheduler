package agent

import (
	"context"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"
)

// keywordProvider 用关键词命中做确定性 embedding，让 RAG 测试可复现。
// 真实运行用 OpenAIProvider（Ollama/外部服务），测试用这个避免网络依赖。
type keywordProvider struct {
	dim int
}

func (p *keywordProvider) Name() string { return "keyword-test" }
func (p *keywordProvider) Chat(context.Context, ChatRequest) (ChatResponse, error) {
	return ChatResponse{}, nil
}
func (p *keywordProvider) Embed(_ context.Context, texts []string) ([][]float32, error) {
	keywords := []string{"锁", "running", "取消", "context", "token", "指标", "孤儿", "列", "mock", "索引"}
	out := make([][]float32, len(texts))
	for ti, text := range texts {
		v := make([]float32, p.dim)
		for ki, kw := range keywords {
			if ki >= p.dim {
				break
			}
			if strings.Contains(text, kw) {
				v[ki] = 1.0
			}
		}
		out[ti] = v
	}
	return out, nil
}

func TestRAGIndex_SearchRelevance(t *testing.T) {
	idx, err := NewRAGIndex(context.Background(), &keywordProvider{dim: 10}, nil)
	if err != nil {
		t.Fatalf("构建索引失败: %v", err)
	}
	results, err := idx.Search(context.Background(), "任务卡在 running", 3)
	if err != nil {
		t.Fatalf("检索失败: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("TopK: got %d want 3", len(results))
	}
	if results[0].Score <= 0 {
		t.Fatalf("最相关内容相似度应 > 0，实际 %.3f", results[0].Score)
	}
	// 命中的第一名应该与 running 相关
	top := results[0].Chunk
	if !strings.Contains(top.Content, "running") && !strings.Contains(top.Title, "running") {
		t.Fatalf("Top1 与查询不相关: %s / %s", top.ID, top.Title)
	}
	t.Logf("Top1: %s (%s) score=%.3f", top.ID, top.Title, results[0].Score)
}

func TestRAGIndex_DimensionGuard(t *testing.T) {
	// 用 10 维建索引
	idx, err := NewRAGIndex(context.Background(), &keywordProvider{dim: 10}, nil)
	if err != nil {
		t.Fatal(err)
	}
	// 查询用 5 维 provider → 必须报维度不匹配（模拟换模型）
	idx.provider = &keywordProvider{dim: 5}
	_, err = idx.Search(context.Background(), "测试", 1)
	var dimErr *ErrDimensionMismatch
	if !errors.As(err, &dimErr) {
		t.Fatalf("应返回 ErrDimensionMismatch，实际 %v", err)
	}
	if dimErr.Query != 5 || dimErr.Stored != 10 {
		t.Fatalf("维度信息错误: %+v", dimErr)
	}
}

func TestSearchSolutionsTool_Execute(t *testing.T) {
	idx, err := NewRAGIndex(context.Background(), &keywordProvider{dim: 10}, nil)
	if err != nil {
		t.Fatal(err)
	}
	tool := NewSearchSolutionsTool(idx)
	if err := tool.Validate(map[string]any{"symptom": "锁丢失"}); err != nil {
		t.Fatalf("校验失败: %v", err)
	}
	result, err := tool.Execute(context.Background(), map[string]any{"symptom": "锁", "top_k": 2.0})
	if err != nil {
		t.Fatalf("执行失败: %v", err)
	}
	if !strings.Contains(result, "命中") || !strings.Contains(result, "fix-") {
		t.Fatalf("结果格式不对: %s", result)
	}
}

// TestOneLineUTF8Safe 验证中文长文本截断不产生非法 UTF-8。
// 之前用 s[:200] 按字节切，会从汉字中间切断，MySQL 写入报 Error 1366。
// mock 返回 ASCII 不触发，真实 LLM/RAG 返回中文时必现。
func TestOneLineUTF8Safe(t *testing.T) {
	long := strings.Repeat("故障案例库检索中文测试", 50)
	got := oneLine(long)
	if !utf8.ValidString(got) {
		t.Fatal("oneLine 产生了非法 UTF-8 字符串")
	}
	if len([]rune(got)) > 203 {
		t.Fatalf("截断后 rune 数过多: %d", len([]rune(got)))
	}
	t.Logf("截断后 %d runes / %d bytes，UTF-8 合法", len([]rune(got)), len(got))
}
