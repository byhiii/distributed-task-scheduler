package agent

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
)

// KnowledgeChunk 是一条可检索的知识片段。
// 语料来自 20 个真实 bug + 2 个流程问题 + 12 条文档约束，作为失败案例库。
type KnowledgeChunk struct {
	ID      string `json:"id"`
	Title   string `json:"title"`
	Content string `json:"content"`
	Source  string `json:"source,omitempty"` // 溯源：原始 bug ID 或文档位置
	View    string `json:"view,omitempty"`   // 视角：现象/根因/修复/验证/约束
}

// knowledgeJSON 是从真实 bug 与文档约束派生的知识库（34 条，含 source 溯源）。
//
//go:embed knowledge/chunks.json
var knowledgeJSON []byte

// loadDefaultKnowledge 从嵌入的 JSON 加载知识库。
func loadDefaultKnowledge() []KnowledgeChunk {
	var chunks []KnowledgeChunk
	if err := json.Unmarshal(knowledgeJSON, &chunks); err != nil {
		panic("内置知识库 JSON 损坏: " + err.Error())
	}
	return chunks
}

// DefaultKnowledge 是内置的故障修复案例库（从 JSON 加载，34 条含溯源字段）。
// RAG 与诊断场景挂钩：查到失败实例后，用错误现象检索"历史上这类问题怎么修的"。
var DefaultKnowledge = loadDefaultKnowledge()

// RAGIndex 是内存向量索引。索引与查询必须用同一个 Provider（同模型），
// 否则即使维度相同，语义空间也不同，检索结果没有意义。
type RAGIndex struct {
	provider Provider
	mu       sync.RWMutex
	chunks   []KnowledgeChunk
	vectors  [][]float32
	dim      int
}

func NewRAGIndex(ctx context.Context, provider Provider, chunks []KnowledgeChunk) (*RAGIndex, error) {
	if len(chunks) == 0 {
		chunks = DefaultKnowledge
	}
	texts := make([]string, len(chunks))
	for i, c := range chunks {
		texts[i] = c.Title + " " + c.Content
	}
	vecs, err := provider.Embed(ctx, texts)
	if err != nil {
		return nil, fmt.Errorf("构建索引失败: %w", err)
	}
	if len(vecs) != len(chunks) {
		return nil, fmt.Errorf("embedding 数量不符: got %d want %d", len(vecs), len(chunks))
	}
	dim := len(vecs[0])
	for i, v := range vecs {
		if len(v) != dim {
			return nil, fmt.Errorf("索引向量维度不一致: chunk %d 是 %d, 期望 %d", i, len(v), dim)
		}
	}
	return &RAGIndex{
		provider: provider, chunks: chunks, vectors: vecs, dim: dim,
	}, nil
}

// Search 用同一个 Provider 编码查询，做余弦相似度全量扫描并返回 TopK。
func (idx *RAGIndex) Search(ctx context.Context, query string, topK int) ([]RAGResult, error) {
	vecs, err := idx.provider.Embed(ctx, []string{query})
	if err != nil {
		return nil, fmt.Errorf("编码查询失败: %w", err)
	}
	if len(vecs) != 1 {
		return nil, fmt.Errorf("查询 embedding 数量不符: %d", len(vecs))
	}
	q := vecs[0]
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if len(q) != idx.dim {
		return nil, &ErrDimensionMismatch{Query: len(q), Stored: idx.dim}
	}
	if topK <= 0 || topK > len(idx.chunks) {
		topK = len(idx.chunks)
	}
	scored := make([]RAGResult, 0, len(idx.chunks))
	for i, c := range idx.chunks {
		scored = append(scored, RAGResult{
			Chunk: c, Score: cosine(q, idx.vectors[i]),
		})
	}
	sort.Slice(scored, func(i, j int) bool { return scored[i].Score > scored[j].Score })
	return scored[:topK], nil
}

// RAGResult 带相似度分数，供可观测性记录（检索质量的可解释性）。
type RAGResult struct {
	Chunk KnowledgeChunk `json:"chunk"`
	Score float64        `json:"score"`
}

func cosine(a, b []float32) float64 {
	var dot, na, nb float64
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		dot += float64(a[i]) * float64(b[i])
		na += float64(a[i]) * float64(a[i])
		nb += float64(b[i]) * float64(b[i])
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / (math.Sqrt(na) * math.Sqrt(nb))
}

// SearchSolutionsTool 把 RAG 包装成带业务语义的工具，与诊断链条挂钩。
type SearchSolutionsTool struct {
	index *RAGIndex
}

// minRelevanceScore 是 RAG 检索的最低相关度阈值。
// 低于此值的案例与当前故障无关，返回给 LLM 会误导诊断而非提供帮助。
const minRelevanceScore = 0.35

func NewSearchSolutionsTool(index *RAGIndex) *SearchSolutionsTool {
	return &SearchSolutionsTool{index: index}
}

func (t *SearchSolutionsTool) Name() string { return "search_solutions" }
func (t *SearchSolutionsTool) Description() string {
	return "根据故障现象检索历史上类似的修复经验（故障案例库），返回最相关的解决方案。"
}
func (t *SearchSolutionsTool) HasSideEffect() bool { return false }
func (t *SearchSolutionsTool) Schema() ToolSchema {
	return schema(t.Name(), t.Description(), map[string]any{
		"symptom": map[string]any{"type": "string", "description": "故障现象描述，如 '任务卡在 running'"},
		"top_k":   map[string]any{"type": "integer", "description": "返回条数，默认 3"},
	}, []string{"symptom"})
}
func (t *SearchSolutionsTool) Validate(args map[string]any) error {
	_, err := strArg(args, "symptom")
	return err
}

func (t *SearchSolutionsTool) Execute(ctx context.Context, args map[string]any) (string, error) {
	symptom, _ := strArg(args, "symptom")
	topK := 3
	if v, ok := args["top_k"]; ok {
		if n, ok := v.(float64); ok && n > 0 {
			topK = int(n)
		}
	}
	// 上限守卫：LLM 可能传 top_k=999 想"看全部"，但检索 topK 过大会稀释结果。
	if topK > 10 {
		topK = 10
	}
	results, err := t.index.Search(ctx, symptom, topK)
	if err != nil {
		return "", err
	}
	// 未命中保护：低于阈值的案例与当前故障无关，返回给 LLM 会误导诊断。
	// 实测库内查询 top1 相似度普遍 >0.5，库外无关查询 <0.35，故取 0.35。
	var b strings.Builder
	matched := make([]RAGResult, 0, len(results))
	for _, r := range results {
		if r.Score >= minRelevanceScore {
			matched = append(matched, r)
		}
	}
	if len(matched) == 0 {
		if len(results) == 0 {
			return "故障案例库为空，无法检索。", nil
		}
		fmt.Fprintf(&b, "故障案例库检索「%s」，无匹配案例（最高相似度 %.3f < %.2f）。建议按现象直接分析，不要套用无关案例。",
			symptom, results[0].Score, minRelevanceScore)
		return b.String(), nil
	}
	fmt.Fprintf(&b, "故障案例库检索「%s」，命中 %d 条：\n", symptom, len(matched))
	for i, r := range matched {
		fmt.Fprintf(&b, "%d. [%s] %s（相似度 %.3f）\n   %s\n",
			i+1, r.Chunk.ID, r.Chunk.Title, r.Score, oneLine(r.Chunk.Content))
	}
	return b.String(), nil
}

// 编译期接口检查
var _ Tool = (*SearchSolutionsTool)(nil)
