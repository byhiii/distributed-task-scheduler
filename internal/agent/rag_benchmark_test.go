package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
)

// TestRAGBenchmark 用 knowledge/rag_eval.jsonl 跑可复现的 RAG 检索评测。
// 需要真实 LLM 环境变量；无凭据时 skip，不阻塞常规测试。
// 指标：Recall@5 / MRR@10 / nDCG@5 / 域外拒绝率，均带 Wilson 95% CI。
func TestRAGBenchmark(t *testing.T) {
	baseURL := os.Getenv("DTS_LLM_BASE_URL")
	key := os.Getenv("DTS_LLM_API_KEY")
	model := os.Getenv("DTS_LLM_MODEL")
	embed := os.Getenv("DTS_LLM_EMBED_MODEL")
	if baseURL == "" || key == "" || model == "" || embed == "" {
		t.Skip("设置 DTS_LLM_BASE_URL/API_KEY/MODEL/EMBED_MODEL 后运行")
	}

	f, err := os.Open(filepath.Join("knowledge", "rag_eval.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var cases []ragEvalCase
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var c ragEvalCase
		if err := json.Unmarshal(sc.Bytes(), &c); err != nil {
			t.Fatal(err)
		}
		cases = append(cases, c)
	}

	provider := newEmbeddingProvider(baseURL, key, model, embed)
	ctx := context.Background()
	idx, err := NewRAGIndex(ctx, provider, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("知识库 %d 条，评测集 %d 条", len(DefaultKnowledge), len(cases))

	// 域内：gold 按精确 chunk ID 判定；按 split 分别报告，test 为真正 held-out。
	for _, split := range []string{"train", "dev", "test"} {
		var inCases []ragEvalCase
		for _, c := range cases {
			if c.Type == "in_domain" && c.Split == split {
				inCases = append(inCases, c)
			}
		}
		if len(inCases) == 0 {
			continue
		}
		hit5, mrrSum, ndcgSum := 0, 0.0, 0.0
		for _, c := range inCases {
			res, err := idx.Search(ctx, c.Query, 10)
			if err != nil {
				t.Fatalf("检索 %s: %v", c.ID, err)
			}
			gold := map[string]bool{}
			for _, g := range c.GoldIDs {
				gold[g] = true
			}
			rank, dcg := 0, 0.0
			for i, r := range res {
				if gold[r.Chunk.ID] {
					if rank == 0 {
						rank = i + 1
					}
					dcg += 1.0 / math.Log2(float64(i+2))
				}
			}
			if rank > 0 {
				mrrSum += 1.0 / float64(rank)
				if rank <= 5 {
					hit5++
					idcg := 0.0
					for i := 0; i < 5; i++ {
						idcg += 1.0 / math.Log2(float64(i+2))
					}
					ndcgSum += dcg / idcg
				}
			}
		}
		n := len(inCases)
		recall := float64(hit5) / float64(n) * 100
		lo, hi := wilsonInterval(hit5, n)
		t.Logf("域内/%s(n=%d): Recall@5 %.1f%% [CI %.1f-%.1f] MRR@10 %.4f nDCG@5 %.4f",
			split, n, recall, lo*100, hi*100, mrrSum/float64(n), ndcgSum/float64(n))
	}

	// 域外：低于阈值才算正确拒绝
	var oodCases []ragEvalCase
	for _, c := range cases {
		if c.Type == "ood" {
			oodCases = append(oodCases, c)
		}
	}
	rejected := 0
	for _, c := range oodCases {
		res, err := idx.Search(ctx, c.Query, 3)
		if err != nil || len(res) == 0 {
			continue
		}
		if res[0].Score < minRelevanceScore {
			rejected++
		}
	}
	m := len(oodCases)
	rlo, rhi := wilsonInterval(rejected, m)
	t.Logf("域外(n=%d): 拒绝率 %.1f%% [CI %.1f-%.1f]", m,
		float64(rejected)/float64(m)*100, rlo*100, rhi*100)
}

type ragEvalCase struct {
	ID      string   `json:"id"`
	Query   string   `json:"query"`
	GoldIDs []string `json:"gold_ids"`
	Source  string   `json:"source"`
	Type    string   `json:"type"`
	Split   string   `json:"split"`
}

func wilsonInterval(hit, n int) (float64, float64) {
	if n == 0 {
		return 0, 0
	}
	z := 1.96
	p := float64(hit) / float64(n)
	den := 1 + z*z/float64(n)
	center := (p + z*z/(2*float64(n))) / den
	delta := z * math.Sqrt(p*(1-p)/float64(n)+z*z/(4*float64(n)*float64(n))) / den
	return center - delta, center + delta
}

func newEmbeddingProvider(baseURL, key, model, embed string) Provider {
	return NewOpenAIProvider(OpenAIConfig{
		BaseURL: baseURL, APIKey: key, ChatModel: model, EmbedModel: embed,
	}, "rag-bench")
}
