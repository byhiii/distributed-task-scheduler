package agent

import (
	"context"
	"testing"
)

// TestMockRAGQuality 验证默认 mock 的伪 embedding 有真实区分度。
// 之前用 vec[0]=i+1 的假向量，检索结果按 chunk 顺序返回、与查询无关，
// 演示时"任务卡在 running"会命中错误的案例——比没有 RAG 更尴尬。
func TestMockRAGQuality(t *testing.T) {
	idx, err := NewRAGIndex(context.Background(), NewMockProvider(), nil)
	if err != nil {
		t.Fatal(err)
	}
	results, err := idx.Search(context.Background(), "任务卡在 running", 3)
	if err != nil {
		t.Fatal(err)
	}
	// 知识库按四视角拆解，同一 bug 有多个 chunk；用 Source 溯源字段判断命中。
	if len(results) == 0 || results[0].Chunk.Source != "fix-03" {
		t.Fatalf("Top1 应命中 fix-03(echo 卡 running) 的某个视角，实际 %+v", results)
	}
	if results[0].Score <= results[1].Score {
		t.Fatalf("Top1 分数应显著高于 Top2: %.3f vs %.3f", results[0].Score, results[1].Score)
	}
}
