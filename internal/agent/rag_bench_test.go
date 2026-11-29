package agent

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"
	"time"
)

// BenchmarkVectorScan5000x1024 实测 5000 个 1024 维 float32 向量的全量余弦扫描。
//
// 用途：回答"为什么不用向量库"——用硬数字说明在这个语料规模下，
// 内存暴力扫描的延迟远低于Milvus/HNSW 的网络往返开销，引入向量库得不偿失。
//
// 对应 docs/AGENT-REDESIGN.md §9 的基准要求：记录 ns/op、P50/P99。
func BenchmarkVectorScan5000x1024(b *testing.B) {
	const (
		n    = 5000
		dim  = 1024
		topK = 5
		seed = 42
	)
	// 固定种子生成可复现的向量
	rng := rand.New(rand.NewSource(seed))
	vectors := make([][]float32, n)
	for i := range vectors {
		v := make([]float32, dim)
		for j := range v {
			v[j] = rng.Float32()*2 - 1
		}
		vectors[i] = v
	}
	query := make([]float32, dim)
	for j := range query {
		query[j] = rng.Float32()*2 - 1
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		scanTopK(query, vectors, topK)
	}
}

// scanTopK 与 RAGIndex.Search 核心算法一致：全量余弦 + 部分排序。
func scanTopK(query []float32, vectors [][]float32, topK int) []int {
	scored := make([]struct {
		idx   int
		score float64
	}, len(vectors))
	for i, v := range vectors {
		scored[i] = struct {
			idx   int
			score float64
		}{i, cosine(query, v)}
	}
	sort.Slice(scored, func(i, j int) bool { return scored[i].score > scored[j].score })
	if topK > len(scored) {
		topK = len(scored)
	}
	out := make([]int, topK)
	for i := 0; i < topK; i++ {
		out[i] = scored[i].idx
	}
	return out
}

// TestVectorScanLatencyPercentiles 用固定样本量测 P50/P99，
// 配合 Benchmark 的 ns/op 给出完整的延迟画像。
func TestVectorScanLatencyPercentiles(t *testing.T) {
	if testing.Short() {
		t.Skip("short mode")
	}
	const (
		n    = 5000
		dim  = 1024
		iter = 200
	)
	rng := rand.New(rand.NewSource(42))
	vectors := make([][]float32, n)
	for i := range vectors {
		v := make([]float32, dim)
		for j := range v {
			v[j] = rng.Float32()*2 - 1
		}
		vectors[i] = v
	}
	query := make([]float32, dim)
	for j := range query {
		query[j] = rng.Float32()*2 - 1
	}

	// 预热
	for i := 0; i < 10; i++ {
		scanTopK(query, vectors, 5)
	}
	lat := make([]float64, iter)
	for i := 0; i < iter; i++ {
		start := time.Now()
		scanTopK(query, vectors, 5)
		lat[i] = float64(time.Since(start).Nanoseconds()) / 1e6 // ms
	}
	sort.Float64s(lat)
	p50 := lat[int(float64(iter)*0.5)]
	p99 := lat[int(float64(iter)*0.99)]
	t.Logf("5000x1024 暴力余弦扫描 (n=%d): P50=%.3f ms  P99=%.3f ms", iter, p50, p99)
	fmt.Printf("VECTOR_SCAN_RESULT dim=%d n=%d iter=%d p50_ms=%.3f p99_ms=%.3f\n",
		dim, n, iter, p50, p99)
}
