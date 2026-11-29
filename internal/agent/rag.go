package agent

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
)

// KnowledgeChunk 是一条可检索的知识片段。
// 本项目的语料来自 README 里记录的 10 个真实修复经验，作为失败案例库。
type KnowledgeChunk struct {
	ID      string `json:"id"`
	Title   string `json:"title"`
	Content string `json:"content"`
}

// DefaultKnowledge 是内置的故障修复案例库。
// RAG 与诊断场景挂钩：查到失败实例后，用错误现象检索"历史上这类问题怎么修的"。
var DefaultKnowledge = []KnowledgeChunk{
	{ID: "fix-01", Title: "分布式锁持锁区间过短", Content: "多调度中心重复调度：持锁区间改为覆盖下发到终态落库的完整过程，并引入看门狗按 3 秒周期续期。锁丢失时拒绝结果上报。"},
	{ID: "fix-02", Title: "终态并发改写一致", Content: "结果上报、超时巡检、用户取消三条路径并发改写同一条记录：以 CAS 条件更新作为终态唯一入口，只有第一个生效，避免重复计数。"},
	{ID: "fix-03", Title: "echo 类瞬时任务卡 running", Content: "任务执行极快时结果上报早于状态置 running：把状态流转置于任务下发之前，避免实例永久卡在 running。"},
	{ID: "fix-04", Title: "fork 后代进程残留孤儿", Content: "任务 fork 出子进程后超时取消只杀父进程：把子进程放入独立进程组，超时或取消时 kill(-pid) 终止整棵进程树。"},
	{ID: "fix-05", Title: "Worker 断连无法恢复", Content: "Worker 掉线后任务永久挂起：实现心跳巡检与指数退避重连，1s 起、2s、4s 封顶 30s，10s 未收心跳判定离线。"},
	{ID: "fix-06", Title: "指标对不上账", Content: "任务成功率与延迟口径不对称：保证 success + failed + canceled == finished_total，终态只在唯一入口结算。"},
	{ID: "fix-07", Title: "删除任务后孤儿实例", Content: "任务定义被删后 running 实例无人监控：启动时按 deleted_at IS NULL 显式收敛孤儿实例为失败。"},
	{ID: "fix-08", Title: "Agent 终态列名写错", Content: "FinishRun 手写 map 用 tokens_completion 但数据库列是 tokens_comp，Error 1054 导致 run 永久 pending：显式声明 gorm column 并补真实 MySQL 集成测试。"},
	{ID: "fix-09", Title: "Agent 异步任务 context 取消", Content: "HTTP 响应返回后 Gin 取消 request context，Agent 收到 context canceled 中断：异步 goroutine 必须用 context.Background()。"},
	{ID: "fix-10", Title: "Agent mock 只走浅路径", Content: "MockProvider 默认无 tool_calls，Agent 一步收尾 steps 和 token 全为 0：默认 mock 内置完整诊断脚本并加回归断言。"},
	// 以下为端到端压测与多轮审计中真实发现的 bug，均有 commit 可追溯。
	{ID: "fix-11", Title: "UTF-8 字节截断导致中文写入失败", Content: "oneLine 用 s[:200] 按字节切中文，从汉字中间切断产生非法 UTF-8，MySQL 写 result_digest 报 Error 1366；mock 返回 ASCII 不触发，真实 LLM 返回中文必现：改为按 rune 截断。"},
	{ID: "fix-12", Title: "终态写入列名与模型不一致", Content: "FinishRun 手写 map 用 tokens_completion，GORM 实际列是 tokens_comp，Error 1054 导致 run 永久停 pending：集成测试用 information_schema 断言列存在，堵住 fakeStore 覆盖不到的 SQL 路径。"},
	{ID: "fix-13", Title: "看门狗自查释放锁时自死锁", Content: "看门狗自查发现实例终态后调 release，而 release 在 once.Do 里等 done，done 只能由该 goroutine 自己关闭，形成死锁闭环：拆分 releaseOnce（不等 done）与外部 release（等 done），自查路径调前者。"},
	{ID: "fix-14", Title: "重试实例 ID 累加超出列长", Content: "重试 ID 用 %s-retry-%d 拼接，第二次重试变成 ...-retry-1-retry-2 超出 varchar(36)，Error 1406 导致重试永久失败：用正则剥离已有后缀，始终基于原始 ID 生成。"},
	{ID: "fix-15", Title: "重试路径状态流转顺序颠倒", Content: "主路径先置 running+deadline 再下发，重试路径却先下发后流转：毫秒级上报时结果处理可能先于 deadline 登记，残留 deadline 被超时巡检误判 scheduler timeout：统一为先流转再下发。"},
	{ID: "fix-16", Title: "实例终态后分布式锁泄漏", Content: "Worker 掉线批量清理绕过 finishInstance 不释放锁，看门狗无限续期导致该 job 永久不再调度：看门狗每轮自查实例状态，终态即自我释放，作为所有终态路径的统一兜底。"},
	{ID: "fix-17", Title: "instanceID 跨 goroutine 数据竞争", Content: "看门狗 goroutine 读 instanceID 指针、主 goroutine 写，无同步产生 data race：用 sync.RWMutex 保护读写。"},
	{ID: "fix-18", Title: "取消计数器缺失导致指标不变式失效", Content: "finished_total 在 finishInstance 无条件累加，switch 只有 success/failed 两分支，用户取消推高 finished 却无分子：新增 JobCanceledTotal 并补 case。"},
	{ID: "fix-19", Title: "重试实例不计 JobTotal 破坏不变式", Content: "RetryTask 创建新实例下发不经过 executeJob，没有 JobTotal.Inc，失败时却增加 finished_total 导致 finished>total：创建成功后补记 JobTotal。"},
	{ID: "fix-20", Title: "压测脚本进程拿不到 MySQL 密码", Content: "config.json 密码清空后，Q() 客户端函数有环境变量默认值能连，但启动 scheduler 时没 export 该变量，子进程读到空密码报 Access denied (using password: NO)：启动进程前统一 export。"},
	{ID: "fix-21", Title: "压测重试ID与测试脚本路径问题", Content: "Windows cmd 执行器下带引号的绝对路径被重复拼接导致 python 无法打开脚本：改用无引号短路径；同时发现 id 列 varchar(36) 与重试ID累加冲突。"},
	{ID: "fix-22", Title: "文档声称已修复但代码未改", Content: "README 称分布式锁持锁区间已覆盖到终态落库，但代码 defer releaseLock 仍在下发处：审计发现后真正把释放移到 finishInstance；教训是文档必须与代码一致。"},
	{ID: "fix-23", Title: "评测集数量注释漂移", Content: "evalCases 注释写 10 条、实际已扩到 20 条，两处注释不一致：统一为真实条数；同类问题还有终态唯一入口的绝对化表述。"},
}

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
