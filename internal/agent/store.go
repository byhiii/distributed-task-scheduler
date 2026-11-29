package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// RuntimeStore 是 Agent Loop 依赖的存储契约。
// 抽出接口让单元测试可以用内存实现，无需 MySQL——这是"可测试"的工程习惯。
type RuntimeStore interface {
	GetRun(id uint64) (*Run, error)
	LoadResumeState(runID uint64) (*ResumeState, error)
	UpdateResumeFrom(runID uint64, from int) error
	SaveDecision(runID uint64, stepIndex int, resp ChatResponse) error
	SaveStepResult(runID uint64, stepIndex int, callID, result, digest string) error
	FinishRun(id uint64, status, answer string, promptTokens, compTokens int) (bool, error)
	FindCachedResult(runID uint64, argsHash string) (string, bool, error)
	SaveCachedResult(runID uint64, argsHash, result string) error
}

var (
	ErrRunNotFound  = errors.New("run 不存在")
	ErrEpochStale   = errors.New("epoch 已过期（旧 Worker 的写入被拒）")
	ErrDecisionLost = errors.New("决策落库失败，禁止执行工具")
	// ErrRunFinished 是内部哨兵：终态已落库，必须立即终止循环。
	// finish() 成功时返回它而不是 nil，否则调用方会误以为"继续下一步"。
	ErrRunFinished = errors.New("run 已终结")
)

// Store 负责 run / step / 工具幂等缓存的持久化。
type Store struct {
	db *gorm.DB
}

func NewStore(db *gorm.DB) *Store { return &Store{db: db} }

// AutoMigrate 迁移 Agent 运行时的四张表（Run/Step/缓存/诊断报告）。
func (s *Store) AutoMigrate() error {
	return s.db.AutoMigrate(&Run{}, &Step{}, &ToolResultCache{}, &AgentReport{})
}

// ListUnfinished 返回所有未终结的 run，供控制面重启后恢复。
func (s *Store) ListUnfinished() ([]Run, error) {
	var runs []Run
	err := s.db.Where("status IN ?", []string{"pending", "running"}).Find(&runs).Error
	return runs, err
}

// CreateRun 创建一次执行。
func (s *Store) CreateRun(goal string) (*Run, error) {
	run := &Run{Goal: goal, Status: "pending", ResumeFrom: 1}
	if err := s.db.Create(run).Error; err != nil {
		return nil, err
	}
	return run, nil
}

// GetRun 查询一次执行。
func (s *Store) GetRun(id uint64) (*Run, error) {
	var run Run
	if err := s.db.First(&run, id).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrRunNotFound
		}
		return nil, err
	}
	return &run, nil
}

// StartRun 把 run 置为 running，返回当前 epoch（仅控制面授予）。
// epoch 权威在控制面，Worker 不能自己递增——否则新 Worker 抢到锁还没上报时，
// 旧 Worker 先上报，控制面没见过新 epoch 就会接受旧数据。
func (s *Store) StartRun(id uint64) (int, error) {
	var epoch int
	err := s.db.Transaction(func(tx *gorm.DB) error {
		var run Run
		if err := tx.First(&run, id).Error; err != nil {
			return err
		}
		epoch = run.ResumeFrom // 用恢复起点作为版本种子，单调递增语义由调用方保证
		return tx.Model(&Run{}).Where("id = ?", id).Updates(map[string]any{
			"status": "running",
		}).Error
	})
	return epoch, err
}

// SaveDecision 两阶段提交的第一阶段：把本次 LLM 响应的全部 tool_calls
// 一次性落库，每个 call 一行，共享 stepIndex。收到确认前不得执行工具。
func (s *Store) SaveDecision(runID uint64, stepIndex int, resp ChatResponse) error {
	if len(resp.ToolCalls) == 0 {
		return nil
	}
	decisionBytes, err := json.Marshal(resp)
	if err != nil {
		return fmt.Errorf("序列化决策失败: %w", err)
	}
	rows := make([]Step, 0, len(resp.ToolCalls))
	for _, call := range resp.ToolCalls {
		argsHash := HashArgs(call.Name, call.Arguments)
		rows = append(rows, Step{
			RunID:        runID,
			StepIndex:    stepIndex,
			CallID:       call.ID,
			ToolName:     call.Name,
			ArgsJSON:     string(call.Arguments),
			ArgsHash:     argsHash,
			DecisionJSON: string(decisionBytes),
			Status:       "decided",
		})
	}
	// OnConflict DoNothing：HTTP 重试导致重复上报时幂等，不覆盖已完成的结果。
	return s.db.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "run_id"}, {Name: "call_id"}},
		DoNothing: true,
	}).Create(&rows).Error
}

// SaveStepResult 两阶段提交的第二阶段：写入工具执行结果。
// 带 epoch 校验（本简化版 epoch 由控制面授予，暂不启用 fencing 拒绝）。
func (s *Store) SaveStepResult(runID uint64, stepIndex int, callID, result, digest string) error {
	return s.db.Model(&Step{}).
		Where("run_id = ? AND call_id = ? AND step_index = ?", runID, callID, stepIndex).
		Updates(map[string]any{
			"result_full": result, "result_digest": digest, "status": "success",
		}).Error
}

// FinishRun 用 CAS 写终态：只有仍处于 pending/running 的 run 能被终结。
func (s *Store) FinishRun(id uint64, status, finalAnswer string, promptTokens, compTokens int) (bool, error) {
	tx := s.db.Model(&Run{}).
		Where("id = ? AND status IN ?", id, []string{"pending", "running"}).
		Updates(map[string]any{
			"status": status, "final_answer": finalAnswer,
			"tokens_prompt": promptTokens, "tokens_comp": compTokens,
		})
	if tx.Error != nil {
		return false, tx.Error
	}
	return tx.RowsAffected > 0, nil
}

// UpdateResumeFrom 把恢复起点写回 run，供 GET 接口观测。
func (s *Store) UpdateResumeFrom(runID uint64, from int) error {
	return s.db.Model(&Run{}).Where("id = ?", runID).Update("resume_from", from).Error
}

// ListSteps 返回 run 的全部 step 行（按 step_index、call_id 排序）。
// GetReport 返回该 run 落库的诊断报告（可能多条，按时间倒序）。
func (s *Store) GetReport(runID uint64) ([]AgentReport, error) {
	var reports []AgentReport
	if err := s.db.Where("run_id = ?", runID).Order("id DESC").Find(&reports).Error; err != nil {
		return nil, err
	}
	return reports, nil
}

func (s *Store) ListSteps(runID uint64) ([]Step, error) {
	var steps []Step
	err := s.db.Where("run_id = ?", runID).
		Order("step_index ASC, call_id ASC").Find(&steps).Error
	return steps, err
}

// ResumeState 是恢复时从库里读出的状态。
type ResumeState struct {
	ResumeFrom   int
	DoneCalls    map[string]Step // 已成功执行的 call，按 call_id 索引
	DecidedCalls map[int]Step    // 已落库决策但未执行的 step_index → 任一行
}

// ComputeResumeFrom 计算连续成功前缀的下一格。
//
// ★ 关键修正（上一版的 bug）：一个 step_index 对应多个 call（多行），
// 必须按 step_index 分组后判断"该 step 的全部 call 都 success"，
// 不能按行遍历——否则 step 1 的第二个 call 会让 next 错误地停在 2。
func ComputeResumeFrom(steps []Step) int {
	byStep := make(map[int][]Step)
	maxStep := 0
	for _, s := range steps {
		byStep[s.StepIndex] = append(byStep[s.StepIndex], s)
		if s.StepIndex > maxStep {
			maxStep = s.StepIndex
		}
	}
	next := 1
	for next <= maxStep {
		calls, ok := byStep[next]
		if !ok || len(calls) == 0 {
			break
		}
		allSuccess := true
		for _, c := range calls {
			if c.Status != "success" {
				allSuccess = false
				break
			}
		}
		if !allSuccess {
			break
		}
		next++
	}
	return next
}

// LoadResumeState 从库里重建恢复状态。
func (s *Store) LoadResumeState(runID uint64) (*ResumeState, error) {
	steps, err := s.ListSteps(runID)
	if err != nil {
		return nil, err
	}
	state := &ResumeState{
		ResumeFrom:   ComputeResumeFrom(steps),
		DoneCalls:    make(map[string]Step),
		DecidedCalls: make(map[int]Step),
	}
	for _, st := range steps {
		if st.Status == "success" {
			state.DoneCalls[st.CallID] = st
		}
		if st.Status == "decided" {
			if _, exists := state.DecidedCalls[st.StepIndex]; !exists {
				state.DecidedCalls[st.StepIndex] = st
			}
		}
	}
	return state, nil
}

// FindCachedResult 查工具层幂等缓存。命中则直接返回，不重复产生副作用。
func (s *Store) FindCachedResult(runID uint64, argsHash string) (string, bool, error) {
	var cache ToolResultCache
	err := s.db.Where("run_id = ? AND args_hash = ?", runID, argsHash).First(&cache).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return cache.Result, cache.Status == "success", nil
}

// SaveCachedResult 写入工具层幂等缓存。命中冲突时保留先到者。
func (s *Store) SaveCachedResult(runID uint64, argsHash, result string) error {
	row := ToolResultCache{RunID: runID, ArgsHash: argsHash, Result: result, Status: "success"}
	return s.db.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "run_id"}, {Name: "args_hash"}},
		DoNothing: true,
	}).Create(&row).Error
}

// HashArgs 计算工具调用的幂等键：tool_name + 规范化参数。
func HashArgs(toolName string, args json.RawMessage) string {
	var obj any
	if err := json.Unmarshal(args, &obj); err == nil {
		if normalized, err := json.Marshal(obj); err == nil {
			args = normalized
		}
	}
	sum := sha256.Sum256([]byte(toolName + "|" + string(args)))
	return hex.EncodeToString(sum[:])
}

// SortToolCalls 按 call_id 排序，保证重建上下文时 tool message 顺序稳定。
func SortToolCalls(calls []ToolCall) []ToolCall {
	out := append([]ToolCall(nil), calls...)
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
