package agent

import "time"

// Run 是一次 Agent 执行。状态与恢复起点是权威数据，存在控制面 MySQL。
type Run struct {
	ID           uint64 `gorm:"primaryKey;autoIncrement" json:"id"`
	Goal         string `gorm:"type:text;not null" json:"goal"`
	Status       string `gorm:"size:16;not null;default:pending;index" json:"status"`
	ResumeFrom   int    `gorm:"not null;default:1" json:"resume_from"`
	FinalAnswer  string `gorm:"type:text" json:"final_answer,omitempty"`
	TokensPrompt int    `gorm:"column:tokens_prompt;default:0" json:"tokens_prompt"`
	// 显式列名 tokens_comp：与数据库实际列一致，避免手写 map 时用错名字。
	// json 标签保留 tokens_completion 对外语义不变。
	TokensComp int       `gorm:"column:tokens_comp;default:0" json:"tokens_completion"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

func (Run) TableName() string { return "agent_runs" }

// Step 是一次 LLM 决策里的单个 tool_call。
//
// ★ 唯一键是 (run_id, call_id) 而不是 (run_id, step_index)：
// LLM 一次响应常返回多个 tool_call，它们共享 step_index；
// 用 (run_id, step_index) 会让第二个 call 直接唯一键冲突。
type Step struct {
	ID           uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	RunID        uint64    `gorm:"not null;index:idx_run_call,unique" json:"run_id"`
	StepIndex    int       `gorm:"not null;index" json:"step_index"`
	CallID       string    `gorm:"size:64;not null;index:idx_run_call,unique" json:"call_id"`
	ToolName     string    `gorm:"size:64" json:"tool_name"`
	ArgsJSON     string    `gorm:"type:text" json:"args_json"`
	ArgsHash     string    `gorm:"size:64;index" json:"args_hash"`
	DecisionJSON string    `gorm:"type:text" json:"decision_json,omitempty"`
	ResultFull   string    `gorm:"type:text" json:"result_full,omitempty"`
	ResultDigest string    `gorm:"size:256" json:"result_digest,omitempty"`
	Status       string    `gorm:"size:16;not null;default:decided" json:"status"`
	CreatedAt    time.Time `json:"created_at"`
}

func (Step) TableName() string { return "agent_steps" }

// ToolResultCache 是工具层幂等键的落点。
// 带副作用的工具执行前先查：命中直接返回，不重复产生外部调用。
type ToolResultCache struct {
	ID        uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	RunID     uint64    `gorm:"not null;index:idx_run_hash,unique" json:"run_id"`
	ArgsHash  string    `gorm:"size:64;not null;index:idx_run_hash,unique" json:"args_hash"`
	Result    string    `gorm:"type:text" json:"result"`
	Status    string    `gorm:"size:16;default:success" json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

func (ToolResultCache) TableName() string { return "tool_result_cache" }

// AgentReport 是诊断工具真正落库的报告。
// 存在意义：让 generate_diagnosis_report 这个副作用工具有真实的持久化对象，
// 从而使"同参数重复调用命中 tool_result_cache、不重复建报告"的幂等演示可验证。
type AgentReport struct {
	ID        uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	RunID     uint64    `gorm:"not null;index" json:"run_id"`
	Summary   string    `gorm:"type:text;not null" json:"summary"`
	CreatedAt time.Time `json:"created_at"`
}

func (AgentReport) TableName() string { return "agent_reports" }
