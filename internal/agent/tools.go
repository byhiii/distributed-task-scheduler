package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"distributed-task-scheduler/internal/model"
	"distributed-task-scheduler/internal/repository"

	"gorm.io/gorm"
)

// Tool 是带业务语义的工具。通用工具（read_file 之类）会让 Agent 失去存在价值。
type Tool interface {
	Name() string
	Description() string
	Schema() ToolSchema
	// Validate 返回精确的参数错误，回灌给 LLM 时指明哪个字段错了。
	Validate(args map[string]any) error
	Execute(ctx context.Context, args map[string]any) (string, error)
	// HasSideEffect 标记副作用工具，执行前必须走幂等缓存。
	HasSideEffect() bool
}

// ToolRegistry 管理工具集合，并暴露 Function Calling schema。
type ToolRegistry struct {
	tools map[string]Tool
}

func NewToolRegistry(tools ...Tool) *ToolRegistry {
	r := &ToolRegistry{tools: make(map[string]Tool, len(tools))}
	for _, t := range tools {
		r.tools[t.Name()] = t
	}
	return r
}

func (r *ToolRegistry) Schemas() []ToolSchema {
	out := make([]ToolSchema, 0, len(r.tools))
	for _, t := range r.tools {
		out = append(out, t.Schema())
	}
	return out
}

func (r *ToolRegistry) Get(name string) (Tool, bool) {
	t, ok := r.tools[name]
	return t, ok
}

// ValidateAndExecute 校验参数后执行工具。校验失败回灌精确错误而非笼统"参数错误"。
func (r *ToolRegistry) ValidateAndExecute(ctx context.Context, call ToolCall, store RuntimeStore, runID uint64) (string, error) {
	tool, ok := r.Get(call.Name)
	if !ok {
		return "", fmt.Errorf("工具 %q 不存在；可用工具: %s", call.Name, strings.Join(r.names(), ", "))
	}
	var args map[string]any
	if err := json.Unmarshal(call.Arguments, &args); err != nil {
		return "", fmt.Errorf("工具 %q 的 arguments 不是合法 JSON: %v", call.Name, err)
	}
	if err := tool.Validate(args); err != nil {
		return "", fmt.Errorf("工具 %q 参数错误: %v", call.Name, err)
	}
	if tool.HasSideEffect() {
		hash := HashArgs(call.Name, call.Arguments)
		if cached, hit, err := store.FindCachedResult(runID, hash); err != nil {
			return "", err
		} else if hit {
			return cached, nil
		}
		// 注入当前 run，供落库类工具（诊断报告）关联 run_id。
		result, err := tool.Execute(withRunID(ctx, runID), args)
		if err != nil {
			return "", err
		}
		if err := store.SaveCachedResult(runID, hash, result); err != nil {
			return "", err
		}
		return result, nil
	}
	return tool.Execute(ctx, args)
}

func (r *ToolRegistry) names() []string {
	out := make([]string, 0, len(r.tools))
	for n := range r.tools {
		out = append(out, n)
	}
	return out
}

func schema(name, desc string, props map[string]any, required []string) ToolSchema {
	return ToolSchema{
		Name: name, Description: desc,
		Parameters: mustJSON(map[string]any{
			"type": "object", "properties": props, "required": required,
		}),
	}
}

func mustJSON(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}

func intArg(args map[string]any, key string) (int, error) {
	v, ok := args[key]
	if !ok {
		return 0, fmt.Errorf("缺少必填字段 %q", key)
	}
	n, ok := v.(float64)
	if !ok || n <= 0 || n != float64(int(n)) {
		return 0, fmt.Errorf("%s 必须是正整数", key)
	}
	return int(n), nil
}

func strArg(args map[string]any, key string) (string, error) {
	v, ok := args[key]
	if !ok {
		return "", fmt.Errorf("缺少必填字段 %q", key)
	}
	s, ok := v.(string)
	if !ok || strings.TrimSpace(s) == "" {
		return "", fmt.Errorf("%s 必须是非空字符串", key)
	}
	return s, nil
}

// --- 工具 1：查询失败实例 ---
type QueryFailedInstancesTool struct {
	repo *repository.JobInstanceRepo
}

func NewQueryFailedInstancesTool(repo *repository.JobInstanceRepo) *QueryFailedInstancesTool {
	return &QueryFailedInstancesTool{repo: repo}
}

func (t *QueryFailedInstancesTool) Name() string { return "query_failed_instances" }
func (t *QueryFailedInstancesTool) Description() string {
	return "查询最近 N 小时内失败的任务实例，用于定位调度系统的问题。"
}
func (t *QueryFailedInstancesTool) HasSideEffect() bool { return false }
func (t *QueryFailedInstancesTool) Schema() ToolSchema {
	return schema(t.Name(), t.Description(), map[string]any{
		"hours": map[string]any{"type": "integer", "description": "回看小时数，必须是正整数"},
	}, []string{"hours"})
}
func (t *QueryFailedInstancesTool) Validate(args map[string]any) error {
	_, err := intArg(args, "hours")
	return err
}
func (t *QueryFailedInstancesTool) Execute(ctx context.Context, args map[string]any) (string, error) {
	hours, _ := intArg(args, "hours")
	since := time.Now().Add(-time.Duration(hours) * time.Hour)
	var instances []model.JobInstance
	if err := t.repo.GetDB().Where("status = ? AND created_at >= ?", "failed", since).
		Order("created_at DESC").Limit(20).Find(&instances).Error; err != nil {
		return "", err
	}
	if len(instances) == 0 {
		return fmt.Sprintf("最近 %d 小时没有失败实例。", hours), nil
	}
	var b strings.Builder
	fmt.Fprintf(&b, "最近 %d 小时共发现 %d 条失败实例（最多展示 20 条）：\n", hours, len(instances))
	for _, inst := range instances {
		fmt.Fprintf(&b, "- id=%s job=%d worker=%s error=%s\n",
			inst.ID, inst.JobID, inst.WorkerID, oneLine(inst.Error))
	}
	return b.String(), nil
}

// --- 工具 2：查询 Worker 健康 ---
type QueryWorkerHealthTool struct {
	db *gorm.DB
}

func NewQueryWorkerHealthTool(db *gorm.DB) *QueryWorkerHealthTool {
	return &QueryWorkerHealthTool{db: db}
}

func (t *QueryWorkerHealthTool) Name() string { return "query_worker_health" }
func (t *QueryWorkerHealthTool) Description() string {
	return "查询所有执行器（Worker）的在线状态与最后心跳时间。"
}
func (t *QueryWorkerHealthTool) HasSideEffect() bool { return false }
func (t *QueryWorkerHealthTool) Schema() ToolSchema {
	return schema(t.Name(), t.Description(), map[string]any{}, []string{})
}
func (t *QueryWorkerHealthTool) Validate(map[string]any) error { return nil }
func (t *QueryWorkerHealthTool) Execute(ctx context.Context, _ map[string]any) (string, error) {
	var workers []model.Worker
	if err := t.db.WithContext(ctx).Order("id").Find(&workers).Error; err != nil {
		return "", err
	}
	if len(workers) == 0 {
		return "当前没有已注册的 Worker。", nil
	}
	var b strings.Builder
	b.WriteString("Worker 状态：\n")
	for _, w := range workers {
		fmt.Fprintf(&b, "- %s status=%s last_heartbeat=%s\n",
			w.ID, w.Status, w.LastHeartbeat.Format(time.RFC3339))
	}
	return b.String(), nil
}

// --- 工具 3：查询实例详情 ---
type QueryInstanceDetailTool struct {
	repo *repository.JobInstanceRepo
}

func NewQueryInstanceDetailTool(repo *repository.JobInstanceRepo) *QueryInstanceDetailTool {
	return &QueryInstanceDetailTool{repo: repo}
}

func (t *QueryInstanceDetailTool) Name() string { return "query_instance_detail" }
func (t *QueryInstanceDetailTool) Description() string {
	return "查询单个任务实例的完整输出与错误信息。"
}
func (t *QueryInstanceDetailTool) HasSideEffect() bool { return false }
func (t *QueryInstanceDetailTool) Schema() ToolSchema {
	return schema(t.Name(), t.Description(), map[string]any{
		"instance_id": map[string]any{"type": "string", "description": "实例 ID"},
	}, []string{"instance_id"})
}
func (t *QueryInstanceDetailTool) Validate(args map[string]any) error {
	_, err := strArg(args, "instance_id")
	return err
}
func (t *QueryInstanceDetailTool) Execute(ctx context.Context, args map[string]any) (string, error) {
	id, _ := strArg(args, "instance_id")
	var inst model.JobInstance
	if err := t.repo.GetDB().WithContext(ctx).Where("id = ?", id).First(&inst).Error; err != nil {
		return "", fmt.Errorf("查询实例 %s 失败: %w", id, err)
	}
	return fmt.Sprintf("实例 %s: status=%s job=%d worker=%s output=%s error=%s",
		inst.ID, inst.Status, inst.JobID, inst.WorkerID,
		oneLine(inst.Output), oneLine(inst.Error)), nil
}

// runIDKey 用 context 传递当前 run，避免工具实例共享状态导致数据竞争。
type runIDKeyType struct{}

func withRunID(ctx context.Context, id uint64) context.Context {
	return context.WithValue(ctx, runIDKeyType{}, id)
}

func runIDFrom(ctx context.Context) uint64 {
	id, _ := ctx.Value(runIDKeyType{}).(uint64)
	return id
}

// --- 工具 4：生成诊断报告（副作用工具，走幂等缓存） ---
// 报告真正落库到 agent_reports，run_id 由 context 注入。
// 这样 tool_result_cache 缓存的是"已创建的报告 ID"，幂等演示有真实对象可验证。
type GenerateDiagnosisReportTool struct {
	db *gorm.DB
}

func NewGenerateDiagnosisReportTool(db *gorm.DB) *GenerateDiagnosisReportTool {
	return &GenerateDiagnosisReportTool{db: db}
}

func (t *GenerateDiagnosisReportTool) Name() string { return "generate_diagnosis_report" }
func (t *GenerateDiagnosisReportTool) Description() string {
	return "把诊断结论落库为报告。带副作用，同参数重复调用会返回上次结果。"
}
func (t *GenerateDiagnosisReportTool) HasSideEffect() bool { return true }
func (t *GenerateDiagnosisReportTool) Schema() ToolSchema {
	return schema(t.Name(), t.Description(), map[string]any{
		"summary": map[string]any{"type": "string", "description": "诊断结论"},
	}, []string{"summary"})
}
func (t *GenerateDiagnosisReportTool) Validate(args map[string]any) error {
	_, err := strArg(args, "summary")
	return err
}
func (t *GenerateDiagnosisReportTool) Execute(ctx context.Context, args map[string]any) (string, error) {
	summary, _ := strArg(args, "summary")
	if t.db == nil {
		return "", fmt.Errorf("诊断报告工具未配置数据库")
	}
	runID := runIDFrom(ctx)
	report := AgentReport{RunID: runID, Summary: summary}
	if err := t.db.WithContext(ctx).Create(&report).Error; err != nil {
		return "", fmt.Errorf("落库诊断报告失败: %w", err)
	}
	return fmt.Sprintf("报告已落库: id=%d run_id=%d summary=%s", report.ID, runID, summary), nil
}

func oneLine(s string) string {
	s = strings.ReplaceAll(s, "\n", " ")
	// 按 rune 截断：UTF-8 汉字占 3 字节，用字节下标 s[:200] 会从中间切断
	// 一个汉字，产生非法 UTF-8 序列，MySQL 写入时报 Error 1366。
	// mock 返回 ASCII 时不会触发，真实 LLM/RAG 返回中文时 100% 踩到。
	const maxRunes = 200
	runes := []rune(s)
	if len(runes) > maxRunes {
		return string(runes[:maxRunes]) + "..."
	}
	return s
}
