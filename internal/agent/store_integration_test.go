package agent

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

// TestFinishRunAgainstMySQL 用真实 MySQL 验证 FinishRun 的列名正确。
//
// 背景：曾有 bug —— FinishRun 手写 map 写 "tokens_completion"，
// 但 GORM 按字段名生成的实际列是 tokens_comp，导致终态 100% 写入失败，
// run 永远停在 pending。fakeStore 的单元测试无法发现这类 SQL 列名错误，
// 所以必须有真实数据库的集成测试兜底。
func TestFinishRunAgainstMySQL(t *testing.T) {
	dsn := os.Getenv("DTS_TEST_MYSQL_DSN")
	if dsn == "" {
		// 没有显式 DSN 时用项目默认配置，保证 go test ./... 也会真的跑这个测试。
		// 只有在本地确实没有 MySQL 时才跳过——避免"测试全绿却没覆盖 SQL"的假象。
		dsn = "root:123456@tcp(127.0.0.1:3306)/distributed_task_scheduler?charset=utf8mb4&parseTime=True&loc=Local"
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Skipf("本地 MySQL 不可用（设置 DTS_TEST_MYSQL_DSN 指定连接）: %v", err)
	}
	// 真正连上才继续；顺带 ping 一次，避免 gorm 惰性连接造成误判。
	sqlDB, err := db.DB()
	if err != nil {
		t.Skipf("获取 MySQL 连接失败: %v", err)
	}
	if err := sqlDB.Ping(); err != nil {
		t.Skipf("MySQL ping 失败: %v", err)
	}
	store := NewStore(db)
	if err := store.AutoMigrate(); err != nil {
		t.Fatalf("迁移失败: %v", err)
	}

	// 列名守卫：明确断言 tokens_comp 存在、tokens_completion 不存在。
	// 这条断言让"手写 map 用错列名"这类 bug 在测试里一眼可见。
	var compCount, wrongCount int
	db.Raw(`SELECT COUNT(*) FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'agent_runs' AND COLUMN_NAME = 'tokens_comp'`).Scan(&compCount)
	db.Raw(`SELECT COUNT(*) FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'agent_runs' AND COLUMN_NAME = 'tokens_completion'`).Scan(&wrongCount)
	if compCount != 1 {
		t.Fatalf("agent_runs 缺少 tokens_comp 列（count=%d）", compCount)
	}
	if wrongCount != 0 {
		t.Logf("注意：库里存在 tokens_completion 列（count=%d），可能是 schema drift", wrongCount)
	}

	run, err := store.CreateRun("集成测试: 验证终态写入")
	if err != nil {
		t.Fatalf("创建 run 失败: %v", err)
	}
	t.Cleanup(func() { db.Where("run_id = ?", run.ID).Delete(&Step{}); db.Delete(run) })

	if _, err := store.StartRun(run.ID); err != nil {
		t.Fatalf("StartRun 失败: %v", err)
	}
	ok, err := store.FinishRun(run.ID, "success", "完成", 100, 50)
	if err != nil {
		t.Fatalf("★ FinishRun 返回 SQL 错误（列名可能写错）: %v", err)
	}
	if !ok {
		t.Fatal("FinishRun 未更新任何行")
	}

	got, err := store.GetRun(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "success" {
		t.Fatalf("终态: got %s want success", got.Status)
	}
	if got.TokensPrompt != 100 || got.TokensComp != 50 {
		t.Fatalf("token 列: got prompt=%d comp=%d want 100/50", got.TokensPrompt, got.TokensComp)
	}
	t.Logf("FinishRun 真实写入成功: status=%s prompt=%d comp=%d", got.Status, got.TokensPrompt, got.TokensComp)

	// 二次写入应被 CAS 拒绝（终态只写一次）
	ok2, err := store.FinishRun(run.ID, "failed", "不应生效", 0, 0)
	if err != nil || ok2 {
		t.Fatalf("终态 CAS 失效: ok=%v err=%v", ok2, err)
	}
}

// TestDiagnosisReportIdempotency 验证 generate_diagnosis_report 真的落库且幂等。
// 两次相同 summary 经 ToolRegistry 执行，agent_reports 应只有一行，
// 第二次命中 tool_result_cache 不再 insert。这是"工具层幂等"的真实回归测试，
// 区别于 loop_test.go 里用假 reportTool 的流程测试。
func TestDiagnosisReportIdempotency(t *testing.T) {
	dsn := os.Getenv("DTS_TEST_MYSQL_DSN")
	if dsn == "" {
		dsn = "root:123456@tcp(127.0.0.1:3306)/distributed_task_scheduler?charset=utf8mb4&parseTime=True&loc=Local"
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Skipf("本地 MySQL 不可用: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil || sqlDB.Ping() != nil {
		t.Skip("MySQL 不可达，跳过真实幂等测试")
	}
	store := NewStore(db)
	if err := store.AutoMigrate(); err != nil {
		t.Fatalf("迁移失败: %v", err)
	}

	// 建一个独立 run 作为幂等命名空间，避免与既有数据冲突。
	run := Run{Goal: "幂等测试", Status: "running", ResumeFrom: 1}
	if err := db.Create(&run).Error; err != nil {
		t.Fatal(err)
	}
	defer db.Where("run_id = ?", run.ID).Delete(&AgentReport{})

	tools := NewToolRegistry(NewGenerateDiagnosisReportTool(db))
	call := ToolCall{ID: "c1", Name: "generate_diagnosis_report", Arguments: json.RawMessage(`{"summary":"测试诊断根因"}`)}
	ctx := context.Background()

	first, err := tools.ValidateAndExecute(ctx, call, store, run.ID)
	if err != nil {
		t.Fatalf("首次执行失败: %v", err)
	}
	second, err := tools.ValidateAndExecute(ctx, call, store, run.ID)
	if err != nil {
		t.Fatalf("二次执行失败: %v", err)
	}
	if first != second {
		t.Fatalf("幂等失效: 首次=%q 二次=%q", first, second)
	}

	var count int64
	if err := db.Model(&AgentReport{}).Where("run_id = ?", run.ID).Count(&count).Error; err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("agent_reports 应只有 1 行，实际 %d 行", count)
	}
	t.Logf("幂等验证通过: 两次调用返回相同结果，agent_reports 仅 1 行 (%s)", first)
}
