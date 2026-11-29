package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDefaultScheduler_可校验通过(t *testing.T) {
	cfg := DefaultScheduler()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("默认配置应当合法: %v", err)
	}
}

func TestValidate_拒绝会误判离线的配置(t *testing.T) {
	// heartbeat.timeout <= interval 时，Worker 会在下一次心跳到达前就被判定离线
	cfg := DefaultScheduler()
	cfg.Heartbeat.Timeout = cfg.Heartbeat.Interval

	if err := cfg.Validate(); err == nil {
		t.Fatal("timeout 不大于 interval 的配置必须被拒绝")
	}
}

func TestValidate_拒绝缺失的必填项(t *testing.T) {
	cases := map[string]func(*SchedulerConfig){
		"mysql.database 为空":         func(c *SchedulerConfig) { c.MySQL.Database = "" },
		"redis.addr 为空":             func(c *SchedulerConfig) { c.Redis.Addr = "" },
		"grpc.addr 为空":              func(c *SchedulerConfig) { c.GRPC.Addr = "" },
		"timeout_scan_interval 为 0": func(c *SchedulerConfig) { c.TimeoutScanInterval = 0 },
	}

	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := DefaultScheduler()
			mutate(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatal("非法配置必须被拒绝")
			}
		})
	}
}

func TestLoad_文件不存在时使用默认值(t *testing.T) {
	cfg := DefaultScheduler()
	original := cfg.MySQL.Database

	err := Load(filepath.Join(t.TempDir(), "not-exist.json"), &cfg)
	if err != nil {
		t.Fatalf("文件不存在应静默返回 nil，实际: %v", err)
	}
	if cfg.MySQL.Database != original {
		t.Fatal("文件不存在时不应修改已有配置")
	}
}

func TestLoad_解析合法配置文件(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	content := `{
	  "mysql": {"host": "db.internal", "port": 3307, "user": "u", "password": "p", "database": "d"},
	  "redis": {"addr": "redis:6379"},
	  "grpc": {"addr": ":60051"},
	  "http": {"addr": ":9080"},
	  "heartbeat": {"interval": "5s", "timeout": "20s"},
	  "timeout_scan_interval": "3s"
	}`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := DefaultScheduler()
	if err := Load(path, &cfg); err != nil {
		t.Fatalf("解析失败: %v", err)
	}

	if cfg.MySQL.Host != "db.internal" || cfg.MySQL.Port != 3307 {
		t.Errorf("MySQL 配置未正确加载: %+v", cfg.MySQL)
	}
	if cfg.GRPC.Addr != ":60051" || cfg.HTTP.Addr != ":9080" {
		t.Errorf("监听地址未正确加载: grpc=%s http=%s", cfg.GRPC.Addr, cfg.HTTP.Addr)
	}
	if cfg.Heartbeat.Timeout.Std() != 20*time.Second {
		t.Errorf("心跳超时未正确解析: %v", cfg.Heartbeat.Timeout.Std())
	}
	if cfg.TimeoutScanInterval.Std() != 3*time.Second {
		t.Errorf("巡检周期未正确解析: %v", cfg.TimeoutScanInterval.Std())
	}
	if err := cfg.Validate(); err != nil {
		t.Errorf("加载后的配置应合法: %v", err)
	}
}

func TestLoad_拒绝非法时长(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.json")
	// 时长写成数字而非 "3s" 这类字符串，应当报错而不是静默变成 0
	if err := os.WriteFile(path, []byte(`{"heartbeat":{"interval":3,"timeout":"10s"}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := DefaultScheduler()
	if err := Load(path, &cfg); err == nil {
		t.Fatal("非法时长格式必须被拒绝")
	}
}

func TestDSN_拼接正确(t *testing.T) {
	cfg := MySQLConfig{
		Host: "127.0.0.1", Port: 3306,
		User: "root", Password: "secret", Database: "sched",
	}
	want := "root:secret@tcp(127.0.0.1:3306)/sched?charset=utf8mb4&parseTime=True&loc=Local"
	if got := cfg.DSN(); got != want {
		t.Fatalf("DSN 拼接错误\nwant: %s\ngot:  %s", want, got)
	}
}

func TestApplyEnv_环境变量覆盖(t *testing.T) {
	t.Setenv("DTS_MYSQL_HOST", "env-host")
	t.Setenv("DTS_MYSQL_PORT", "4406")
	t.Setenv("DTS_HEARTBEAT_TIMEOUT", "45s")

	cfg := DefaultScheduler()
	cfg.ApplyEnv()

	if cfg.MySQL.Host != "env-host" {
		t.Errorf("host 未被覆盖: %s", cfg.MySQL.Host)
	}
	if cfg.MySQL.Port != 4406 {
		t.Errorf("port 未被覆盖: %d", cfg.MySQL.Port)
	}
	if cfg.Heartbeat.Timeout.Std() != 45*time.Second {
		t.Errorf("timeout 未被覆盖: %v", cfg.Heartbeat.Timeout.Std())
	}
}

func TestApplyEnv_非法值不破坏原配置(t *testing.T) {
	t.Setenv("DTS_MYSQL_PORT", "not-a-number")
	t.Setenv("DTS_HEARTBEAT_TIMEOUT", "not-a-duration")

	cfg := DefaultScheduler()
	cfg.ApplyEnv()

	if cfg.MySQL.Port != 3306 {
		t.Errorf("非法端口不应覆盖默认值，实际 %d", cfg.MySQL.Port)
	}
	if cfg.Heartbeat.Timeout.Std() != 10*time.Second {
		t.Errorf("非法时长不应覆盖默认值，实际 %v", cfg.Heartbeat.Timeout.Std())
	}
}

func TestDefaultWorker_可校验通过(t *testing.T) {
	cfg := DefaultWorker()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("默认 Worker 配置应当合法: %v", err)
	}

	cfg.SchedulerAddr = ""
	if err := cfg.Validate(); err == nil {
		t.Fatal("缺少 scheduler_addr 必须被拒绝")
	}
}

func TestWorkerApplyEnv_覆盖地址(t *testing.T) {
	t.Setenv("DTS_SCHEDULER_ADDR", "scheduler.internal:50051")
	t.Setenv("DTS_WORKER_ID_PREFIX", "w")

	cfg := DefaultWorker()
	cfg.ApplyEnv()

	if cfg.SchedulerAddr != "scheduler.internal:50051" {
		t.Errorf("scheduler_addr 未被覆盖: %s", cfg.SchedulerAddr)
	}
	if cfg.IDPrefix != "w" {
		t.Errorf("id_prefix 未被覆盖: %s", cfg.IDPrefix)
	}
}
