// Package config 负责加载运行期配置。
//
// 优先级：命令行参数 -config 指定的文件 > 默认路径 configs/config.json
//
//	> 内置默认值。所有字段都可用环境变量覆盖，便于容器化部署。
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strconv"
	"time"
)

// Duration 是可被 JSON 反序列化的时长类型，接受 "10s" / "1m" 这类字符串
type Duration time.Duration

func (d *Duration) UnmarshalJSON(b []byte) error {
	var raw string
	if err := json.Unmarshal(b, &raw); err != nil {
		return fmt.Errorf("时长必须是字符串（如 \"10s\"）: %w", err)
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return err
	}
	*d = Duration(parsed)
	return nil
}

func (d Duration) Std() time.Duration { return time.Duration(d) }

type MySQLConfig struct {
	Host     string `json:"host"`
	Port     int    `json:"port"`
	User     string `json:"user"`
	Password string `json:"password"`
	Database string `json:"database"`
}

// DSN 组装 GORM 使用的 MySQL 连接串
func (c MySQLConfig) DSN() string {
	return fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local",
		c.User, c.Password, c.Host, c.Port, c.Database)
}

type RedisConfig struct {
	Addr     string `json:"addr"`
	Password string `json:"password"`
	DB       int    `json:"db"`
}

type GRPCConfig struct {
	Addr string `json:"addr"`
}

type HTTPConfig struct {
	Addr string `json:"addr"`
}

// HeartbeatConfig 心跳相关参数，Scheduler 与 Worker 共用同一组语义
type HeartbeatConfig struct {
	// Interval Worker 上报心跳的周期
	Interval Duration `json:"interval"`
	// Timeout Scheduler 判定 Worker 离线的心跳超时
	Timeout Duration `json:"timeout"`
}

// AgentConfig Agent Runtime 的 LLM Provider 配置。
// 默认走 mock（断网可跑），演示时切 ollama，开发时切 openai_compatible。
type AgentConfig struct {
	Provider   string `json:"provider"`    // mock / ollama / openai_compatible
	BaseURL    string `json:"base_url"`
	APIKey     string `json:"api_key"`
	ChatModel  string `json:"chat_model"`
	EmbedModel string `json:"embed_model"`
	Timeout    string `json:"timeout"`
}

// SchedulerConfig 调度中心的完整配置
type SchedulerConfig struct {
	MySQL     MySQLConfig     `json:"mysql"`
	Redis     RedisConfig     `json:"redis"`
	GRPC      GRPCConfig      `json:"grpc"`
	HTTP      HTTPConfig      `json:"http"`
	Heartbeat HeartbeatConfig `json:"heartbeat"`
	// TimeoutScanInterval 超时巡检周期：Worker 假死时由它兜底判定任务超时
	TimeoutScanInterval Duration `json:"timeout_scan_interval"`
	Agent                AgentConfig `json:"agent"`
}

// WorkerConfig 执行器的完整配置
type WorkerConfig struct {
	SchedulerAddr string          `json:"scheduler_addr"`
	IDPrefix      string          `json:"id_prefix"`
	Heartbeat     HeartbeatConfig `json:"heartbeat"`
	// HealthAddr 就绪探针监听地址，留空则不启动 HTTP 探针端点
	HealthAddr string `json:"health_addr"`
}

// DefaultScheduler 返回内置默认值，使程序在没有配置文件时也能启动
func DefaultScheduler() SchedulerConfig {
	return SchedulerConfig{
		MySQL: MySQLConfig{
			Host: "127.0.0.1", Port: 3306,
			User: "root", Password: "", Database: "distributed_task_scheduler",
		},
		Redis:               RedisConfig{Addr: "127.0.0.1:6379"},
		GRPC:                GRPCConfig{Addr: ":50051"},
		HTTP:                HTTPConfig{Addr: ":8080"},
		Heartbeat:           HeartbeatConfig{Interval: Duration(3 * time.Second), Timeout: Duration(10 * time.Second)},
		TimeoutScanInterval: Duration(2 * time.Second),
		Agent: AgentConfig{
			Provider: "mock", EmbedModel: "bge-m3", Timeout: "60s",
		},
	}
}

// DefaultWorker 返回内置默认值
func DefaultWorker() WorkerConfig {
	return WorkerConfig{
		SchedulerAddr: "127.0.0.1:50051",
		IDPrefix:      "worker",
		Heartbeat:     HeartbeatConfig{Interval: Duration(3 * time.Second), Timeout: Duration(10 * time.Second)},
		HealthAddr:    ":8081",
	}
}

// Load 读取配置文件并覆盖到 out 指向的结构体上。
//
// 文件不存在时静默返回 nil：允许在没有配置文件的环境（如容器内仅靠环境
// 变量注入）直接启动。文件存在但格式错误时返回错误，避免带着错误配置运行。
func Load(path string, out any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("读取配置文件 %s 失败: %w", path, err)
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("解析配置文件 %s 失败: %w", path, err)
	}
	return nil
}

// ApplyEnv 用环境变量覆盖配置，便于容器与 CI 环境注入。
func (c *SchedulerConfig) ApplyEnv() {
	envStr("DTS_MYSQL_HOST", &c.MySQL.Host)
	envInt("DTS_MYSQL_PORT", &c.MySQL.Port)
	envStr("DTS_MYSQL_USER", &c.MySQL.User)
	envStr("DTS_MYSQL_PASSWORD", &c.MySQL.Password)
	envStr("DTS_MYSQL_DATABASE", &c.MySQL.Database)
	envStr("DTS_REDIS_ADDR", &c.Redis.Addr)
	envStr("DTS_REDIS_PASSWORD", &c.Redis.Password)
	envInt("DTS_REDIS_DB", &c.Redis.DB)
	envStr("DTS_GRPC_ADDR", &c.GRPC.Addr)
	envStr("DTS_HTTP_ADDR", &c.HTTP.Addr)
	envDuration("DTS_HEARTBEAT_INTERVAL", &c.Heartbeat.Interval)
	envDuration("DTS_HEARTBEAT_TIMEOUT", &c.Heartbeat.Timeout)
	envDuration("DTS_TIMEOUT_SCAN_INTERVAL", &c.TimeoutScanInterval)
	envStr("DTS_AGENT_PROVIDER", &c.Agent.Provider)
	envStr("DTS_AGENT_BASE_URL", &c.Agent.BaseURL)
	envStr("DTS_AGENT_API_KEY", &c.Agent.APIKey)
	envStr("DTS_AGENT_CHAT_MODEL", &c.Agent.ChatModel)
	envStr("DTS_AGENT_EMBED_MODEL", &c.Agent.EmbedModel)
}

// ApplyEnv 用环境变量覆盖配置
func (c *WorkerConfig) ApplyEnv() {
	envStr("DTS_SCHEDULER_ADDR", &c.SchedulerAddr)
	envStr("DTS_WORKER_ID_PREFIX", &c.IDPrefix)
	envStr("DTS_WORKER_HEALTH_ADDR", &c.HealthAddr)
	envDuration("DTS_HEARTBEAT_INTERVAL", &c.Heartbeat.Interval)
	envDuration("DTS_HEARTBEAT_TIMEOUT", &c.Heartbeat.Timeout)
}

// Validate 校验必填项，尽早失败而不是等到连接时报出难以定位的错误
func (c SchedulerConfig) Validate() error {
	if c.MySQL.Host == "" || c.MySQL.Database == "" {
		return errors.New("mysql.host 与 mysql.database 不能为空")
	}
	if c.Redis.Addr == "" {
		return errors.New("redis.addr 不能为空")
	}
	if c.GRPC.Addr == "" {
		return errors.New("grpc.addr 不能为空")
	}
	if c.HTTP.Addr == "" {
		return errors.New("http.addr 不能为空")
	}
	if c.Heartbeat.Interval <= 0 || c.Heartbeat.Timeout <= 0 {
		return errors.New("heartbeat.interval 与 heartbeat.timeout 必须为正数")
	}
	if c.Heartbeat.Timeout <= c.Heartbeat.Interval {
		return errors.New("heartbeat.timeout 必须大于 heartbeat.interval，否则 Worker 会被反复误判离线")
	}
	if c.TimeoutScanInterval <= 0 {
		return errors.New("timeout_scan_interval 必须为正数")
	}
	return nil
}

func (c WorkerConfig) Validate() error {
	if c.SchedulerAddr == "" {
		return errors.New("scheduler_addr 不能为空")
	}
	if c.Heartbeat.Interval <= 0 {
		return errors.New("heartbeat.interval 必须为正数")
	}
	return nil
}

func envStr(key string, dst *string) {
	if v, ok := os.LookupEnv(key); ok {
		*dst = v
	}
}

func envInt(key string, dst *int) {
	if v, ok := os.LookupEnv(key); ok {
		if n, err := strconv.Atoi(v); err == nil {
			*dst = n
		}
	}
}

func envDuration(key string, dst *Duration) {
	if v, ok := os.LookupEnv(key); ok {
		if d, err := time.ParseDuration(v); err == nil {
			*dst = Duration(d)
		}
	}
}
