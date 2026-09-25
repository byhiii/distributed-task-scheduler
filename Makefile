SHELL := /bin/bash

# 产物输出目录
BIN_DIR := bin
SCHEDULER_BIN := $(BIN_DIR)/scheduler
WORKER_BIN := $(BIN_DIR)/worker

# 竞态检测需要 CGO 与 C 编译器。若系统未装 gcc，可先指向任意可用的本地工具链：
#   source ~/.local/cc/env.sh
export CGO_ENABLED ?= 1

.PHONY: help build build-race build-windows run-scheduler run-worker test test-race vet fmt fmt-check check docker-up docker-down proto clean

help: ## 显示可用目标
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) \
		| awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

build: ## 编译调度中心与执行器到 bin/
	@mkdir -p $(BIN_DIR)
	go build -trimpath -o $(SCHEDULER_BIN) ./cmd/scheduler
	go build -trimpath -o $(WORKER_BIN) ./cmd/worker
	@echo "构建完成: $(SCHEDULER_BIN) $(WORKER_BIN)"

build-race: ## 用竞态检测编译（用于端到端并发验证）
	@mkdir -p $(BIN_DIR)
	go build -race -o $(SCHEDULER_BIN) ./cmd/scheduler
	go build -race -o $(WORKER_BIN) ./cmd/worker
	@echo "已用 -race 构建"

build-windows: ## 交叉编译 Windows 产物
	@mkdir -p $(BIN_DIR)
	GOOS=windows GOARCH=amd64 go build -trimpath -o $(BIN_DIR)/scheduler.exe ./cmd/scheduler
	GOOS=windows GOARCH=amd64 go build -trimpath -o $(BIN_DIR)/worker.exe ./cmd/worker
	@echo "交叉编译完成"

run-scheduler: ## 本地启动调度中心
	go run ./cmd/scheduler -config configs/config.json

run-worker: ## 本地启动执行器（ID 可覆盖: make run-worker ID=worker-2）
	go run ./cmd/worker -config configs/config.worker.json -id $(or $(ID),worker-1)

test: ## 运行全部单元测试
	go test -count=1 ./...

test-race: ## 运行单元测试并开启竞态检测
	go test -race -count=1 ./...

vet: ## 静态检查
	go vet ./...

fmt: ## 格式化代码
	gofmt -w internal/ cmd/

fmt-check: ## 检查格式（有差异则失败）
	@out=$$(gofmt -l internal/ cmd/); \
	if [ -n "$$out" ]; then echo "以下文件需要格式化:"; echo "$$out"; exit 1; fi; \
	echo "格式检查通过"

check: fmt-check vet test-race ## 提交前完整检查
	@echo "全部检查通过"

docker-up: ## 一键启动完整环境
	docker compose up -d --build
	@echo "等待就绪..."
	@until curl -fsS http://localhost:8080/readyz >/dev/null 2>&1; do sleep 2; done
	@curl -s http://localhost:8080/readyz; echo

docker-down: ## 停止并移除容器
	docker compose down

proto: ## 重新生成 protobuf 代码
	protoc --go_out=. --go-grpc_out=. proto/schedule.proto

clean: ## 清理构建产物
	rm -rf $(BIN_DIR)
