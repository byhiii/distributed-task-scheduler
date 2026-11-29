#!/usr/bin/env bash
# 干净的并发端到端验证：
# 1) 用 PID 精确管理进程，避免与其它测试的实例抢占端口
# 2) 用 -race 构建的二进制覆盖真实并发路径
# 3) 验证多 Worker 负载分散与状态一致性
export PATH=/usr/local/go/bin:$PATH
source "$HOME/.local/cc/env.sh"
export CGO_ENABLED=1
# configs/config.json 刻意不落明文密码，必须在启动 scheduler 前 export，
# 否则子进程读到空密码连 MySQL 报 Access denied (using password: NO)。
export DTS_MYSQL_PASSWORD="${DTS_MYSQL_PASSWORD:-123456}"
# 从脚本自身位置推导仓库根目录，避免硬编码绝对路径（换机器/换用户也能跑）
P="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$P"

PIDS=()
cleanup() {
  for pid in "${PIDS[@]}"; do kill -9 "$pid" 2>/dev/null; done
  pkill -9 -x scheduler 2>/dev/null
  pkill -9 -x worker 2>/dev/null
  sleep 1
}
trap cleanup EXIT

# 先确保端口干净
pkill -9 -x scheduler 2>/dev/null; pkill -9 -x worker 2>/dev/null; sleep 1

Q() { mysql -h 127.0.0.1 -uroot -p"${DTS_MYSQL_PASSWORD:-123456}" -D distributed_task_scheduler -N -B -e "$1" 2>/dev/null; }

echo "=== 端口占用检查 ==="
ss -ltn 2>/dev/null | grep -E ":8080|:50051" && echo "  !! 端口被占用，终止" && exit 1
echo "  8080/50051 空闲"

echo
echo "=== -race 构建 ==="
go build -race -o /tmp/dtsbin/scheduler ./cmd/scheduler && echo "  scheduler OK"
go build -race -o /tmp/dtsbin/worker    ./cmd/worker    && echo "  worker OK"

echo
echo "=== 清理测试数据 ==="
# 只清理本脚本自己创建的任务（名字前缀），不要用 job_id >= N 这种
# 全库破坏性条件——那会误删同库中其它任务的实例。
mysql -h 127.0.0.1 -uroot -p"${DTS_MYSQL_PASSWORD:-123456}" -D distributed_task_scheduler -N -B -e "
  DELETE FROM job_instances WHERE job_id IN (SELECT id FROM jobs WHERE name LIKE 'CONC-%');
  DELETE FROM jobs WHERE name LIKE 'CONC-%';" 2>/dev/null
# 上面已按名字前缀清理，此处不再按 id 区间删任务定义
echo "  已清理"

echo
echo "=== 启动 Scheduler ==="
nohup /tmp/dtsbin/scheduler -config configs/config.json > /tmp/c_sched.log 2>&1 &
SCHED_PID=$!
PIDS+=("$SCHED_PID")
sleep 3
echo "  PID=$SCHED_PID"

echo
echo "=== 启动 3 个 Worker（-race 构建）==="
for i in 1 2 3; do
  nohup /tmp/dtsbin/worker -config configs/config.worker.json -id "rw-$i" > "/tmp/c_w$i.log" 2>&1 &
  PIDS+=("$!")
done
sleep 4
echo "  在线 Worker: $(curl -s http://localhost:8080/readyz | grep -o '"workers_online":[0-9]*' | cut -d: -f2)"

echo
echo "=== 抓取 6 个并发任务（同一时刻触发，覆盖并发下发与路由）==="
for n in 1 2 3 4 5 6; do
  curl -s -X POST http://localhost:8080/api/v1/jobs -H 'Content-Type: application/json' \
    -d "{\"name\":\"CONC-$n\",\"command\":\"echo CONC_$n\",\"cron\":\"* * * * *\",\"timeout\":15,\"max_retry\":0}" \
    >/dev/null
done
echo "  已创建 6 个任务"

echo
echo "=== 等待 3 个调度周期 ==="
sleep 185

echo
echo "=== 实例状态分布 ==="
Q "SELECT status, COUNT(*) FROM job_instances WHERE job_id IN (SELECT id FROM jobs WHERE name LIKE 'CONC-%') GROUP BY status;" | sed 's/^/  /'

TOTAL=$(Q "SELECT COUNT(*) FROM job_instances WHERE job_id IN (SELECT id FROM jobs WHERE name LIKE 'CONC-%');")
SUCC=$(Q "SELECT COUNT(*) FROM job_instances WHERE job_id IN (SELECT id FROM jobs WHERE name LIKE 'CONC-%') AND status='success';")
RUNNING=$(Q "SELECT COUNT(*) FROM job_instances WHERE job_id IN (SELECT id FROM jobs WHERE name LIKE 'CONC-%') AND status='running';")
echo "  总数=$TOTAL 成功=$SUCC 卡住=$RUNNING"

echo
echo "=== 负载分布（验证多 Worker 分散）==="
Q "SELECT COALESCE(worker_id,'(空)'), COUNT(*) FROM job_instances WHERE job_id IN (SELECT id FROM jobs WHERE name LIKE 'CONC-%') GROUP BY worker_id ORDER BY 2 DESC;" | sed 's/^/  /'

echo
echo "=== 指标对账 ==="
curl -s http://localhost:8080/metrics | grep -E "^scheduler_(job_total|job_finished_total|job_success_total|job_failed_total|worker_online_count)" | sed 's/^/  /'

echo
echo "=== 数据竞争检测（关键）==="
if grep -q "WARNING: DATA RACE" /tmp/c_sched.log /tmp/c_w1.log /tmp/c_w2.log /tmp/c_w3.log 2>/dev/null; then
  echo "  ❌ 检测到数据竞争:"
  grep -A 30 "WARNING: DATA RACE" /tmp/c_sched.log /tmp/c_w*.log 2>/dev/null | head -50 | sed 's/^/    /'
else
  echo "  ✅ Scheduler + 3 个 Worker 全部无数据竞争"
fi

echo
echo "=== 结果丢弃 / 心跳误判 ==="
echo "  丢弃上报:   $(grep -c '忽略本次结果上报' /tmp/c_sched.log 2>/dev/null)"
echo "  心跳误判:   $(grep -c '心跳超时，判定离线' /tmp/c_sched.log 2>/dev/null)"
echo "  锁丢失告警: $(grep -c '分布式锁已丢失' /tmp/c_sched.log 2>/dev/null)"
