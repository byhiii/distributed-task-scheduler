#!/usr/bin/env bash
# 压测编排：启动集群 → 调用 Python 采集脚本 → 汇总 → 清理
export PATH=/usr/local/go/bin:$PATH
# 从脚本自身位置推导仓库根目录，避免硬编码绝对路径（换机器/换用户也能跑）
P="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$P"

N_JOBS="${N_JOBS:-40}"
DURATION="${DURATION:-300}"
WORKERS="${WORKERS:-3}"

# configs/config.json 刻意不落明文密码，进程只能靠环境变量拿到密码。
# 必须在启动 scheduler 前 export，否则子进程继承不到，会用空密码连 MySQL
# 报 Access denied (using password: NO)。默认值仅用于本地压测，可用
# DTS_MYSQL_PASSWORD=xxx ./bench/run_loadtest.sh 覆盖。
export DTS_MYSQL_PASSWORD="${DTS_MYSQL_PASSWORD:-123456}"

PIDS=()
cleanup() {
  for pid in "${PIDS[@]}"; do kill -9 "$pid" 2>/dev/null; done
  sleep 1
}
trap cleanup EXIT

# 用精确名称清理，避免误杀
pkill -9 -x scheduler 2>/dev/null
pkill -9 -x worker 2>/dev/null
sleep 1

echo "=== 端口检查 ==="
if ss -ltn 2>/dev/null | grep -qE ":8080|:50051"; then
  echo "  !! 端口被占用"; exit 1
fi
echo "  8080/50051 空闲"

echo
echo "=== 构建 ==="
mkdir -p /tmp/dtsbin
go build -o /tmp/dtsbin/scheduler ./cmd/scheduler && echo "  scheduler OK"
go build -o /tmp/dtsbin/worker    ./cmd/worker    && echo "  worker OK"

echo
echo "=== 启动 Scheduler ==="
nohup /tmp/dtsbin/scheduler -config configs/config.json > /tmp/lt_sched.log 2>&1 &
PIDS+=("$!")
sleep 3

echo "=== 启动 $WORKERS 个 Worker ==="
for i in $(seq 1 "$WORKERS"); do
  nohup /tmp/dtsbin/worker -config configs/config.worker.json -id "lt-$i" > "/tmp/lt_w$i.log" 2>&1 &
  PIDS+=("$!")
done
sleep 4

echo
# 把采集脚本放到 /tmp：原脚本直接调用 /tmp/loadtest.py 却没有拷贝步骤，
# 干净环境下必然报「文件不存在」。
cp bench/loadtest.py /tmp/loadtest.py
python3 -u /tmp/loadtest.py "$N_JOBS" "$DURATION"
RC=$?

echo
echo "=== 一致性检查 ==="
Q() { mysql -h 127.0.0.1 -uroot -p"${DTS_MYSQL_PASSWORD:-123456}" -D distributed_task_scheduler -N -B -e "$1" 2>/dev/null; }
echo "  结果上报被丢弃: $(grep -c '忽略本次结果上报' /tmp/lt_sched.log 2>/dev/null)"
echo "  心跳误判离线:   $(grep -c '心跳超时，判定离线' /tmp/lt_sched.log 2>/dev/null)"
echo "  锁丢失告警:     $(grep -c '分布式锁已丢失' /tmp/lt_sched.log 2>/dev/null)"
echo "  卡在 running:   $(Q "SELECT COUNT(*) FROM job_instances WHERE status='running';")"
echo "  400 响应数:     $(grep -c '| 400 |' /tmp/lt_sched.log 2>/dev/null)"

OUT="$HOME/code/go/project/_baseline_evidence/loadtest_$(date +%Y%m%d_%H%M%S)"
mkdir -p "$OUT"
cp /tmp/loadtest_result.json "$OUT/" 2>/dev/null
cp /tmp/lt_sched.log "$OUT/scheduler.log" 2>/dev/null
for i in $(seq 1 "$WORKERS"); do cp "/tmp/lt_w$i.log" "$OUT/worker-$i.log" 2>/dev/null; done
echo
echo "原始数据已保存: $OUT"

exit $RC
