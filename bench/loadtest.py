#!/usr/bin/env python3
"""
压测执行器：创建任务、采集调度延迟、输出统计。

为什么用 Python 而不是 bash 拼 JSON：
任务命令里含 $ 与引号，bash 的 \" 转义会生成非法 JSON（实测被服务端以
400 拒绝）。用 json.dumps 生成请求体可以彻底避免转义问题。

测量口径：
- 任务命令的第一步是 `date +%s%N`，即"Worker 真正开始执行"的时刻。
- 与服务端 job_instances.created_at（调度中心建立实例的时刻）相减，
  得到"调度延迟" = 建实例 → 路由 → gRPC 下发 → Worker 开始执行。
- 命令本身只做极轻量的写入，因此该延迟基本等于调度链路开销，
  与任务业务耗时解耦。
"""
import json
import os
import subprocess
import sys
import time
import urllib.request
from datetime import datetime

# 强制无缓冲：本脚本由 shell 以管道方式启动，Python 默认块缓冲会导致
# 长时间看不到任何输出，难以判断进度。
try:
    sys.stdout.reconfigure(line_buffering=True)
except AttributeError:
    pass

API = "http://localhost:8080/api/v1/jobs"
READY = "http://localhost:8080/readyz"
METRICS = "http://localhost:8080/metrics"

MYSQL_PASSWORD = os.environ.get("DTS_MYSQL_PASSWORD", "123456")
MYSQL = ["mysql", "-h", "127.0.0.1", "-P", "3306", "-uroot", f"-p{MYSQL_PASSWORD}",
         "-D", "distributed_task_scheduler", "-N", "-B", "-e"]
# 注意：redis-cli 没有 -q 选项（实测报 Unrecognized option），
# 直接使用默认输出即可，多余空白在解析时 strip。
REDIS = ["redis-cli"]


def _run(cmd, timeout=30):
    """执行子进程并带超时。

    必须显式设超时并关闭 stdin：这些 CLI 从 Python 派生时没有终端，
    缺少超时会导致调用挂死而无任何输出（实测踩过）。
    """
    try:
        out = subprocess.run(cmd, capture_output=True, text=True,
                             timeout=timeout, stdin=subprocess.DEVNULL)
        return out.stdout
    except subprocess.TimeoutExpired:
        print(f"    !! 命令超时({timeout}s): {cmd[0]}")
        return ""
    except FileNotFoundError:
        print(f"    !! 命令不存在: {cmd[0]}")
        return ""


def http_get(url, timeout=5):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return r.status, r.read().decode()


def http_post(url, body: dict, timeout=10):
    data = json.dumps(body).encode()
    req = urllib.request.Request(url, data=data,
                                headers={"Content-Type": "application/json"},
                                method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def sql(q):
    return _run(MYSQL + [q]).strip()


def redis_cmd(*args):
    return _run(REDIS + list(args)).strip()


def create_job(idx, cmd):
    body = {
        "name": f"LOAD-{idx}",
        "command": cmd,
        "cron": "* * * * *",
        "timeout": 20,
        "max_retry": 0,
    }
    status, resp = http_post(API, body)
    if status != 200:
        print(f"    创建失败 HTTP {status}: {resp[:200]}")
        return None
    try:
        return json.loads(resp)["data"]["id"]
    except (KeyError, ValueError) as e:
        print(f"    解析响应失败: {e} -> {resp[:200]}")
        return None


def main():
    n_jobs = int(sys.argv[1]) if len(sys.argv) > 1 else 40
    duration = int(sys.argv[2]) if len(sys.argv) > 2 else 300

    print("=" * 74)
    print(f" 压测: 任务数={n_jobs}  采集时长={duration}s")
    print("=" * 74)

    # 就绪检查
    try:
        status, body = http_get(READY)
        ready = json.loads(body)
        print(f"\n就绪状态: {ready['status']}  在线 Worker: {ready.get('workers_online')}")
        if ready.get("workers_online", 0) == 0:
            print("!! 没有在线 Worker，压测无意义，终止")
            return 1
    except Exception as e:
        print(f"!! 无法访问 {READY}: {e}")
        return 1

    # 清空上一轮：必须按"名字前缀"删除而不是按 id 区间 ——
    # 自增 id 从历史最大值继续，无法假定新任务的 id 落在某个区间内
    # （实测把 id>=100 当作过滤条件时一条都没匹配上，旧任务仍在触发并污染结果）。
    print("\n清理历史压测数据...")
    old = sql("SELECT id FROM jobs WHERE name LIKE 'LOAD-%';")
    old_ids = [x for x in old.split("\n") if x.strip().isdigit()]
    if old_ids:
        idlist = ",".join(old_ids)
        sql(f"DELETE FROM job_instances WHERE job_id IN ({idlist});")
        sql(f"DELETE FROM jobs WHERE id IN ({idlist});")
        print(f"  已清理 {len(old_ids)} 个历史压测任务")
    else:
        print("  无历史压测任务")
    # 顺带清掉早期调试遗留的固定命名任务，避免它们每分钟干扰
    for prefix in ("CONC-", "RACE-", "E2E-", "DBG-", "DIAG", "竞态修复验证"):
        rows = sql(f"SELECT id FROM jobs WHERE name LIKE '{prefix}%';")
        ids = [x for x in rows.split("\n") if x.strip().isdigit()]
        if ids:
            idlist = ",".join(ids)
            sql(f"DELETE FROM job_instances WHERE job_id IN ({idlist});")
            sql(f"DELETE FROM jobs WHERE id IN ({idlist});")
            print(f"  已清理遗留任务 {prefix}* ({len(ids)} 个)")
    redis_cmd("DEL", "loadtest:starts", "loadtest:ends")

    # 每个任务记录开始/结束时刻。用 redis-cli 默认输出到文件，
    # 避免命令自身的输出混入任务结果。
    cmd = ('s=$(date +%s%N); redis-cli RPUSH loadtest:starts "$s" > /dev/null 2>&1; '
           'e=$(date +%s%N); redis-cli RPUSH loadtest:ends "$e" > /dev/null 2>&1; '
           'echo done')

    print(f"\n创建 {n_jobs} 个任务（均为每分钟触发）...")
    job_ids = []
    t_create_start = time.time()
    for i in range(1, n_jobs + 1):
        jid = create_job(i, cmd)
        if jid:
            job_ids.append(jid)
    print(f"  创建成功 {len(job_ids)}/{n_jobs}，耗时 {time.time()-t_create_start:.2f}s")
    if not job_ids:
        print("!! 没有任何任务创建成功，终止")
        return 1

    # 用实际返回的 job id 构造过滤条件（不能假定 id 区间）
    id_filter = f"job_id IN ({','.join(str(i) for i in job_ids)})"

    # 采集
    print(f"\n采集 {duration}s ...")
    t0 = time.time()
    last_exec = 0
    while time.time() - t0 < duration:
        time.sleep(20)
        executed = int(redis_cmd("LLEN", "loadtest:ends") or 0)
        elapsed = int(time.time() - t0)
        print(f"  +{elapsed:>4}s  已执行={executed:<6} 新增={executed-last_exec}")
        last_exec = executed

    # 取数：实例创建时刻（纳秒）
    created = sql(
        f"SELECT UNIX_TIMESTAMP(created_at)*1000000000 FROM job_instances "
        f"WHERE {id_filter} ORDER BY created_at;"
    )
    created_ns = sorted(int(float(x)) for x in created.split("\n") if x.strip())

    # 取数：任务开始执行时刻（纳秒）
    starts_raw = redis_cmd("LRANGE", "loadtest:starts", "0", "-1")
    starts_ns = sorted(int(x) for x in starts_raw.split("\n") if x.strip().isdigit())

    # 取调度窗口起点：用作"未执行任务"的观测下界
    if created_ns:
        window_start_ns = created_ns[0]
    else:
        window_start_ns = int(time.time() * 1e9)

    print("\n" + "=" * 74)
    print(" 结果")
    print("=" * 74)
    print(f"  实例创建数 (DB):      {len(created_ns)}")
    print(f"  任务开始执行数 (Redis): {len(starts_ns)}")

    matched = min(len(created_ns), len(starts_ns))
    if matched:
        # 配对算法：按时间顺序贪心匹配。
        #
        # 不能简单地按下标配对：实例创建时刻与任务开始时刻都按时间排序后，
        # 下标 i 未必对应同一个实例（某一时刻若有任务被跳过或延迟上报就会错位，
        # 错位后测到的是批内偏移而非真实延迟）。
        # 这里改用"对每个实例，取不早于其创建时刻的最早未占用开始时刻"，
        # 由于下发先于执行且顺序一致，该贪心策略是精确的。
        used = [False] * len(starts_ns)
        lat_ms = []
        j = 0
        for c in created_ns:
            # 跳过早于该实例创建时刻的开始记录
            while j < len(starts_ns) and (used[j] or starts_ns[j] < c):
                j += 1
            if j >= len(starts_ns):
                break
            used[j] = True
            lat_ms.append((starts_ns[j] - c) / 1e6)
            j += 1

        valid = sorted(x for x in lat_ms if x >= 0)
        dropped = len(lat_ms) - len(valid)
        unmatched = len(created_ns) - len(lat_ms)

        def pct(p):
            if not valid:
                return float("nan")
            return valid[min(int(len(valid) * p), len(valid) - 1)]

        print(f"\n  按序配对样本数: {len(lat_ms)}  (剔除负值 {dropped}, 未配对实例 {unmatched})")
        print("\n  调度延迟（实例创建 → 任务开始执行），单位毫秒:")
        print(f"    p50  = {pct(0.50):8.2f}")
        print(f"    p90  = {pct(0.90):8.2f}")
        print(f"    p99  = {pct(0.99):8.2f}")
        print(f"    min  = {valid[0]:8.2f}")
        print(f"    max  = {valid[-1]:8.2f}")
        print(f"    mean = {sum(valid)/len(valid):8.2f}")

        result = {
            "instances_created": len(created_ns),
            "tasks_executed": len(starts_ns),
            "matched": matched,
            "scheduling_latency_ms": {
                "p50": round(pct(0.50), 2),
                "p90": round(pct(0.90), 2),
                "p99": round(pct(0.99), 2),
                "min": round(valid[0], 2),
                "max": round(valid[-1], 2),
                "mean": round(sum(valid) / len(valid), 2),
            },
        }
    else:
        result = {"instances_created": len(created_ns), "tasks_executed": len(starts_ns), "matched": 0}
        print("\n  !! 无可配对样本")

    # 终态分布
    print("\n  实例终态分布:")
    for line in sql(f"SELECT status, COUNT(*) FROM job_instances WHERE {id_filter} "
                    f"GROUP BY status ORDER BY 2 DESC;").split("\n"):
        if line.strip():
            print(f"    {line}")

    # 指标
    print("\n  指标:")
    try:
        _, m = http_get(METRICS)
        for ln in m.split("\n"):
            if ln.startswith("scheduler_") and "bucket" not in ln and "_sum" not in ln and "_count" not in ln:
                print(f"    {ln}")
    except Exception as e:
        print(f"    读取指标失败: {e}")

    # 负载分布
    print("\n  负载分布:")
    for line in sql(f"SELECT COALESCE(worker_id,'(空)'), COUNT(*) FROM job_instances "
                    f"WHERE {id_filter} GROUP BY worker_id ORDER BY 2 DESC;").split("\n"):
        if line.strip():
            print(f"    {line}")

    with open("/tmp/loadtest_result.json", "w") as f:
        json.dump(result, f, indent=2, ensure_ascii=False)
    print("\n  结果已写入 /tmp/loadtest_result.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
