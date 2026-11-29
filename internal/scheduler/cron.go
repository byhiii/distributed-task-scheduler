package scheduler

import (
	"context"
	"fmt"
	"sync"
	"time"

	"distributed-task-scheduler/internal/api"
	"distributed-task-scheduler/internal/lock"
	"distributed-task-scheduler/internal/metrics"
	"distributed-task-scheduler/internal/model"
	"distributed-task-scheduler/internal/repository"

	"github.com/google/uuid"
	"github.com/robfig/cron/v3"
	"go.uber.org/zap"
)

// CronParser 仅接受标准 5 段式 cron 表达式（分 时 日 月 周）。
// 使用 parser 显式校验，避免把非法表达式交给 cron 注册表——即使 AddFunc
// 返回错误，该 entry 也已经留在注册表里，会让 cron.Start() 永久报错。
var CronParser = cron.NewParser(
	cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor,
)

const (
	// lockTTL 分布式锁的基础过期时间，由看门狗按 lockRenewInterval 续期。
	// 取一个较短的值：Scheduler 崩溃时锁最多滞留这么久，而不是按任务超时时间滞留。
	lockTTL = 10 * time.Second
	// lockRenewInterval 续期间隔，需明显小于 lockTTL 以容忍抖动
	lockRenewInterval = 3 * time.Second

	// timeoutScanInterval 超时巡检周期（由配置注入，见 JobScheduler 字段）
	// timeoutGrace Worker 端已用 context.WithTimeout 实现进程级超时，
	// Scheduler 侧只是兜底（Worker 假死时收不到失败上报）。加宽限期是为了
	// 让 Worker 的失败上报优先落地，避免同一任务被两侧同时判定。
	timeoutGrace = 8 * time.Second
)

// JobScheduler 管理定时任务的注册与摘除。
//
// 关键设计：cron 回调只捕获 jobID，每次触发时再从数据库读取最新定义。
// 原实现捕获的是 job 值副本，导致通过 API 修改的任务定义不会生效。
type JobScheduler struct {
	cron            *cron.Cron
	jobRepo         *repository.JobRePo
	jobInstanceRepo *repository.JobInstanceRepo
	registry        *Registry
	router          Router

	mu      sync.Mutex
	entries map[uint]cron.EntryID

	// deadlines 记录已下发任务的超时时刻，供超时巡检使用
	deadlines map[string]time.Time

	// instanceLocks 把 job 级分布式锁的释放函数关联到 instance。
	// 锁必须在实例终态落库后释放，而不是在下发后立即释放——否则同一 job
	// 的下一个 cron 周期会在任务仍执行时拿到锁并创建并发实例。
	// 由 finishInstance 统一释放，与三条终态路径（上报/超时/取消）共用。
	instanceLocks map[string]func()

	// heartbeatInterval / timeoutScanInterval 由配置注入
	heartbeatInterval   time.Duration
	timeoutScanInterval time.Duration

	started bool
	ready   chan struct{}
}

func NewJobScheduler(
	jobRepo *repository.JobRePo,
	jobInstanceRepo *repository.JobInstanceRepo,
	registry *Registry,
	router Router,
	heartbeatInterval time.Duration,
	timeoutScanInterval time.Duration,
) *JobScheduler {
	if heartbeatInterval <= 0 {
		heartbeatInterval = 3 * time.Second
	}
	if timeoutScanInterval <= 0 {
		timeoutScanInterval = 2 * time.Second
	}
	return &JobScheduler{
		cron:                cron.New(cron.WithParser(CronParser), cron.WithChain(cron.Recover(cronLogger{}))),
		jobRepo:             jobRepo,
		jobInstanceRepo:     jobInstanceRepo,
		registry:            registry,
		router:              router,
		entries:             make(map[uint]cron.EntryID),
		deadlines:           make(map[string]time.Time),
		instanceLocks:       make(map[string]func()),
		heartbeatInterval:   heartbeatInterval,
		timeoutScanInterval: timeoutScanInterval,
		ready:               make(chan struct{}),
	}
}

// Start 加载数据库中已启用的任务并启动 cron 引擎
func (s *JobScheduler) Start() {
	zap.L().Info("JobScheduler 启动中...")

	jobs, err := s.jobRepo.FindAllEnabledJob()
	if err != nil {
		zap.L().Error("加载任务失败", zap.Error(err))
	} else {
		for _, job := range jobs {
			if err := s.AddJob(job.ID, job.Cron); err != nil {
				zap.L().Error("注册已有任务失败",
					zap.Uint("job_id", job.ID),
					zap.String("job_name", job.Name),
					zap.Error(err))
			}
		}
		zap.L().Info("已加载启用任务", zap.Int("count", len(jobs)))
	}

	s.restoreRunningInstances()

	s.mu.Lock()
	s.cron.Start()
	s.started = true
	close(s.ready)
	s.mu.Unlock()

	go s.startTimeoutMonitor()

	zap.L().Info("JobScheduler 启动成功")
}

// restoreRunningInstances 从数据库恢复超时监控。
// 进程内的 deadlines 表在重启后会全部丢失，若不重建，重启前下发的任务
// 将永远失去超时兜底，卡在 running 状态成为孤儿记录。
//
// 任务定义已被删除的实例单独处理：既无法推算截止时间（缺任务定义），
// 也不可能被重试（重试需要任务命令），因此直接收敛为失败。
// 原实现对这类实例只是 continue 跳过，导致它们永久停留在 running。
func (s *JobScheduler) restoreRunningInstances() {
	if n, err := s.jobInstanceRepo.FailOrphanInstances("任务定义已删除，无法继续监控"); err != nil {
		zap.L().Error("收敛孤儿实例失败", zap.Error(err))
	} else if n > 0 {
		zap.L().Warn("已将任务定义已删除的实例收敛为失败", zap.Int64("count", n))
		metrics.JobTotalFinished.Add(float64(n))
		metrics.JobFailedTotal.Add(float64(n))
	}

	instances, err := s.jobInstanceRepo.FindRunningInstances()
	if err != nil {
		zap.L().Error("恢复在飞任务失败", zap.Error(err))
		return
	}
	if len(instances) == 0 {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for _, ins := range instances {
		job, err := s.jobRepo.FindByID(ins.JobID)
		if err != nil {
			// 已由 FailOrphanInstances 收敛，这里是并发窗口的兜底
			continue
		}
		// 以"创建时间 + 超时"为基准。若已过期，巡检会在下一轮立即处理。
		s.deadlines[ins.ID] = ins.CreatedAt.Add(time.Duration(job.Timeout) * time.Second)
	}
	zap.L().Warn("已从数据库恢复在飞任务的超时监控", zap.Int("count", len(instances)))
}

// Schedule 注册定时任务，供创建任务时调用。
// 若 Start 尚未执行则等待，保证 API 建立的任务不会因为启动竞态而漏注册。
func (s *JobScheduler) Schedule(jobID uint, cronExpr string) error {
	<-s.ready
	return s.AddJob(jobID, cronExpr)
}

// Unschedule 摘除定时任务，供删除或禁用任务时调用
func (s *JobScheduler) Unschedule(jobID uint) {
	<-s.ready

	s.mu.Lock()
	defer s.mu.Unlock()

	if entryID, ok := s.entries[jobID]; ok {
		s.cron.Remove(entryID)
		delete(s.entries, jobID)
	}
}

func (s *JobScheduler) AddJob(jobID uint, cronExpr string) error {
	if _, err := CronParser.Parse(cronExpr); err != nil {
		return fmt.Errorf("非法的 cron 表达式 %q: %w", cronExpr, err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if entryID, ok := s.entries[jobID]; ok {
		s.cron.Remove(entryID)
		delete(s.entries, jobID)
	}

	id := jobID
	entryID, err := s.cron.AddFunc(cronExpr, func() {
		s.executeJob(id)
	})
	if err != nil {
		return err
	}

	s.entries[jobID] = entryID
	zap.L().Info("已注册任务",
		zap.Uint("job_id", jobID),
		zap.String("cron", cronExpr),
		zap.Int("entry_id", int(entryID)))
	return nil
}

func (s *JobScheduler) executeJob(jobID uint) {
	// 每次触发都重新读取定义，保证 API 的修改立即生效
	job, err := s.jobRepo.FindByID(jobID)
	if err != nil {
		zap.L().Error("任务定义不存在，跳过本次调度", zap.Uint("job_id", jobID))
		return
	}
	if job.Status != 1 {
		zap.L().Info("任务已禁用，跳过", zap.Uint("job_id", jobID))
		return
	}

	ctx := context.Background()
	lockKey := lock.GenerateLockKey(job.ID)
	lockValue := uuid.New().String()

	locked, err := lock.TryLock(ctx, lockKey, lockValue, lockTTL)
	if err != nil {
		zap.L().Error("分布式锁获取异常", zap.Uint("job_id", job.ID), zap.Error(err))
		return
	}
	if !locked {
		zap.L().Warn("获取锁失败，其他实例正在执行，跳过", zap.Uint("job_id", job.ID))
		return
	}

	// 持锁覆盖"下发 → 任务终态落库"的完整区间。
	//
	// 关键：不能在 executeJob 返回时 defer 释放——那时任务刚下发、远未执行完。
	// 释放函数按 instanceID 登记，由看门狗自查 + finishInstance 主动释放双保险。
	// 看门狗每轮自查实例状态，即使某条终态路径忘了主动释放也不会泄漏。
	// instanceID 在实例创建后才确定，这里先传空串，看门狗会跳过自查直到赋值。
	var instanceID string
	var idMu sync.RWMutex // 保护 instanceID：看门狗 goroutine 会读，这里写
	releaseLock := s.startLockWatchdog(ctx, lockKey, lockValue, &instanceID, &idMu)
	lockedReleased := false
	defer func() {
		// 兜底：实例还没创建等早退路径，锁未被登记，必须释放避免滞留到 TTL。
		if !lockedReleased {
			releaseLock()
		}
	}()

	metrics.JobTotal.Inc()

	idMu.Lock()
	instanceID = fmt.Sprintf("%d-%d", job.ID, time.Now().UnixNano())
	idMu.Unlock()
	instance := &model.JobInstance{
		ID:        instanceID,
		JobID:     job.ID,
		Status:    "pending",
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}
	if err := s.jobInstanceRepo.CreateJobInstance(instance); err != nil {
		zap.L().Error("创建任务实例失败", zap.Error(err))
		return
	}

	// 实例已创建 → 锁的生命周期交给 finishInstance。
	// defer 里的 lockedReleased 置 true，早退兜底不再重复释放。
	s.mu.Lock()
	s.instanceLocks[instanceID] = releaseLock
	s.mu.Unlock()
	lockedReleased = true

	workerConns := s.registry.GetAll()
	workerConn := s.router.Route(workerConns)
	if workerConn == nil {
		zap.L().Error("没有可用的 Worker", zap.String("job_name", job.Name))
		// 该实例从未下发成功，不经过 finishInstance，需显式补记终态指标，
		// 否则 success+failed+canceled == finished_total 不变式被破坏。
		// 与 server.go 重试路径的无 Worker 分支保持一致。
		s.jobInstanceRepo.UpdateJobInstance(instanceID, "failed", "", "no available worker")
		metrics.JobTotalFinished.Inc()
		metrics.JobFailedTotal.Inc()
		return
	}

	taskMsg := &api.SchedulerMessage{
		Type: &api.SchedulerMessage_Task{
			Task: &api.Task{
				InstanceId: instanceID,
				Command:    job.Command,
				Timeout:    int64(job.Timeout),
			},
		},
	}

	// 状态流转必须在下发之前完成。
	//
	// Worker 可能在收到任务后几毫秒内就回报结果（例如 echo 这类瞬时命令），
	// 若先下发再置 running，结果上报会与状态更新竞争：上报侧的状态校验
	// 看到实例仍是 pending 而丢弃结果，实例将永久卡在 running。
	// 置为 running 之后再下发，Worker 在收到消息前不可能产生上报，时序安全。
	if err := s.jobInstanceRepo.UpdateWorkerID(instanceID, workerConn.WorkerID); err != nil {
		zap.L().Error("写入 Worker ID 失败", zap.String("instance_id", instanceID), zap.Error(err))
	}
	s.jobInstanceRepo.UpdateJobInstance(instanceID, "running", "", "")
	s.trackDeadline(instanceID, time.Duration(job.Timeout)*time.Second)

	select {
	case workerConn.SendCh <- taskMsg:
		zap.L().Info("任务已下发",
			zap.String("worker_id", workerConn.WorkerID),
			zap.String("instance_id", instanceID))
	default:
		zap.L().Error("Worker 通道已满，任务丢弃", zap.String("worker_id", workerConn.WorkerID))
		if _, err := s.finishInstance(instanceID, "failed", "worker channel full"); err != nil {
			zap.L().Error("更新任务终态失败", zap.String("instance_id", instanceID), zap.Error(err))
		}
	}
}

// startLockWatchdog 启动续期协程，返回一个幂等的释放函数。
//
// 关键设计：看门狗每轮续期前**自查实例状态**，发现实例已终结就自我释放。
// 这是防止锁泄漏的最后防线——终态写入有多条路径（结果上报、超时、取消、
// Worker 掉线批量清理、孤儿收敛、重试失败），要求每条路径都记得调用释放
// 太脆弱（实际就漏过）。把释放责任收敛到看门狗自己，新增终态路径也不会漏。
//
// 查询出错时保守继续续期：宁可多锁一会儿（最坏等 TTL 过期），
// 也不能误释放导致同一任务并发执行。
func (s *JobScheduler) startLockWatchdog(ctx context.Context, key, value string, instanceID *string, idMu *sync.RWMutex) func() {
	stop := make(chan struct{})
	done := make(chan struct{})
	var once sync.Once

	// releaseOnce 只做「停看门狗 + 删 Redis 锁」，**绝不等 done**。
	// 这样看门狗在自己的 goroutine 里调用它也不会自锁。
	releaseOnce := func() {
		once.Do(func() {
			close(stop)
			if _, err := lock.UnLock(ctx, key, value); err != nil {
				zap.L().Error("释放分布式锁失败", zap.String("key", key), zap.Error(err))
			}
		})
	}

	go func() {
		defer close(done)
		ticker := time.NewTicker(lockRenewInterval)
		defer ticker.Stop()

		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				// 自查：实例已终结 → 自我释放（覆盖所有绕过 finishInstance 的路径）
				idMu.RLock()
				id := *instanceID
				idMu.RUnlock()
				if id != "" {
					inst, err := s.jobInstanceRepo.FindInstanceByInstanceID(id)
					if err == nil && inst != nil && isTerminal(inst.Status) {
						zap.L().Info("看门狗发现实例已终结，自我释放锁",
							zap.String("instance_id", id), zap.String("status", inst.Status))
						s.forgetInstanceLock(id)
						releaseOnce() // 不等 done，避免自锁
						return
					}
					if err != nil {
						zap.L().Warn("看门狗查询实例状态失败，继续续期",
							zap.String("instance_id", id), zap.Error(err))
					}
				}
				// id 为空（实例还没创建）时仍要续期，否则 CreateJobInstance
				// 若耗时超过 lockTTL，锁会被别人抢走。

				ok, err := lock.Renew(ctx, key, value, lockTTL)
				if err != nil {
					zap.L().Error("分布式锁续期异常", zap.String("key", key), zap.Error(err))
					continue
				}
				if !ok {
					// 锁已不属于自己：本进程曾被长时间挂起且 TTL 已过，
					// 可能已有其他实例在跑同一任务，必须显式告警而不是静默继续。
					zap.L().Error("分布式锁已丢失，互斥保护失效", zap.String("key", key))
					idMu.RLock()
					lostID := *instanceID
					idMu.RUnlock()
					if lostID != "" {
						s.forgetInstanceLock(lostID)
					}
					return
				}
			}
		}
	}()

	// 外部调用：释放锁后等看门狗 goroutine 真正退出。
	// 不能在 once.Do 里等 done——看门狗自查路径也进 once.Do，会自锁。
	return func() {
		releaseOnce()
		<-done
	}
}

// forgetInstanceLock 从注册表移除实例的释放函数，避免表项随任务数线性增长。
func (s *JobScheduler) forgetInstanceLock(instanceID string) {
	s.mu.Lock()
	delete(s.instanceLocks, instanceID)
	s.mu.Unlock()
}

// isTerminal 判断实例状态是否为终态。
func isTerminal(status string) bool {
	switch status {
	case "success", "failed", "canceled", "timeout":
		return true
	default:
		return false
	}
}

func (s *JobScheduler) trackDeadline(instanceID string, timeout time.Duration) {
	s.mu.Lock()
	s.deadlines[instanceID] = time.Now().Add(timeout)
	s.mu.Unlock()
}

func (s *JobScheduler) clearDeadline(instanceID string) {
	s.mu.Lock()
	delete(s.deadlines, instanceID)
	s.mu.Unlock()
}

// finishInstance 是主终态流转入口。
//
// 用 CAS（仅当仍为 running 时方可写入终态）保证并发路径互斥：结果上报、
// 超时巡检、用户取消可能同时到达，只有第一个能成功，从而避免"已完成的任务
// 被超时巡检改写成失败"以及指标重复计数。
// Worker 掉线批量清理等路径绕过此函数，需显式补记指标并依赖看门狗自查释放锁。
//
// 指标口径统一在这里结算，保证 success + failed + canceled 恰好等于
// finished_total，且 finished_total 不会超过 job_total。
// 原实现把 JobTotal 记在下发时、success/failed 记在结果上报时，两条路径
// 不对称：下发了却没有任何终态的实例（Worker 通道满、超时巡检判定）会让
// 指标长期对不上账。
func (s *JobScheduler) finishInstance(instanceID, status, errMsg string) (bool, error) {
	updated, err := s.jobInstanceRepo.FinishJobInstance(instanceID, status, errMsg)
	if err != nil || !updated {
		return false, err
	}

	// 终态已落库，此时才释放该实例持有的 job 级分布式锁。
	// 释放函数幂等（先停看门狗再删锁），可由任意一条终态路径调用。
	s.mu.Lock()
	release, ok := s.instanceLocks[instanceID]
	if ok {
		delete(s.instanceLocks, instanceID)
	}
	s.mu.Unlock()
	if ok {
		release()
		zap.L().Debug("实例终态落库后释放分布式锁", zap.String("instance_id", instanceID))
	}

	s.clearDeadline(instanceID)
	metrics.JobTotalFinished.Inc()

	switch status {
	case "success":
		metrics.JobSuccessTotal.Inc()
	case "failed":
		metrics.JobFailedTotal.Inc()
	case "canceled":
		metrics.JobCanceledTotal.Inc()
	case "timeout":
		// 超时判定统一以 failed 落库，此处仅防御未来扩展
		metrics.JobFailedTotal.Inc()
	}
	return true, nil
}

func (s *JobScheduler) startTimeoutMonitor() {
	ticker := time.NewTicker(s.timeoutScanInterval)
	defer ticker.Stop()
	zap.L().Info("超时监控器已启动", zap.Duration("interval", s.timeoutScanInterval))

	for range ticker.C {
		s.checkTimeouts()
	}
}

// checkTimeouts 兜底处理 Worker 假死：Worker 端虽已用 context.WithTimeout
// 实现进程级超时，但若 Worker 进程本身卡死就永远不会有结果上报。
// 这里除标记失败外，还必须向 Worker 下发取消指令——原实现只改数据库，
// 导致被判定超时的任务在 Worker 上继续跑到结束，既占用资源又可能产生
// 副作用，并与失败重试产生重复执行。
func (s *JobScheduler) checkTimeouts() {
	now := time.Now()

	s.mu.Lock()
	var expired []string
	for instanceID, deadline := range s.deadlines {
		if now.After(deadline.Add(timeoutGrace)) {
			expired = append(expired, instanceID)
		}
	}
	for _, id := range expired {
		delete(s.deadlines, id)
	}
	s.mu.Unlock()

	for _, instanceID := range expired {
		instance, err := s.jobInstanceRepo.FindInstanceByInstanceID(instanceID)
		if err != nil || instance.Status != "running" {
			continue
		}

		// CAS：只有仍处于 running 才能改成 failed。
		// 否则会与"结果上报恰好此刻到达"竞争，把已成功完成的任务改写成失败。
		finished, err := s.finishInstance(instanceID, "failed", "scheduler timeout: no result received")
		if err != nil {
			zap.L().Error("超时任务状态更新失败", zap.String("instance_id", instanceID), zap.Error(err))
			continue
		}
		if !finished {
			continue
		}

		zap.L().Warn("任务实例超时，已标记失败并下发取消",
			zap.String("instance_id", instanceID),
			zap.String("worker_id", instance.WorkerID))

		s.cancelOnWorker(instance.WorkerID, instanceID)
	}
}

func (s *JobScheduler) cancelOnWorker(workerID, instanceID string) {
	conn := s.registry.Get(workerID)
	if conn == nil {
		zap.L().Warn("Worker 已离线，无法下发取消指令",
			zap.String("worker_id", workerID),
			zap.String("instance_id", instanceID))
		return
	}

	msg := &api.SchedulerMessage{
		Type: &api.SchedulerMessage_TaskCancel{
			TaskCancel: &api.TaskCancel{InstanceId: instanceID},
		},
	}
	select {
	case conn.SendCh <- msg:
		zap.L().Info("超时取消指令已下发",
			zap.String("worker_id", workerID),
			zap.String("instance_id", instanceID))
	default:
		zap.L().Warn("Worker 通道已满，取消指令下发失败",
			zap.String("worker_id", workerID),
			zap.String("instance_id", instanceID))
	}
}

// cronLogger 把 cron 内部日志（含任务 panic 的堆栈）接入 zap
type cronLogger struct{}

func (cronLogger) Info(msg string, keysAndValues ...interface{}) {
	zap.L().Info("cron: "+msg, toZapFields(keysAndValues)...)
}

func (cronLogger) Error(err error, msg string, keysAndValues ...interface{}) {
	zap.L().Error("cron: "+msg, append(toZapFields(keysAndValues), zap.Error(err))...)
}

func toZapFields(kv []interface{}) []zap.Field {
	fields := make([]zap.Field, 0, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		key, ok := kv[i].(string)
		if !ok {
			continue
		}
		fields = append(fields, zap.Any(key, kv[i+1]))
	}
	return fields
}
