#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Sesame-AG 调度层僵尸任务修复补丁（A 方案）

根因：
  TaskRunner.executeSingleTask 在任务取消后等待 5s，若任务仍未退出，
  用 check(...) 抛 IllegalStateException。该异常在 coroutineScope 内传播，
  直接取消整轮调度，同时并发许可不释放 —— 表现为
  "任务取消后 5000ms 内未退出，停止本轮调度并保留并发占用"，
  之后森林/其他任务全部停摆。

修复：
  1) 并发槽位幂等释放：AtomicBoolean 保证 release 只执行一次。
  2) 僵尸任务降级：取消后仍未退出时，登记冷却、强制回收槽位、记录错误，
     不再抛异常终止整轮调度。
  3) 僵尸冷却：同名任务 30 分钟内直接跳过，避免反复卡死调度链。
  4) 批次隔离：单任务异常/取消不再取消同批其它任务与后续批次。
  5) versionCode +100：保证可覆盖升级已安装的 4447 版本。

用法：在仓库根目录执行 python3 .ci/patch-scheduler.py
"""

import io
import os
import sys

TASK_RUNNER = "app/src/main/java/io/github/aoguai/sesameag/task/TaskRunner.kt"
APP_GRADLE = "app/build.gradle.kts"


def patch_text(path, pairs):
    if not os.path.isfile(path):
        raise SystemExit("::error::目标文件不存在: %s" % path)
    with io.open(path, "r", encoding="utf-8", newline="") as f:
        text = f.read()
    crlf = "\r\n" in text
    work = text.replace("\r\n", "\n") if crlf else text

    for name, old, new in pairs:
        n = work.count(old)
        if n != 1:
            raise SystemExit(
                "::error::锚点匹配数异常（%s: 期望 1 实际 %d），上游代码结构可能已变化，已中止构建" % (name, n)
            )
        work = work.replace(old, new, 1)
        print("已应用: %s" % name)

    if crlf:
        work = work.replace("\n", "\r\n")
    with io.open(path, "w", encoding="utf-8", newline="") as f:
        f.write(work)


# ---------------------------------------------------------------- TaskRunner
IMPORT_OLD = """import kotlinx.coroutines.ensureActive
"""
IMPORT_NEW = """import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import java.util.concurrent.ConcurrentHashMap
"""

CONST_OLD = """        private const val DEFAULT_MAX_CONCURRENCY = 1
"""
CONST_NEW = """        private const val DEFAULT_MAX_CONCURRENCY = 1

        /** 僵尸任务冷却时长：同一任务短期内不再重复调度，避免反复卡死调度链。 */
        private const val ZOMBIE_COOLDOWN_MS = 30 * 60 * 1000L
"""

ZOMBIE_HELPER_OLD = """    /**
     * 执行单个任务
     */
    private suspend fun executeSingleTask(task: ModelTask, round: Int, roundStartTime: Long) {
        val taskName = task.getName() ?: "未知任务"
        val taskId = "$taskName-R$round"
        var startedAt: Long? = null
"""
ZOMBIE_HELPER_NEW = """    /** 僵尸任务冷却表：任务名 -> 冷却截止时间戳（毫秒）。 */
    private val zombieCooldownUntil = ConcurrentHashMap<String, Long>()

    private fun markZombie(taskName: String) {
        zombieCooldownUntil[taskName] = System.currentTimeMillis() + ZOMBIE_COOLDOWN_MS
    }

    private fun isZombieCoolingDown(taskName: String): Boolean {
        val until = zombieCooldownUntil[taskName] ?: return false
        if (System.currentTimeMillis() >= until) {
            zombieCooldownUntil.remove(taskName)
            return false
        }
        return true
    }

    /**
     * 执行单个任务
     */
    private suspend fun executeSingleTask(task: ModelTask, round: Int, roundStartTime: Long) {
        val taskName = task.getName() ?: "未知任务"
        val taskId = "$taskName-R$round"
        var startedAt: Long? = null

        if (isZombieCoolingDown(taskName)) {
            skippedCount.incrementAndGet()
            Log.record(TAG, "⏸ 任务 $taskName 处于僵尸任务冷却期（上次取消后未退出），本轮跳过以避免再次卡死调度")
            return
        }
"""

SLOT_OLD = """            val job = task.startTask(force = false, rounds = 1)
            executionJob = job
            // 启动后的槽位只随实际 Job 完成而释放，停止等待超时也不能提前释放。
            job.invokeOnCompletion { limiter.release() }
            releaseOnReturn = false
            val outcome = try {
                awaitTaskOutcome(task, job, taskId, timeout)
            } finally {
                if (!job.isCompleted) {
                    withContext(NonCancellable) {
                        job.cancel()
                        check(task.stopTaskAndWait(TASK_STOP_TIMEOUT_MS) && job.isCompleted) {
                            "任务取消后 ${TASK_STOP_TIMEOUT_MS}ms 内未退出，停止本轮调度并保留并发占用: $taskId"
                        }
                    }
                }
            }
"""
SLOT_NEW = """            val job = task.startTask(force = false, rounds = 1)
            executionJob = job
            // 槽位幂等释放：僵尸任务被判定后强制回收许可，不再永久占用并发槽位。
            val slotReleased = AtomicBoolean(false)
            val releaseSlotOnce = {
                if (slotReleased.compareAndSet(false, true)) limiter.release()
            }
            job.invokeOnCompletion { releaseSlotOnce() }
            releaseOnReturn = false
            val outcome = try {
                awaitTaskOutcome(task, job, taskId, timeout)
            } finally {
                if (!job.isCompleted) {
                    withContext(NonCancellable) {
                        job.cancel()
                        val exited = try {
                            task.stopTaskAndWait(TASK_STOP_TIMEOUT_MS) && job.isCompleted
                        } catch (e: Exception) {
                            Log.printStackTrace(TAG, "停止任务异常: $taskId", e)
                            false
                        }
                        if (!exited) {
                            // 僵尸任务只回收槽位并登记冷却，不再以异常终止整轮调度。
                            markZombie(taskName)
                            Log.error(
                                TAG,
                                "⚠️ 任务取消后 ${TASK_STOP_TIMEOUT_MS}ms 内未退出，判定为僵尸任务并回收并发槽位: $taskId"
                            )
                            releaseSlotOnce()
                        }
                    }
                }
            }
"""

CATCH_OLD = """        } catch (e: Exception) {
            recordTaskOutcome(taskId, roundStartTime, startedAt, TaskExecutionOutcome.FAILED, e.message)
            if (executionJob != null) throw e
        } finally {
"""
CATCH_NEW = """        } catch (e: Exception) {
            recordTaskOutcome(taskId, roundStartTime, startedAt, TaskExecutionOutcome.FAILED, e.message)
            // 单任务失败只影响自身，不再向上抛出取消整轮调度。
            Log.printStackTrace(TAG, "任务执行异常已隔离: $taskId", e)
        } finally {
"""

BATCH_OLD = """        return tasks.map { task ->
            async {
                val taskSessionCheck = runSessionCheck()
                if (taskSessionCheck !is AccountSessionCheck.Current) {
                    allTasksSucceeded.set(false)
                    Log.record(TAG, "⏸ 任务 ${task.getName()} 因${runSessionCheckDescription(taskSessionCheck)}而中止")
                    skippedCount.incrementAndGet()
                    return@async
                }
                if (ManualTask.isManualRunning) {
                    allTasksSucceeded.set(false)
                    skippedCount.incrementAndGet()
                    Log.record(TAG, "⏸ 任务 ${task.getName()} 因手动模式启动而中止")
                    return@async
                }
                executeSingleTask(task, round, roundStartTime)
            }
        }
"""
BATCH_NEW = """        return tasks.map { task ->
            async {
                try {
                    val taskSessionCheck = runSessionCheck()
                    if (taskSessionCheck !is AccountSessionCheck.Current) {
                        allTasksSucceeded.set(false)
                        Log.record(TAG, "⏸ 任务 ${task.getName()} 因${runSessionCheckDescription(taskSessionCheck)}而中止")
                        skippedCount.incrementAndGet()
                        return@async
                    }
                    if (ManualTask.isManualRunning) {
                        allTasksSucceeded.set(false)
                        skippedCount.incrementAndGet()
                        Log.record(TAG, "⏸ 任务 ${task.getName()} 因手动模式启动而中止")
                        return@async
                    }
                    executeSingleTask(task, round, roundStartTime)
                } catch (e: CancellationException) {
                    // 只有整个调度被真正取消才向上传播；单任务自身取消不再连带终止本轮。
                    if (!currentCoroutineContext().isActive) throw e
                    Log.record(TAG, "⏸ 任务 ${task.getName()} 已取消，本轮剩余任务继续执行")
                } catch (e: Exception) {
                    // 单任务异常隔离：一个任务失败不能取消同批其它任务与后续批次。
                    allTasksSucceeded.set(false)
                    failureCount.incrementAndGet()
                    Log.printStackTrace(TAG, "单任务异常已隔离: ${task.getName()}", e)
                }
            }
        }
"""

# ---------------------------------------------------------------- build.gradle.kts
VERSION_OLD = """        versionCode = gitCommitCount
"""
VERSION_NEW = """        versionCode = gitCommitCount + 100
"""


def main():
    patch_text(
        TASK_RUNNER,
        [
            ("import.isActive/ConcurrentHashMap", IMPORT_OLD, IMPORT_NEW),
            ("companion.ZOMBIE_COOLDOWN_MS", CONST_OLD, CONST_NEW),
            ("executeSingleTask.zombieCooldown", ZOMBIE_HELPER_OLD, ZOMBIE_HELPER_NEW),
            ("executeSingleTask.slotRelease", SLOT_OLD, SLOT_NEW),
            ("executeSingleTask.catchIsolate", CATCH_OLD, CATCH_NEW),
            ("scheduleTaskBatch.isolate", BATCH_OLD, BATCH_NEW),
        ],
    )
    patch_text(APP_GRADLE, [("build.versionCode", VERSION_OLD, VERSION_NEW)])
    print("补丁全部应用完成")


if __name__ == "__main__":
    main()
