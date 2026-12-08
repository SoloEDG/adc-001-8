/**
 * 回滚时序核验脚本（与 UI 共用 src/migration.ts 引擎）。
 *
 * 运行: npm run verify
 *   1. 固定参数 P0=(4 节点, 参数分片) 下核验两种失败时序:
 *      A. pre-commit      提交前失败（commit-prepare，0 个已确认分片）
 *      B. partial-commit  部分提交后失败（commit-confirm，S0/S1 已确认）
 *      C. success         完整提交对照
 *   2. 修改参数矩阵 (6P / 8P / 5P / 4R) 重跑部分提交时序，重新核验
 *      容量、状态摘要与恢复结论；每次运行追加哈希链记录，互不覆盖。
 *   产物:
 *      verification/run-ledger.jsonl                 本次会话追加式运行账本
 *      verification/rollback-verification-report.json 结构化核验报告
 *      verification/rollback-verification-report.md  中文核验报告
 */
import assert from 'node:assert/strict'
import { mkdirSync, writeFileSync, readFileSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import {
  RunLedger,
  startRun,
  advanceRun,
  rollbackRun,
  cleanupOrphans,
  resumeFromSource,
  buildRunRecord,
  computeCapacity,
  buildTopology,
  liveCapacity,
  phaseLabel,
  checkpointSummary,
  SOURCE_TOPOLOGY,
  TRAINING_TASK_ID,
  stableStringify,
  cyrb53Hex,
  type LiveRun,
  type MigrationParams,
  type TimingChoice,
  type RunRecordDoc,
  type CapacityStats,
  type LedgerEntry,
} from '../src/migration'

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '../..')
const OUT_DIR = resolve(ROOT, 'verification')
mkdirSync(OUT_DIR, { recursive: true })

/* --------------------------------- 工具 --------------------------------- */

interface Check {
  name: string
  pass: boolean
  detail?: string
}

function check(checks: Check[], name: string, fn: () => void): void {
  try {
    fn()
    checks.push({ name, pass: true })
  } catch (error) {
    checks.push({ name, pass: false, detail: error instanceof Error ? error.message : String(error) })
  }
}

function clockFactory(): () => string {
  let seconds = 9 * 3600 + 41 * 60
  return () => {
    seconds += 6
    const h = Math.floor(seconds / 3600)
    const m = Math.floor((seconds % 3600) / 60)
    const s = seconds % 60
    return `${String(h).padStart(2, '0')}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`
  }
}

function capBrief(cap: CapacityStats) {
  return {
    totalCapacity: cap.totalCapacity,
    committedBytes: cap.committedBytes,
    stagedBytes: cap.stagedBytes,
    confirmedBytes: cap.confirmedBytes,
    orphanBytes: cap.orphanBytes,
    physicalBytes: cap.physicalBytes,
    placementFeasible: cap.placementFeasible,
    committedOverloadNodes: cap.committedOverloadNodes,
    physicalOverloadNodes: cap.physicalOverloadNodes,
    nodes: cap.nodes.map((n) => ({
      nodeId: n.nodeId,
      capacity: n.capacity,
      committedBytes: n.committedBytes,
      stagedBytes: n.stagedBytes,
      confirmedBytes: n.confirmedBytes,
      orphanBytes: n.orphanBytes,
      physicalBytes: n.physicalBytes,
      committedOverCapacity: n.committedOverCapacity,
      physicalOverCapacity: n.physicalOverCapacity,
    })),
  }
}

function findNode(cap: CapacityStats, nodeId: string) {
  const node = cap.nodes.find((n) => n.nodeId === nodeId)
  assert.ok(node, `capacity node ${nodeId} should exist`)
  return node
}

/* --------------------------------- 驱动 --------------------------------- */

interface DriveContext {
  seq: number
  params: MigrationParams
  timing: TimingChoice
  run: LiveRun
  record: RunRecordDoc
  checks: Check[]
  artifactsAtFailure?: Array<{ state: string; shardId: string; nodeId: string }>
  artifactsAtRollback?: Array<{ state: string; shardId: string; nodeId: string }>
  pointerAtFailure?: string
  capFailure?: ReturnType<typeof capBrief>
  capRollback?: ReturnType<typeof capBrief>
  capCleanup?: ReturnType<typeof capBrief>
  recordEntry: LedgerEntry
}

const ledger = new RunLedger()
let seq = 0
const contexts: DriveContext[] = []

function drive(params: MigrationParams, timing: TimingChoice, options: { cleanup?: boolean; resume?: boolean } = {}): DriveContext {
  const currentSeq = (seq += 1)
  const clock = clockFactory()
  const checks: Check[] = []
  let run = startRun(params, timing, currentSeq, clock())
  let guard = 0
  while (run.phase === 'running' && guard < 200) {
    run = advanceRun(run, clock())
    guard += 1
  }
  assert.ok(guard < 200, 'run did not terminate')

  const finalizedAt = clock()
  const record = buildRunRecord(run, finalizedAt)
  const recordEntry = ledger.append({ entryType: 'run.record', runId: run.runId, at: finalizedAt, payload: record })

  const ctx: DriveContext = { seq: currentSeq, params, timing, run, record, checks, recordEntry }

  if (run.phase === 'failed') {
    ctx.artifactsAtFailure = structuredClone(run.artifacts)
    ctx.pointerAtFailure = run.activeTopologyVersionId
    ctx.capFailure = capBrief(liveCapacity(run))

    run = rollbackRun(run, clock())
    ctx.artifactsAtRollback = structuredClone(run.artifacts)
    ctx.capRollback = capBrief(run.rollback!.capacityAtRollback)
    ledger.append({ entryType: 'run.rollback', runId: run.runId, at: clock(), payload: run.rollback })

    if (options.cleanup && run.rollback!.orphanedShardIds.length > 0) {
      run = cleanupOrphans(run, clock())
      ctx.capCleanup = capBrief(run.cleanup!.capacityAfterCleanup)
      ledger.append({ entryType: 'orphan.cleaned', runId: run.runId, at: clock(), payload: run.cleanup })
    }
    if (options.resume) {
      run = resumeFromSource(run, clock())
      ledger.append({ entryType: 'task.resumed', runId: run.runId, at: clock(), payload: { taskId: run.task.taskId, status: run.task.status, at: run.resumedAt } })
    }
  }

  ctx.run = run
  contexts.push(ctx)
  return ctx
}

/* --------------------------- 场景 A：提交前失败 --------------------------- */

const P0: MigrationParams = { nodeCount: 4, mode: 'partitioned' }
const A = drive(P0, 'pre-commit', { resume: true })

check(A.checks, 'A1 失败阶段为 commit-prepare（提交前）', () => {
  assert.equal(A.run.phase, 'rolled-back')
  assert.equal(A.run.failure?.stageCode, 'commit-prepare')
  assert.match(A.run.failure?.stageLabel ?? '', /提交前失败/)
})
check(A.checks, 'A2 没有任何分片被确认（confirmed=[]）', () => {
  assert.deepEqual(A.run.failure?.confirmedShards, [])
  assert.deepEqual(A.run.confirmedShards, [])
  assert.deepEqual(A.record.confirmedShards, [])
})
check(A.checks, 'A3 失败时刻 6 个目标产物全部停留在 staged', () => {
  assert.equal(A.artifactsAtFailure?.length, 6)
  assert.ok(A.artifactsAtFailure?.every((a: { state: string }) => a.state === 'staged'))
})
check(A.checks, 'A4 失败时刻拓扑指针仍指向源版本', () => {
  assert.equal(A.pointerAtFailure, SOURCE_TOPOLOGY.versionId)
  assert.equal(A.run.targetTopology.versionId, buildTopology(P0, 'target', A.seq).versionId)
})
check(A.checks, 'A5 运行记录保留版本/检查点摘要/失败阶段', () => {
  assert.equal(A.record.sourceTopology.versionId, SOURCE_TOPOLOGY.versionId)
  assert.equal(A.record.targetTopology.role, 'target')
  assert.ok(A.record.targetTopology.versionId.startsWith('TOPO-TGT-4P-'))
  assert.equal(A.record.checkpoint.checkpointId, 'checkpoint-48200')
  assert.equal(A.record.checkpoint.step, 48200)
  assert.equal(A.record.checkpoint.shardIds.length, 6)
  assert.equal(A.record.checkpoint.totalBytes, 324)
  assert.match(A.record.checkpoint.digest, /^CKPT-/)
  assert.equal(A.record.failureStageCode, 'commit-prepare')
  assert.ok(A.record.failureReason && A.record.failureReason.length > 10)
  assert.ok(A.record.startedAt && A.record.finalizedAt)
})
check(A.checks, 'A6 回滚后拓扑恢复为提交前源版本', () => {
  assert.equal(A.run.rollback?.restoredTopologyVersionId, SOURCE_TOPOLOGY.versionId)
  assert.equal(A.run.activeTopologyVersionId, SOURCE_TOPOLOGY.versionId)
  assert.equal(A.run.rollback?.invariants.topologyRestored, true)
})
check(A.checks, 'A7 回滚只撤销本次目标临时分片：6 个 discard-staged，0 孤立', () => {
  const d = A.run.rollback!.dispositions
  assert.equal(d.length, 6)
  assert.ok(d.every((item) => item.kind === 'discard-staged'))
  assert.ok(d.every((item) => item.key.startsWith(`${A.run.runId}#`)))
  assert.deepEqual(A.run.rollback!.orphanedShardIds, [])
  assert.deepEqual(A.run.rollback!.discardedShardIds, ['S0', 'S1', 'S2', 'S3', 'S4', 'S5'])
  assert.equal(A.run.artifacts.every((a) => a.state === 'discarded'), true)
})
check(A.checks, 'A8 源检查点被训练任务引用且 6/6 保留', () => {
  const refs = A.run.rollback!.preservedSourceShards
  assert.equal(refs.length, 6)
  assert.ok(refs.every((ref) => ref.refCount === 1 && ref.referencedBy.includes(TRAINING_TASK_ID)))
  assert.equal(A.run.sourceShards.length, 6)
  assert.ok(A.run.sourceShards.every((s) => s.state === 'source-live'))
  assert.equal(A.run.task.taskId, TRAINING_TASK_ID)
})
check(A.checks, 'A9 容量统计回到提交前基线 324 GB（无孤立占用）', () => {
  const cap = A.run.rollback!.capacityAtRollback
  assert.equal(cap.committedBytes, 324)
  assert.equal(cap.orphanBytes, 0)
  assert.equal(cap.stagedBytes, 0)
  assert.equal(cap.physicalBytes, 324)
  const baseline = computeCapacity(SOURCE_TOPOLOGY)
  baseline.nodes.forEach((baseNode) => {
    const node = findNode(cap, baseNode.nodeId)
    assert.equal(node.committedBytes, baseNode.committedBytes)
  })
  assert.deepEqual(cap.committedOverloadNodes, ['worker-02'])
})
check(A.checks, 'A10 恢复结论明确为源拓扑可恢复、临时分片已撤销', () => {
  assert.ok(A.run.rollback!.conclusion.includes(SOURCE_TOPOLOGY.versionId))
  assert.ok(A.run.rollback!.conclusion.includes('已全部撤销'))
  assert.ok(A.run.rollback!.conclusion.includes('引用'))
  assert.equal(phaseLabel(A.run), '已回滚源拓扑')
  assert.equal(A.run.task.status, 'resumed')
})
check(A.checks, 'A11 回滚不变量全部成立', () => {
  assert.deepEqual(A.run.rollback!.invariants, {
    topologyRestored: true,
    sourceReferencesPreserved: true,
    sourceArtifactsIntact: true,
    confirmedMarkedOrphaned: true,
    orphansNotMarkedRestored: true,
    noTargetActiveAfterRollback: true,
    rollbackScopedToRun: true,
  })
})

/* ------------------------- 场景 B：部分提交后失败 ------------------------- */

const B = drive(P0, 'partial-commit', { cleanup: true, resume: true })

check(B.checks, 'B1 失败阶段为 commit-confirm，已确认 S0、S1', () => {
  assert.equal(B.run.failure?.stageCode, 'commit-confirm')
  assert.deepEqual(B.run.failure?.confirmedShards, ['S0', 'S1'])
  assert.deepEqual(B.run.confirmedShards, ['S0', 'S1'])
  assert.match(B.run.failure?.reason ?? '', /S2/)
  assert.equal(B.record.failureStageCode, 'commit-confirm')
  assert.deepEqual(B.record.confirmedShards, ['S0', 'S1'])
})
check(B.checks, 'B2 失败时刻产物状态：S0/S1 confirmed，其余 staged', () => {
  const atFailure = B.artifactsAtFailure!
  for (const shardId of ['S0', 'S1']) {
    const replicas = atFailure.filter((a: { shardId: string }) => a.shardId === shardId)
    assert.equal(replicas.length, 1)
    assert.ok(replicas.every((a: { state: string }) => a.state === 'confirmed'))
  }
  for (const shardId of ['S2', 'S3', 'S4', 'S5']) {
    const replicas = atFailure.filter((a: { shardId: string }) => a.shardId === shardId)
    assert.ok(replicas.every((a: { state: string }) => a.state === 'staged'))
  }
  assert.equal(B.pointerAtFailure, SOURCE_TOPOLOGY.versionId)
})
check(B.checks, 'B3 失败时刻容量：源提交 324 + 已确认 114 + 临时 210 = 物理 648', () => {
  const cap = B.capFailure!
  assert.equal(cap.committedBytes, 324)
  assert.equal(cap.confirmedBytes, 114) // S0=54 + S1=60
  assert.equal(cap.stagedBytes, 210) // S2=48 S3=66 S4=42 S5=54
  assert.equal(cap.physicalBytes, 648)
})
check(B.checks, 'B4 回滚后 S0/S1 标记 orphaned-pending（孤立待清理），不是已恢复', () => {
  const atRollback = B.artifactsAtRollback!
  const orphaned = atRollback.filter((a) => a.state === 'orphaned-pending')
  assert.equal(orphaned.length, 2)
  assert.deepEqual(orphaned.map((a) => a.shardId).sort(), ['S0', 'S1'])
  assert.deepEqual(orphaned.map((a) => a.nodeId).sort(), ['worker-01', 'worker-02'])
  assert.ok(atRollback.every((a) => a.state !== 'active'))
  assert.deepEqual(B.run.rollback!.orphanedShardIds, ['S0', 'S1'])
  assert.deepEqual(B.run.rollback!.discardedShardIds, ['S2', 'S3', 'S4', 'S5'])
  assert.ok(B.run.rollback!.invariants.confirmedMarkedOrphaned)
  assert.ok(B.run.rollback!.invariants.orphansNotMarkedRestored)
})
check(B.checks, 'B5 回滚后容量：提交态 324，孤立 114，物理 438；节点级过载可见', () => {
  const cap = B.run.rollback!.capacityAtRollback
  assert.equal(cap.committedBytes, 324)
  assert.equal(cap.orphanBytes, 114)
  assert.equal(cap.physicalBytes, 438)
  const w01 = findNode(cap, 'worker-01')
  assert.equal(w01.committedBytes, 96) // 源 S0+S4
  assert.equal(w01.orphanBytes, 54) // 目标 S0 副本
  assert.equal(w01.physicalBytes, 150)
  assert.equal(w01.physicalOverCapacity, true)
  const w02 = findNode(cap, 'worker-02')
  assert.equal(w02.committedBytes, 114) // 源 S1+S5（源布局本身过载）
  assert.equal(w02.orphanBytes, 60) // 目标 S1 副本
  assert.equal(w02.physicalBytes, 174)
  assert.equal(w02.committedOverCapacity, true)
  assert.equal(w02.physicalOverCapacity, true)
  assert.deepEqual(cap.physicalOverloadNodes.sort(), ['worker-01', 'worker-02'])
})
check(B.checks, 'B6 源检查点与引用关系不受回滚影响', () => {
  const refs = B.run.rollback!.preservedSourceShards
  assert.equal(refs.length, 6)
  assert.ok(refs.every((ref) => ref.refCount === 1 && ref.referencedBy[0] === TRAINING_TASK_ID))
  assert.ok(B.run.sourceShards.every((s) => s.state === 'source-live'))
  const dispositionKeys = B.run.rollback!.dispositions.map((d) => d.key)
  assert.ok(dispositionKeys.every((key) => key.startsWith(B.run.runId + '#')))
  assert.equal(B.run.rollback!.sourceCheckpointId, 'checkpoint-48200')
})
check(B.checks, 'B7 恢复结论必须写明孤立待清理而非恢复', () => {
  const conclusion = B.run.rollback!.conclusion
  assert.ok(conclusion.includes('孤立待清理'))
  assert.ok(conclusion.includes('S0'))
  assert.ok(conclusion.includes('S1'))
  assert.ok(conclusion.includes(SOURCE_TOPOLOGY.versionId))
  assert.ok(!conclusion.includes('迁移成功'))
})
check(B.checks, 'B8 清理孤立分片后容量回到源基线，回滚快照不被改写', () => {
  assert.ok(B.run.cleanup)
  assert.deepEqual(B.run.cleanup.cleanedKeys.sort(), B.run.rollback!.orphanArtifactKeys.sort())
  assert.equal(B.run.cleanup.capacityAfterCleanup.orphanBytes, 0)
  assert.equal(B.run.cleanup.capacityAfterCleanup.physicalBytes, 324)
  assert.equal(B.run.rollback!.capacityAtRollback.orphanBytes, 114) // 历史快照保留
  assert.ok(B.run.artifacts.filter((a) => a.state === 'orphaned-pending').length === 0)
  assert.ok(B.run.artifacts.filter((a) => a.state === 'cleaned').length === 2)
  assert.equal(B.run.task.status, 'resumed')
})
check(B.checks, 'B9 回滚全部不变量成立', () => {
  assert.ok(B.run.rollback!.invariants.topologyRestored)
  assert.ok(B.run.rollback!.invariants.sourceReferencesPreserved)
  assert.ok(B.run.rollback!.invariants.sourceArtifactsIntact)
  assert.ok(B.run.rollback!.invariants.confirmedMarkedOrphaned)
  assert.ok(B.run.rollback!.invariants.orphansNotMarkedRestored)
  assert.ok(B.run.rollback!.invariants.noTargetActiveAfterRollback)
  assert.ok(B.run.rollback!.invariants.rollbackScopedToRun)
})

/* --------------------------- 场景 C：完整成功对照 --------------------------- */

const C = drive({ nodeCount: 6, mode: 'partitioned' }, 'success')

check(C.checks, 'C1 成功时序切换到目标拓扑并全部 active', () => {
  assert.equal(C.run.phase, 'succeeded')
  assert.ok(!C.run.failure)
  assert.equal(C.run.activeTopologyVersionId, C.run.targetTopology.versionId)
  assert.equal(C.run.artifacts.length, 6)
  assert.ok(C.run.artifacts.every((a) => a.state === 'active'))
  assert.deepEqual(C.run.confirmedShards, ['S0', 'S1', 'S2', 'S3', 'S4', 'S5'])
  assert.equal(C.run.task.status, 'resumed')
  assert.equal(C.record.outcome, 'succeeded')
})
check(C.checks, 'C2 6 节点目标布局容量可行（每分片独占节点）', () => {
  const cap = computeCapacity(C.run.targetTopology)
  assert.equal(cap.committedBytes, 324)
  assert.equal(cap.totalCapacity, 576)
  assert.equal(cap.placementFeasible, true)
  assert.deepEqual(cap.committedOverloadNodes, [])
})

/* ------------------------- 参数矩阵：改参数后重验 ------------------------- */

interface MatrixExpectation {
  params: MigrationParams
  label: string
  /** 目标布局在所有节点上的占用合计（复制模式按副本倍增）。 */
  targetCommitted: number
  targetCapacityTotal: number
  targetFeasible: boolean
  targetOverload: string[]
  orphanBytes: number
  orphanArtifacts: number
  orphanHosts: string[]
  physicalAfterRollback: number
}

const matrixExpectations: MatrixExpectation[] = [
  {
    params: { nodeCount: 6, mode: 'partitioned' },
    label: '6 节点 · 参数分片（均衡）',
    targetCommitted: 324,
    targetCapacityTotal: 576,
    targetFeasible: true,
    targetOverload: [],
    orphanBytes: 114,
    orphanArtifacts: 2,
    orphanHosts: ['worker-01', 'worker-02'],
    physicalAfterRollback: 438,
  },
  {
    params: { nodeCount: 8, mode: 'partitioned' },
    label: '8 节点 · 参数分片（含空闲节点）',
    targetCommitted: 324,
    targetCapacityTotal: 768,
    targetFeasible: true,
    targetOverload: [],
    orphanBytes: 114,
    orphanArtifacts: 2,
    orphanHosts: ['worker-01', 'worker-02'],
    physicalAfterRollback: 438,
  },
  {
    params: { nodeCount: 5, mode: 'partitioned' },
    label: '5 节点 · 参数分片（worker-01 过载 108/96）',
    targetCommitted: 324,
    targetCapacityTotal: 480,
    targetFeasible: false,
    targetOverload: ['worker-01'],
    orphanBytes: 114,
    orphanArtifacts: 2,
    orphanHosts: ['worker-01', 'worker-02'],
    physicalAfterRollback: 438,
  },
  {
    params: { nodeCount: 4, mode: 'replicated' },
    label: '4 节点 · 全量复制（每节点 6 分片 / 384 GB）',
    targetCommitted: 1296,
    targetCapacityTotal: 1536,
    targetFeasible: true,
    targetOverload: [],
    orphanBytes: 456,
    orphanArtifacts: 8,
    orphanHosts: ['worker-01', 'worker-02', 'worker-03', 'worker-04'],
    physicalAfterRollback: 780,
  },
]

interface MatrixRowReport extends MatrixExpectation {
  runId: string
  recordId: string
  targetVersionId: string
  targetLayoutDigest: string
  targetCommittedBytes: number
  rollbackCommittedBytes: number
  rollbackOrphanBytes: number
  rollbackPhysicalBytes: number
  cleanedPhysicalBytes: number
  statusLabelAfterRollback: string
  conclusion: string
  checks: Check[]
}

const matrixRows: MatrixRowReport[] = []

for (const expectation of matrixExpectations) {
  const M = drive(expectation.params, 'partial-commit', { cleanup: true })
  const checks: Check[] = M.checks

  check(checks, `M[${expectation.label}] 目标拓扑版本随参数变化且容量核验正确`, () => {
    assert.equal(M.record.targetTopology.versionId, buildTopology(expectation.params, 'target', M.seq).versionId)
    assert.equal(M.record.capacitySummary?.targetPlannedCommittedBytes, expectation.targetCommitted)
    assert.equal(M.record.capacitySummary?.targetPlacementFeasible, expectation.targetFeasible)
    assert.deepEqual(M.record.capacitySummary?.targetOverloadNodes, expectation.targetOverload)
    const targetCap = computeCapacity(M.run.targetTopology)
    assert.equal(targetCap.committedBytes, expectation.targetCommitted)
    assert.equal(targetCap.totalCapacity, expectation.targetCapacityTotal)
    assert.equal(targetCap.placementFeasible, expectation.targetFeasible)
    assert.deepEqual(targetCap.committedOverloadNodes, expectation.targetOverload)
  })
  check(checks, `M[${expectation.label}] 两种时序字段齐全且失败阶段一致`, () => {
    assert.equal(M.record.failureStageCode, 'commit-confirm')
    assert.deepEqual(M.record.confirmedShards, ['S0', 'S1'])
    assert.equal(M.record.checkpoint.digest, A.record.checkpoint.digest) // 同一输入检查点摘要
    assert.equal(M.record.sourceTopology.versionId, SOURCE_TOPOLOGY.versionId)
  })
  check(checks, `M[${expectation.label}] 回滚容量/孤立统计符合参数布局`, () => {
    const cap = M.run.rollback!.capacityAtRollback
    assert.equal(cap.committedBytes, 324)
    assert.equal(cap.orphanBytes, expectation.orphanBytes)
    assert.equal(cap.physicalBytes, expectation.physicalAfterRollback)
    assert.equal(M.run.rollback!.orphanArtifactKeys.length, expectation.orphanArtifacts)
    const hosts = [...new Set(M.run.rollback!.dispositions.filter((d) => d.kind === 'mark-orphaned').map((d) => d.nodeId))].sort()
    assert.deepEqual(hosts, expectation.orphanHosts)
    assert.deepEqual(M.run.rollback!.orphanedShardIds, ['S0', 'S1'])
  })
  check(checks, `M[${expectation.label}] 状态摘要与恢复结论`, () => {
    assert.ok(M.run.rollback!.conclusion.includes('孤立待清理'))
    assert.ok(M.run.rollback!.conclusion.includes(SOURCE_TOPOLOGY.versionId))
    assert.equal(M.run.rollback!.invariants.topologyRestored, true)
    assert.equal(M.run.rollback!.invariants.sourceReferencesPreserved, true)
    assert.equal(phaseLabel(M.run), '已回滚源拓扑 · 孤立分片已清理')
  })
  check(checks, `M[${expectation.label}] 清理后容量回落源基线 324 GB`, () => {
    assert.ok(M.run.cleanup)
    assert.equal(M.run.cleanup!.capacityAfterCleanup.orphanBytes, 0)
    assert.equal(M.run.cleanup!.capacityAfterCleanup.physicalBytes, 324)
    assert.equal(M.run.cleanup!.cleanedKeys.length, expectation.orphanArtifacts)
  })

  matrixRows.push({
    ...expectation,
    runId: M.run.runId,
    recordId: M.record.recordId,
    targetVersionId: M.record.targetTopology.versionId,
    targetLayoutDigest: M.record.targetTopology.layoutDigest,
    targetCommittedBytes: M.record.capacitySummary?.targetPlannedCommittedBytes ?? 0,
    rollbackCommittedBytes: M.run.rollback!.capacityAtRollback.committedBytes,
    rollbackOrphanBytes: M.run.rollback!.capacityAtRollback.orphanBytes,
    rollbackPhysicalBytes: M.run.rollback!.capacityAtRollback.physicalBytes,
    cleanedPhysicalBytes: M.run.cleanup!.capacityAfterCleanup.physicalBytes,
    statusLabelAfterRollback: phaseLabel(M.run),
    conclusion: M.run.rollback!.conclusion,
    checks,
  })
}

/* --------------------- 历史不可覆盖 / 哈希链完整性 --------------------- */

const integrityChecks: Check[] = []
const chain = ledger.verifyChain()
check(integrityChecks, 'L1 运行账本哈希链完整', () => {
  assert.equal(chain.ok, true, chain.brokenSeq ? `broken at seq ${chain.brokenSeq}` : 'chain invalid')
})

const recordEntries = ledger.entries.filter((entry) => entry.entryType === 'run.record')
check(integrityChecks, 'L2 7 次运行记录 recordId/runId 全部唯一（含两种时序+参数矩阵）', () => {
  assert.equal(recordEntries.length, 7)
  const recordIds = recordEntries.map((e) => (e.payload as RunRecordDoc).recordId)
  const runIds = recordEntries.map((e) => e.runId)
  assert.equal(new Set(recordIds).size, 7)
  assert.equal(new Set(runIds).size, 7)
})

const fingerprints = new Map<string, string>()
for (const ctx of contexts) {
  fingerprints.set(ctx.run.runId, cyrb53Hex(stableStringify(ctx.record)))
}
check(integrityChecks, 'L3 追加新运行后，旧记录载荷指纹保持不变（历史未被覆盖）', () => {
  for (const entry of recordEntries) {
    const doc = entry.payload as RunRecordDoc
    const nowFingerprint = cyrb53Hex(stableStringify(doc))
    assert.equal(nowFingerprint, fingerprints.get(entry.runId))
  }
  // 显式核对 A（最早的失败记录）在全部矩阵运行之后仍保留原始时序与失败阶段
  const docA = recordEntries.find((e) => e.runId === A.run.runId)!.payload as RunRecordDoc
  assert.equal(docA.timing, 'pre-commit')
  assert.equal(docA.outcome, 'failed-pre-commit')
  assert.equal(docA.failureStageCode, 'commit-prepare')
  assert.deepEqual(docA.confirmedShards, [])
  const docB = recordEntries.find((e) => e.runId === B.run.runId)!.payload as RunRecordDoc
  assert.equal(docB.timing, 'partial-commit')
  assert.deepEqual(docB.confirmedShards, ['S0', 'S1'])
})

const targetVersionIds = [P0, ...matrixExpectations.map((m) => m.params)].map((params) =>
  buildTopology(params, 'target').versionId,
)
check(integrityChecks, 'L4 不同参数产生不同目标拓扑版本标识', () => {
  assert.equal(new Set(targetVersionIds).size, targetVersionIds.length)
  assert.ok(targetVersionIds[0].startsWith('TOPO-TGT-4P-'))
  assert.ok(targetVersionIds[4].startsWith('TOPO-TGT-4R-'))
})

const jsonl = ledger.toJSONL()
writeFileSync(resolve(OUT_DIR, 'run-ledger.jsonl'), `${jsonl}\n`, 'utf8')
const reparsed = new RunLedger()
reparsed.hydrate(
  readFileSync(resolve(OUT_DIR, 'run-ledger.jsonl'), 'utf8')
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line) as LedgerEntry),
)
check(integrityChecks, 'L5 落盘 JSONL 重新解析后哈希链仍完整', () => {
  assert.equal(reparsed.entries.length, ledger.entries.length)
  assert.equal(reparsed.verifyChain().ok, true)
})

/* -------------------------------- 报告 -------------------------------- */

const allChecks: Check[] = [...A.checks, ...B.checks, ...C.checks, ...matrixRows.flatMap((row) => row.checks), ...integrityChecks]
const passed = allChecks.filter((c) => c.pass).length
const failedCount = allChecks.length - passed

function scenarioReport(ctx: DriveContext, title: string, id: string) {
  return {
    id,
    title,
    runId: ctx.run.runId,
    recordId: ctx.record.recordId,
    timing: ctx.timing,
    params: ctx.params,
    phase: ctx.run.phase,
    outcome: ctx.record.outcome,
    sourceTopologyVersion: ctx.record.sourceTopology.versionId,
    targetTopologyVersion: ctx.record.targetTopology.versionId,
    targetLayoutDigest: ctx.record.targetTopology.layoutDigest,
    checkpoint: {
      id: ctx.record.checkpoint.checkpointId,
      step: ctx.record.checkpoint.step,
      shardCount: ctx.record.checkpoint.shardIds.length,
      totalBytes: ctx.record.checkpoint.totalBytes,
      digest: ctx.record.checkpoint.digest,
      crc: ctx.record.checkpoint.crc,
    },
    failureStage: ctx.record.failureStageCode ?? null,
    failureStageLabel: ctx.record.failureStageLabel ?? null,
    failureReason: ctx.record.failureReason ?? null,
    confirmedShards: ctx.record.confirmedShards,
    stagedShards: ctx.record.stagedShards,
    orphanedShardIds: ctx.run.rollback?.orphanedShardIds ?? [],
    discardedShardIds: ctx.run.rollback?.discardedShardIds ?? [],
    capacityAtFailure: ctx.capFailure ?? null,
    capacityAtRollback: ctx.capRollback ?? null,
    capacityAfterCleanup: ctx.capCleanup ?? null,
    rollbackConclusion: ctx.run.rollback?.conclusion ?? null,
    invariants: ctx.run.rollback?.invariants ?? null,
    statusLabel: phaseLabel(ctx.run),
    checks: ctx.checks,
  }
}

const report = {
  generatedAt: new Date().toISOString(),
  engine: 'src/migration.ts (shared by React UI and this verifier)',
  verification: {
    totalChecks: allChecks.length,
    passed,
    failed: failedCount,
    allPassed: failedCount === 0 && chain.ok,
    ledgerEntries: ledger.entries.length,
    ledgerChainOk: chain.ok,
    ledgerFile: 'verification/run-ledger.jsonl',
  },
  sourceTopology: {
    versionId: SOURCE_TOPOLOGY.versionId,
    signature: SOURCE_TOPOLOGY.signature,
    layoutDigest: SOURCE_TOPOLOGY.layoutDigest,
    nodes: SOURCE_TOPOLOGY.nodes,
    capacityBaseline: capBrief(computeCapacity(SOURCE_TOPOLOGY)),
  },
  scenarios: [
    scenarioReport(A, '时序 A · 提交前失败（commit-prepare）', 'A-pre-commit'),
    scenarioReport(B, '时序 B · 部分提交后失败（commit-confirm，S0/S1 已确认）', 'B-partial-commit'),
    scenarioReport(C, '对照 C · 完整提交成功（6 节点参数分片）', 'C-success'),
  ],
  parameterMatrix: matrixRows.map((row) => ({ ...row, checks: undefined })),
  matrixChecks: matrixRows.map((row) => ({ label: row.label, checks: row.checks })),
  integrityChecks,
  ledger: ledger.entries.map((entry) => ({ seq: entry.seq, entryType: entry.entryType, runId: entry.runId, at: entry.at, hash: entry.hash })),
}

writeFileSync(resolve(OUT_DIR, 'rollback-verification-report.json'), JSON.stringify(report, null, 2), 'utf8')

/* ------------------------------ Markdown 报告 ----------------------------- */

const md: string[] = []
md.push('# 迁移提交失败 / 回滚时序核验报告')
md.push('')
md.push(`- 生成时间（UTC）：${report.generatedAt}`)
md.push(`- 核验引擎：\`src/migration.ts\`（与浏览器 Workbench 共用同一套状态机）`)
md.push(`- 断言结果：**${passed}/${allChecks.length} 通过**${failedCount === 0 ? '，全部通过 ✅' : `，${failedCount} 项失败 ❌`}`)
md.push(`- 运行账本：${ledger.entries.length} 条哈希链记录，链完整性 ${chain.ok ? '通过 ✅' : '失败 ❌'}`)
md.push('')
md.push('## 1. 核验结论')
md.push('')
md.push('- **提交前失败（时序 A）**：失败发生在提交事务/目标拓扑版本登记阶段（`commit-prepare`），已确认分片为 `[]`；回滚把生效拓扑恢复为源版本 `' + SOURCE_TOPOLOGY.versionId + '`，6 个 staged 临时目标副本全部撤销（`discarded`），无孤立分片；源检查点 `checkpoint-48200` 的 6 个分片仍被训练任务 `' + TRAINING_TASK_ID + '` 引用（refCount=1），全部保留；容量回到 324 GB 提交态基线。')
md.push('- **部分提交后失败（时序 B）**：提交阶段逐分片确认，`S0、S1` 已 durable（各 1 个目标副本，落在 `worker-01/worker-02`），确认 `S2` 超时（`commit-confirm`）；回滚后拓扑恢复源版本，`S0/S1` 的目标副本被标记为 `orphaned-pending`（孤立待清理，114 GB），**状态不是已恢复/active**；`S2–S5` 的 4 个临时副本撤销。回滚时刻容量：源提交态 324 GB + 孤立 114 GB = 物理 438 GB（worker-01 150/96、worker-02 174/96）；执行孤立清理后物理占用回落 324 GB。')
md.push('- **参数变更重验**：6P / 8P / 5P / 4R 四组参数重跑部分提交时序，目标拓扑版本与容量结论随参数重算（5P 下 worker-01 布局 108/96 不可行；4R 下每节点全量 324/384，产生 8 个孤立副本共 456 GB）；每次运行追加独立记录，哈希链与载荷指纹证明历史运行未被新结果覆盖。')
md.push('')
md.push('## 2. 两种失败时序：拓扑 / 引用 / 容量')
md.push('')
md.push('| 时序 | 失败阶段 | 源拓扑版本 | 目标拓扑版本 | 已确认分片 | 回滚后生效拓扑 | 源检查点引用 | 回滚容量（提交/孤立/物理 GB） | 孤立分片 |')
md.push('| --- | --- | --- | --- | --- | --- | --- | --- | --- |')
for (const ctx of [A, B]) {
  const r = ctx.run.rollback!
  md.push(
    `| ${ctx.record.outcome === 'failed-pre-commit' ? 'A 提交前失败' : 'B 部分提交失败'} | \`${ctx.record.failureStageCode}\` | \`${ctx.record.sourceTopology.versionId}\` | \`${ctx.record.targetTopology.versionId}\` | \`${ctx.record.confirmedShards.join(', ') || '—'}\` | \`${r.restoredTopologyVersionId}\` | ${r.preservedSourceShards.length}/6 保留（${TRAINING_TASK_ID}） | ${r.capacityAtRollback.committedBytes} / ${r.capacityAtRollback.orphanBytes} / ${r.capacityAtRollback.physicalBytes} | ${r.orphanedShardIds.join(', ') || '无'} |`,
  )
}
md.push('')
md.push('### 关键容量节点（时序 B 回滚后）')
md.push('')
md.push('| 节点 | 容量 | 源提交占用 | 孤立占用 | 物理占用 | 提交态过载 | 物理过载 |')
md.push('| --- | --- | --- | --- | --- | --- | --- |')
for (const n of B.run.rollback!.capacityAtRollback.nodes) {
  md.push(`| ${n.nodeId} | ${n.capacity} | ${n.committedBytes} | ${n.orphanBytes} | ${n.physicalBytes} | ${n.committedOverCapacity ? '是' : '否'} | ${n.physicalOverCapacity ? '是' : '否'} |`)
}
md.push('')
md.push('> 源拓扑基线本身在 `worker-02` 存在 114/96 的布局过载（这正是迁移动机）；回滚恢复的是该提交前拓扑及其统计，孤立分片造成的额外物理压力在清理后消失。')
md.push('')
md.push('## 3. 修改参数后的容量 / 状态摘要 / 恢复结论')
md.push('')
md.push('| 参数 | 目标拓扑版本 | 目标容量(GB) | 目标布局可行 | 目标过载节点 | 孤立副本/GB | 回滚物理(GB) | 清理后物理(GB) | 恢复结论 |')
md.push('| --- | --- | --- | --- | --- | --- | --- | --- | --- |')
for (const row of matrixRows) {
  md.push(
    `| ${row.label} | \`${row.targetVersionId}\` | ${row.targetCommittedBytes}/${row.targetCapacityTotal} | ${row.targetFeasible ? '是' : '否'} | ${row.targetOverload.join(', ') || '—'} | ${row.orphanArtifacts} / ${row.rollbackOrphanBytes} | ${row.rollbackPhysicalBytes} | ${row.cleanedPhysicalBytes} | ${row.statusLabelAfterRollback} |`,
  )
}
md.push('')
md.push('每条运行记录均保存：源与目标拓扑版本（含布局指纹）、输入检查点摘要（`' + checkpointSummary.digest + '` / crc `' + checkpointSummary.crc + '`，6 分片 324 GB / step 48200）、已确认分片、失败阶段与原因、回滚处置与容量快照。详见 `rollback-verification-report.json` 与 `run-ledger.jsonl`。')
md.push('')
md.push('## 4. 断言明细')
md.push('')
for (const group of [
  ['场景 A · 提交前失败', A.checks],
  ['场景 B · 部分提交后失败', B.checks],
  ['场景 C · 完整成功对照', C.checks],
  ...matrixRows.map((row) => [`参数矩阵 · ${row.label}`, row.checks] as [string, Check[]]),
  ['账本完整性', integrityChecks],
] as Array<[string, Check[]]>) {
  md.push(`### ${group[0]}（${group[1].filter((c) => c.pass).length}/${group[1].length}）`)
  md.push('')
  for (const item of group[1]) {
    md.push(`- ${item.pass ? '✅' : '❌'} ${item.name}${item.pass ? '' : ` —— ${item.detail ?? ''}`}`)
  }
  md.push('')
}
md.push('## 5. 复现方式')
md.push('')
md.push('```bash')
md.push('npm ci')
md.push('npm run verify   # esbuild 打包 scripts/verify-rollback.ts 后用 Node 执行')
md.push('npm run dev      # 浏览器 Workbench 可交互复现两种时序与回滚')
md.push('```')
md.push('')

writeFileSync(resolve(OUT_DIR, 'rollback-verification-report.md'), md.join('\n'), 'utf8')

/* -------------------------------- 控制台 -------------------------------- */

const line = (label: string, ok: boolean, extra = '') => {
  console.log(`${ok ? '✓' : '✗'} ${label}${extra ? ` — ${extra}` : ''}`)
}
console.log('\n=== Checkpoint 迁移回滚时序核验 ===')
line('场景 A 提交前失败', A.checks.every((c) => c.pass), `${A.checks.filter((c) => c.pass).length}/${A.checks.length} 断言通过`)
line('场景 B 部分提交后失败', B.checks.every((c) => c.pass), `${B.checks.filter((c) => c.pass).length}/${B.checks.length} 断言通过`)
line('场景 C 成功对照', C.checks.every((c) => c.pass), `${C.checks.filter((c) => c.pass).length}/${C.checks.length} 断言通过`)
for (const row of matrixRows) {
  line(`参数矩阵 ${row.label}`, row.checks.every((c) => c.pass), `${row.checks.filter((c) => c.pass).length}/${row.checks.length}`)
}
line('哈希链 / 历史不可覆盖', chain.ok && integrityChecks.every((c) => c.pass), `${ledger.entries.length} 条记录`)
console.log(`\n断言合计 ${passed}/${allChecks.length} 通过`)
console.log(`产物: verification/run-ledger.jsonl`)
console.log(`      verification/rollback-verification-report.json`)
console.log(`      verification/rollback-verification-report.md`)

if (failedCount > 0 || !chain.ok) {
  console.error('\n核验存在失败项，请查看报告。')
  process.exitCode = 1
} else {
  console.log('\n全部时序核验通过：拓扑可回到提交前版本；源检查点引用受保护；部分确认分片标记孤立待清理；容量与历史记录符合预期。')
}
