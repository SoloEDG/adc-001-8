import { seedShards, type Shard } from './domain'

/* =========================================================================
 * Checkpoint Transfer Lab — deterministic migration / commit / rollback engine
 *
 * 时序模型（两种失败时序）:
 *   pre-commit      提交前失败：冻结 -> 写入临时分片 -> 开启提交事务时失败，
 *                   没有任何分片进入 confirmed，拓扑指针从未切换。
 *   partial-commit  部分提交后失败：提交阶段逐分片确认，S0、S1 已 durable
 *                   （confirmed），确认 S2 时失败；拓扑指针仍停留在源版本。
 *
 * 回滚语义:
 *   - 只处置本次运行 (runId) 创建的目标侧产物 (TargetArtifact)；
 *   - 源检查点 (SourceArtifact) 受训练任务引用保护，回滚永不删除；
 *   - staged 临时产物 -> discarded（撤销）；
 *   - confirmed 已确认产物 -> orphaned-pending（孤立待清理，绝不是已恢复）；
 *   - 生效拓扑指针恢复为源拓扑版本；容量同时给出提交态 / 物理含孤立两种统计。
 * ========================================================================= */

export type Mode = 'partitioned' | 'replicated'
export interface MigrationParams {
  nodeCount: number
  mode: Mode
}

export type TimingChoice = 'success' | 'pre-commit' | 'partial-commit'
export type RunPhase = 'running' | 'failed' | 'rolled-back' | 'succeeded'
export type ArtifactState =
  | 'staged'
  | 'confirmed'
  | 'active'
  | 'orphaned-pending'
  | 'discarded'
  | 'cleaned'

export type FailureStageCode = 'commit-prepare' | 'commit-confirm'
export type PipelineStage = 0 | 1 | 2 | 3 // 冻结 / 写入临时分片 / 提交目标拓扑 / 恢复校验

export const SOURCE_NODE_COUNT = 4
export const NODE_CAPACITY_GB = 96
export const REPLICATED_CAPACITY_GB = 384
export const CHECKPOINT_ID = 'checkpoint-48200'
export const GLOBAL_STEP = 48200
export const TRAINING_TASK_ID = 'task-decoder-v4-18b'
export const TRAINING_TASK_NAME = 'decoder-v4 / 18B'

export const DEFAULT_PARAMS: MigrationParams = { nodeCount: 4, mode: 'partitioned' }

/* ----------------------------- 确定性摘要 ----------------------------- */

/** cyrb53 —— 同步、确定性的 53bit 哈希，用于布局/记录指纹。 */
export function cyrb53Hex(input: string, seed = 0): string {
  let h1 = 0xdeadbeef ^ seed
  let h2 = 0x41c6ce57 ^ seed
  for (let i = 0; i < input.length; i += 1) {
    const ch = input.charCodeAt(i)
    h1 = Math.imul(h1 ^ ch, 2654435761)
    h2 = Math.imul(h2 ^ ch, 1597334677)
  }
  h1 = Math.imul(h1 ^ (h1 >>> 16), 2246822507) ^ Math.imul(h2 ^ (h2 >>> 13), 3266489909)
  h2 = Math.imul(h2 ^ (h2 >>> 16), 2246822507) ^ Math.imul(h1 ^ (h1 >>> 13), 3266489909)
  const value = 4294967296 * (2097151 & h2) + (h1 >>> 0)
  return value.toString(16).padStart(13, '0')
}

export function fnv1aHex(input: string): string {
  let h = 0x811c9dc5
  for (let i = 0; i < input.length; i += 1) {
    h ^= input.charCodeAt(i)
    h = Math.imul(h, 0x01000193)
  }
  return (h >>> 0).toString(16).padStart(8, '0')
}

/** 键排序的稳定 JSON，保证同一份记录在任何运行中哈希一致。 */
export function stableStringify(value: unknown): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value ?? null)
  if (Array.isArray(value)) return `[${value.map(stableStringify).join(',')}]`
  const record = value as Record<string, unknown>
  const keys = Object.keys(record).sort()
  return `{${keys.map((key) => `${JSON.stringify(key)}:${stableStringify(record[key])}`).join(',')}}`
}

/* ----------------------------- 检查点摘要 ----------------------------- */

export interface CheckpointSummary {
  checkpointId: string
  step: number
  shardIds: string[]
  tensorBytes: number
  optimizerBytes: number
  totalBytes: number
  digest: string
  crc: string
}

function buildCheckpointSummary(): CheckpointSummary {
  const tensorBytes = seedShards.reduce((sum, s) => sum + s.bytes, 0)
  const optimizerBytes = seedShards.reduce((sum, s) => sum + s.optimizerBytes, 0)
  const digestInput = seedShards.map((s) => `${s.id}:${s.tensorHash}:${s.bytes}:${s.optimizerBytes}`).join('|')
  return {
    checkpointId: CHECKPOINT_ID,
    step: GLOBAL_STEP,
    shardIds: seedShards.map((s) => s.id),
    tensorBytes,
    optimizerBytes,
    totalBytes: tensorBytes + optimizerBytes,
    digest: `CKPT-${cyrb53Hex(digestInput).slice(0, 10).toUpperCase()}`,
    crc: `CRC32-${fnv1aHex(digestInput).toUpperCase()}`,
  }
}

export const checkpointSummary: CheckpointSummary = buildCheckpointSummary()

export function shardOf(id: string): Shard {
  const shard = seedShards.find((item) => item.id === id)
  if (!shard) throw new Error(`unknown shard ${id}`)
  return shard
}

export function shardTotalBytes(id: string): number {
  const shard = shardOf(id)
  return shard.bytes + shard.optimizerBytes
}

/* ----------------------------- 拓扑版本 ----------------------------- */

export interface TopoNode {
  id: string
  capacity: number
  shardIds: string[]
}

export interface TopologyVersion {
  versionId: string
  role: 'source' | 'target'
  revision: number
  params: MigrationParams
  nodeCount: number
  mode: Mode
  nodes: TopoNode[]
  layoutDigest: string
  signature: string
}

export function topologySignature(params: MigrationParams): string {
  return `nodes=${params.nodeCount};mode=${params.mode}`
}

export function buildTopology(params: MigrationParams, role: 'source' | 'target', revision = 1): TopologyVersion {
  const capacity = params.mode === 'replicated' ? REPLICATED_CAPACITY_GB : NODE_CAPACITY_GB
  const nodes: TopoNode[] = Array.from({ length: params.nodeCount }, (_, index) => ({
    id: `worker-${String(index + 1).padStart(2, '0')}`,
    capacity,
    shardIds: [] as string[],
  }))

  if (params.mode === 'partitioned') {
    seedShards.forEach((shard, index) => {
      nodes[index % params.nodeCount].shardIds.push(shard.id)
    })
  } else {
    nodes.forEach((node) => node.shardIds.push(...seedShards.map((shard) => shard.id)))
  }

  const layout = nodes.map((node) => `${node.id}[${node.shardIds.join('.') || 'empty'}]`).join('|')
  const layoutDigest = cyrb53Hex(layout)
  const modeCode = params.mode === 'partitioned' ? 'P' : 'R'
  const versionId = `TOPO-${role === 'source' ? 'SRC' : 'TGT'}-${params.nodeCount}${modeCode}-${layoutDigest
    .slice(0, 6)
    .toUpperCase()}`

  return {
    versionId,
    role,
    revision,
    params: { ...params },
    nodeCount: params.nodeCount,
    mode: params.mode,
    nodes: nodes.map((node) => ({ ...node, shardIds: [...node.shardIds] })),
    layoutDigest,
    signature: topologySignature(params),
  }
}

/** 提交前的源拓扑：训练任务当前运行的 4 节点参数分片布局（固定基线）。 */
export const SOURCE_TOPOLOGY: TopologyVersion = buildTopology(DEFAULT_PARAMS, 'source')

/* ----------------------------- 训练任务引用 ----------------------------- */

export type TaskStatus = 'running' | 'frozen' | 'resumed'

export interface TrainingTask {
  taskId: string
  name: string
  step: number
  checkpointId: string
  status: TaskStatus
}

export const trainingTaskSeed: TrainingTask = {
  taskId: TRAINING_TASK_ID,
  name: TRAINING_TASK_NAME,
  step: GLOBAL_STEP,
  checkpointId: CHECKPOINT_ID,
  status: 'running',
}

export interface ShardReference {
  shardId: string
  checkpointId: string
  refCount: number
  referencedBy: string[]
}

/**
 * 源检查点引用图：checkpoint-48200 被训练任务 decoder-v4/18B 引用，
 * 其下 6 个源分片 refCount 均为 1。冻结训练步不会解除引用。
 */
export function buildSourceReferences(task: TrainingTask = trainingTaskSeed): ShardReference[] {
  return checkpointSummary.shardIds.map((shardId) => ({
    shardId,
    checkpointId: task.checkpointId,
    refCount: task.checkpointId === CHECKPOINT_ID ? 1 : 0,
    referencedBy: task.checkpointId === CHECKPOINT_ID ? [task.taskId] : [],
  }))
}

/* ----------------------------- 容量统计 ----------------------------- */

export interface NodeCapacityStat {
  nodeId: string
  capacity: number
  /** 生效拓扑声明布局占用（tensor+optimizer, GB）。 */
  committedBytes: number
  /** 仍在临时区的目标产物。 */
  stagedBytes: number
  /** 已确认但拓扑指针尚未切换的目标产物。 */
  confirmedBytes: number
  /** 回滚后遗留的孤立待清理产物。 */
  orphanBytes: number
  /** 物理实际占用 = committed + staged + confirmed + orphan。 */
  physicalBytes: number
  committedUtilization: number
  physicalUtilization: number
  committedOverCapacity: boolean
  physicalOverCapacity: boolean
}

export interface CapacityStats {
  nodes: NodeCapacityStat[]
  totalCapacity: number
  committedBytes: number
  stagedBytes: number
  confirmedBytes: number
  orphanBytes: number
  physicalBytes: number
  /** 拓扑声明布局本身是否所有节点都不超容量。 */
  placementFeasible: boolean
  committedOverloadNodes: string[]
  physicalOverloadNodes: string[]
}

export interface CapacityArtifacts {
  state: ArtifactState
  nodeId: string
  bytes: number
  optimizerBytes: number
}

export function computeCapacity(
  active: TopologyVersion,
  opts: { artifacts?: CapacityArtifacts[]; extraTopologies?: TopologyVersion[] } = {},
): CapacityStats {
  const capacityMap = new Map<string, number>()
  ;[active, ...(opts.extraTopologies ?? [])].forEach((topo) => {
    topo.nodes.forEach((node) => capacityMap.set(node.id, node.capacity))
  })

  const stats = new Map<string, NodeCapacityStat>()
  const ensure = (nodeId: string): NodeCapacityStat => {
    let stat = stats.get(nodeId)
    if (!stat) {
      const capacity = capacityMap.get(nodeId) ?? NODE_CAPACITY_GB
      stat = {
        nodeId,
        capacity,
        committedBytes: 0,
        stagedBytes: 0,
        confirmedBytes: 0,
        orphanBytes: 0,
        physicalBytes: 0,
        committedUtilization: 0,
        physicalUtilization: 0,
        committedOverCapacity: false,
        physicalOverCapacity: false,
      }
      stats.set(nodeId, stat)
    }
    return stat
  }

  active.nodes.forEach((node) => {
    const stat = ensure(node.id)
    node.shardIds.forEach((shardId) => {
      stat.committedBytes += shardTotalBytes(shardId)
    })
  })

  ;(opts.artifacts ?? []).forEach((artifact) => {
    const stat = ensure(artifact.nodeId)
    const bytes = artifact.bytes + artifact.optimizerBytes
    if (artifact.state === 'staged') stat.stagedBytes += bytes
    else if (artifact.state === 'confirmed') stat.confirmedBytes += bytes
    else if (artifact.state === 'orphaned-pending') stat.orphanBytes += bytes
    // active 已由生效拓扑布局表达；discarded / cleaned 不再占空间。
  })

  const nodes = [...stats.values()]
    .map((stat) => {
      stat.physicalBytes = stat.committedBytes + stat.stagedBytes + stat.confirmedBytes + stat.orphanBytes
      stat.committedUtilization = stat.capacity ? stat.committedBytes / stat.capacity : 0
      stat.physicalUtilization = stat.capacity ? stat.physicalBytes / stat.capacity : 0
      stat.committedOverCapacity = stat.committedBytes > stat.capacity
      stat.physicalOverCapacity = stat.physicalBytes > stat.capacity
      return stat
    })
    .sort((a, b) => a.nodeId.localeCompare(b.nodeId))

  const sum = (key: 'committedBytes' | 'stagedBytes' | 'confirmedBytes' | 'orphanBytes' | 'physicalBytes' | 'capacity') =>
    nodes.reduce((total, node) => total + node[key], 0)

  return {
    nodes,
    totalCapacity: sum('capacity'),
    committedBytes: sum('committedBytes'),
    stagedBytes: sum('stagedBytes'),
    confirmedBytes: sum('confirmedBytes'),
    orphanBytes: sum('orphanBytes'),
    physicalBytes: sum('physicalBytes'),
    placementFeasible: nodes.every((node) => !node.committedOverCapacity),
    committedOverloadNodes: nodes.filter((node) => node.committedOverCapacity).map((node) => node.nodeId),
    physicalOverloadNodes: nodes.filter((node) => node.physicalOverCapacity).map((node) => node.nodeId),
  }
}

/* ----------------------------- 运行状态机 ----------------------------- */

export interface StageEvent {
  seq: number
  at: string
  stage: PipelineStage | 'rollback' | 'system' | 'cleanup' | 'reference'
  level: 'info' | 'ok' | 'warn' | 'error'
  message: string
}

export interface SourceArtifact {
  key: string
  shardId: string
  nodeId: string
  bytes: number
  optimizerBytes: number
  tensorHash: string
  state: 'source-live' | 'deleted'
}

export interface TargetArtifact {
  key: string
  runId: string
  shardId: string
  nodeId: string
  bytes: number
  optimizerBytes: number
  tensorHash: string
  state: ArtifactState
}

interface PlannedStep {
  id: string
  stage: PipelineStage
  kind: 'freeze' | 'stage' | 'commit-begin' | 'confirm' | 'fail-pre' | 'switch' | 'verify'
  label: string
  shardId?: string
}

export interface FailureInfo {
  timing: Exclude<TimingChoice, 'success'>
  stageCode: FailureStageCode
  stageLabel: string
  reason: string
  at: string
  confirmedShards: string[]
}

export interface RollbackDisposition {
  key: string
  shardId: string
  nodeId: string
  kind: 'discard-staged' | 'mark-orphaned'
  fromState: ArtifactState
  toState: ArtifactState
  bytes: number
  optimizerBytes: number
}

export interface RollbackInvariants {
  topologyRestored: boolean
  sourceReferencesPreserved: boolean
  sourceArtifactsIntact: boolean
  confirmedMarkedOrphaned: boolean
  orphansNotMarkedRestored: boolean
  noTargetActiveAfterRollback: boolean
  rollbackScopedToRun: boolean
}

export interface RollbackResult {
  rollbackId: string
  runId: string
  at: string
  restoredTopologyVersionId: string
  activeTopologyVersionIdAfter: string
  sourceCheckpointId: string
  preservedSourceShards: ShardReference[]
  dispositions: RollbackDisposition[]
  orphanedShardIds: string[]
  discardedShardIds: string[]
  orphanArtifactKeys: string[]
  capacityAtRollback: CapacityStats
  conclusion: string
  invariants: RollbackInvariants
}

export interface CleanupResult {
  at: string
  cleanedKeys: string[]
  capacityAfterCleanup: CapacityStats
}

export interface LiveRun {
  runId: string
  recordId: string
  seq: number
  startedAt: string
  params: MigrationParams
  timing: TimingChoice
  checkpoint: CheckpointSummary
  sourceTopology: TopologyVersion
  targetTopology: TopologyVersion
  task: TrainingTask
  phase: RunPhase
  cursor: number
  plan: PlannedStep[]
  events: StageEvent[]
  sourceShards: SourceArtifact[]
  artifacts: TargetArtifact[]
  confirmedShards: string[]
  stagedShards: string[]
  activeTopologyVersionId: string
  failure?: FailureInfo
  rollback?: RollbackResult
  cleanup?: CleanupResult
  resumedAt?: string
}

function buildPlan(timing: TimingChoice): PlannedStep[] {
  const plan: PlannedStep[] = [
    { id: 'freeze', stage: 0, kind: 'freeze', label: '冻结训练步 48,200（引用保留）' },
    { id: 'stage', stage: 1, kind: 'stage', label: '写入临时分片并校验 tensor 摘要' },
    { id: 'commit-begin', stage: 2, kind: 'commit-begin', label: '开启提交事务 / 登记目标拓扑版本' },
  ]

  if (timing === 'pre-commit') {
    plan.push({
      id: 'fail-pre',
      stage: 2,
      kind: 'fail-pre',
      label: '提交前失败：拓扑版本登记阶段故障',
    })
    return plan
  }

  seedShards.forEach((shard) => {
    plan.push({ id: `confirm-${shard.id}`, stage: 2, kind: 'confirm', shardId: shard.id, label: `逐分片确认目标副本 ${shard.id}` })
  })
  plan.push(
    { id: 'switch', stage: 2, kind: 'switch', label: '原子切换生效拓扑到目标版本' },
    { id: 'verify', stage: 3, kind: 'verify', label: '恢复训练并逐项校验摘要' },
  )
  return plan
}

function expandSourceArtifacts(topology: TopologyVersion): SourceArtifact[] {
  const artifacts: SourceArtifact[] = []
  topology.nodes.forEach((node) => {
    node.shardIds.forEach((shardId) => {
      const shard = shardOf(shardId)
      artifacts.push({
        key: `SRC#${shardId}@${node.id}`,
        shardId,
        nodeId: node.id,
        bytes: shard.bytes,
        optimizerBytes: shard.optimizerBytes,
        tensorHash: shard.tensorHash,
        state: 'source-live',
      })
    })
  })
  return artifacts
}

function expandTargetArtifacts(runId: string, topology: TopologyVersion): TargetArtifact[] {
  const artifacts: TargetArtifact[] = []
  topology.nodes.forEach((node) => {
    node.shardIds.forEach((shardId) => {
      const shard = shardOf(shardId)
      artifacts.push({
        key: `${runId}#${shardId}@${node.id}`,
        runId,
        shardId,
        nodeId: node.id,
        bytes: shard.bytes,
        optimizerBytes: shard.optimizerBytes,
        tensorHash: shard.tensorHash,
        state: 'staged',
      })
    })
  })
  return artifacts
}

function pushEvent(draft: LiveRun, event: Omit<StageEvent, 'seq'>): void {
  draft.events.push({ ...event, seq: draft.events.length + 1 })
}

export function runDisplayId(seq: number): string {
  return `run-${String(248 + seq).padStart(4, '0')}`
}

export function startRun(
  params: MigrationParams,
  timing: TimingChoice,
  seq: number,
  clock: string,
): LiveRun {
  const runId = runDisplayId(seq)
  const sourceTopology = SOURCE_TOPOLOGY
  const targetTopology = buildTopology(params, 'target', seq)
  const run: LiveRun = {
    runId,
    recordId: `MR-${String(seq).padStart(4, '0')}`,
    seq,
    startedAt: clock,
    params: { ...params },
    timing,
    checkpoint: checkpointSummary,
    sourceTopology,
    targetTopology,
    task: { ...trainingTaskSeed, status: 'running' },
    phase: 'running',
    cursor: 0,
    plan: buildPlan(timing),
    events: [],
    sourceShards: expandSourceArtifacts(sourceTopology),
    artifacts: [],
    confirmedShards: [],
    stagedShards: [],
    activeTopologyVersionId: sourceTopology.versionId,
  }
  const timingLabel =
    timing === 'success' ? '完整提交' : timing === 'pre-commit' ? '提交前失败时序' : '部分提交后失败时序'
  pushEvent(run, {
    at: clock,
    stage: 'system',
    level: 'info',
    message: `迁移运行 ${run.recordId}（${runId}）开始 · ${timingLabel} · 参数 ${topologySignature(params)}`,
  })
  pushEvent(run, {
    at: clock,
    stage: 'system',
    level: 'info',
    message: `源拓扑版本 ${sourceTopology.versionId}（${sourceTopology.nodeCount} 节点 / ${sourceTopology.mode}，布局指纹 ${sourceTopology.layoutDigest.slice(0, 12)}）`,
  })
  pushEvent(run, {
    at: clock,
    stage: 'system',
    level: 'info',
    message: `目标拓扑版本 ${targetTopology.versionId}（${targetTopology.nodeCount} 节点 / ${targetTopology.mode}，布局指纹 ${targetTopology.layoutDigest.slice(0, 12)}）· 输入 ${checkpointSummary.checkpointId} step ${checkpointSummary.step} / ${checkpointSummary.shardIds.length} 分片 / ${checkpointSummary.totalBytes} GB / ${checkpointSummary.digest}`,
  })
  return run
}

/** 推进一个计划步骤；失败注入在对应步骤内落地。纯函数：返回新状态。 */
export function advanceRun(previous: LiveRun, at?: string): LiveRun {
  if (previous.phase !== 'running' || previous.cursor >= previous.plan.length) return previous
  const draft: LiveRun = structuredClone(previous)
  const step = draft.plan[draft.cursor]
  const clock = at ?? `t+${String(draft.events.length).padStart(2, '0')}s`
  draft.cursor += 1

  const fail = (info: Omit<FailureInfo, 'at' | 'confirmedShards'>, message: string): LiveRun => {
    draft.failure = { ...info, at: clock, confirmedShards: [...draft.confirmedShards] }
    draft.phase = 'failed'
    pushEvent(draft, { at: clock, stage: 2, level: 'error', message })
    return draft
  }

  switch (step.kind) {
    case 'freeze': {
      draft.task.status = 'frozen'
      pushEvent(draft, {
        at: clock,
        stage: 0,
        level: 'ok',
        message: `训练任务 ${draft.task.name} 已冻结于 step ${draft.task.step}；仍引用 ${draft.checkpoint.checkpointId}（refCount=1，引用不解除）`,
      })
      break
    }
    case 'stage': {
      draft.artifacts = expandTargetArtifacts(draft.runId, draft.targetTopology)
      draft.stagedShards = [...draft.checkpoint.shardIds]
      const replicaCount = draft.artifacts.length
      pushEvent(draft, {
        at: clock,
        stage: 1,
        level: 'ok',
        message: `已写入 ${draft.checkpoint.shardIds.length} 个逻辑分片 / ${replicaCount} 个目标副本到临时区，tensor 摘要与 ${draft.checkpoint.digest} 校验通过（${draft.checkpoint.totalBytes} GB）`,
      })
      break
    }
    case 'commit-begin': {
      pushEvent(draft, {
        at: clock,
        stage: 2,
        level: 'info',
        message: `提交事务开启：目标版本 ${draft.targetTopology.versionId} 登记中；生效拓扑指针仍为 ${draft.activeTopologyVersionId}；已确认分片 ${draft.confirmedShards.length}`,
      })
      break
    }
    case 'fail-pre': {
      return fail(
        {
          timing: 'pre-commit',
          stageCode: 'commit-prepare',
          stageLabel: '提交前失败（提交事务/版本登记阶段）',
          reason: `提交协调器在登记目标拓扑版本 ${draft.targetTopology.versionId} 时不可用（故障注入），任何分片均未进入 confirmed`,
        },
        `✗ 提交前失败：${draft.targetTopology.versionId} 登记失败，失败阶段 commit-prepare；已确认分片 []`,
      )
    }
    case 'confirm': {
      const shardId = step.shardId as string
      if (draft.timing === 'partial-commit' && shardId === 'S2') {
        const inFlight = draft.artifacts.filter((artifact) => artifact.shardId === 'S2')
        const host = inFlight[0]?.nodeId ?? 'worker-03'
        return fail(
          {
            timing: 'partial-commit',
            stageCode: 'commit-confirm',
            stageLabel: '部分提交后失败（分片确认阶段）',
            reason: `确认 ${shardId} 时目标节点 ${host} 的写入确认响应超时；S0、S1 已 durable 确认，拓扑切换尚未发生`,
          },
          `✗ 部分提交失败：${shardId} 确认超时（${host}），失败阶段 commit-confirm；已确认分片 [${draft.confirmedShards.join(', ')}]`,
        )
      }
      const replicas = draft.artifacts.filter((artifact) => artifact.shardId === shardId)
      replicas.forEach((artifact) => {
        artifact.state = 'confirmed'
      })
      draft.confirmedShards.push(shardId)
      const hosts = [...new Set(replicas.map((artifact) => artifact.nodeId))].join(', ')
      pushEvent(draft, {
        at: clock,
        stage: 2,
        level: 'ok',
        message: `分片 ${shardId} 已确认：${replicas.length} 个副本 @ ${hosts}，摘要 ${shardOf(shardId).tensorHash} 一致；累计确认 [${draft.confirmedShards.join(', ')}]`,
      })
      break
    }
    case 'switch': {
      draft.activeTopologyVersionId = draft.targetTopology.versionId
      draft.artifacts.forEach((artifact) => {
        artifact.state = 'active'
      })
      pushEvent(draft, {
        at: clock,
        stage: 2,
        level: 'ok',
        message: `提交点到达：生效拓扑指针原子切换 ${draft.sourceTopology.versionId} → ${draft.targetTopology.versionId}`,
      })
      break
    }
    case 'verify': {
      const allMatch = draft.artifacts.every((artifact) => artifact.tensorHash === shardOf(artifact.shardId).tensorHash)
      if (!allMatch) throw new Error('digest mismatch during verify')
      draft.task.status = 'resumed'
      draft.phase = 'succeeded'
      pushEvent(draft, {
        at: clock,
        stage: 3,
        level: 'ok',
        message: `恢复校验通过：${draft.checkpoint.shardIds.length} 个分片 tensor/optimizer 摘要一致，global step ${draft.checkpoint.step}；训练任务 ${draft.task.name} 已恢复`,
      })
      pushEvent(draft, {
        at: clock,
        stage: 'system',
        level: 'ok',
        message: `迁移完成：目标拓扑 ${draft.targetTopology.versionId} 已生效，运行记录 ${draft.recordId} 定稿`,
      })
      break
    }
  }

  return draft
}

/**
 * 回滚：仅撤销本次 runId 创建的目标产物。
 *  - staged   -> discarded（临时产物撤销）
 *  - confirmed -> orphaned-pending（孤立待清理，禁止记为已恢复）
 *  - 源检查点只做引用核验，不产生任何删除动作。
 */
export function rollbackRun(previous: LiveRun, at?: string): LiveRun {
  if (previous.phase !== 'failed' || !previous.failure) return previous
  const draft: LiveRun = structuredClone(previous)
  const clock = at ?? `rollback+${draft.events.length}`
  const rollbackId = `RB-${String(draft.seq).padStart(4, '0')}`

  pushEvent(draft, {
    at: clock,
    stage: 'rollback',
    level: 'warn',
    message: `执行回滚 ${rollbackId}：范围仅限本次运行 ${draft.runId} 创建的目标分片；源检查点受训练任务引用保护`,
  })

  const dispositions: RollbackDisposition[] = []
  draft.artifacts.forEach((artifact) => {
    if (artifact.state === 'staged') {
      const fromState = artifact.state
      artifact.state = 'discarded'
      dispositions.push({
        key: artifact.key,
        shardId: artifact.shardId,
        nodeId: artifact.nodeId,
        kind: 'discard-staged',
        fromState,
        toState: 'discarded',
        bytes: artifact.bytes,
        optimizerBytes: artifact.optimizerBytes,
      })
    } else if (artifact.state === 'confirmed') {
      const fromState = artifact.state
      artifact.state = 'orphaned-pending'
      dispositions.push({
        key: artifact.key,
        shardId: artifact.shardId,
        nodeId: artifact.nodeId,
        kind: 'mark-orphaned',
        fromState,
        toState: 'orphaned-pending',
        bytes: artifact.bytes,
        optimizerBytes: artifact.optimizerBytes,
      })
    }
  })

  // 拓扑指针回到提交前源版本（源拓扑对象本身不可变）。
  draft.activeTopologyVersionId = draft.sourceTopology.versionId

  const preservedSourceShards = buildSourceReferences(draft.task)
  const orphanKeys = dispositions.filter((d) => d.kind === 'mark-orphaned').map((d) => d.key)
  const orphanedShardIds = [...new Set(dispositions.filter((d) => d.kind === 'mark-orphaned').map((d) => d.shardId))].sort()
  const discardedShardIds = [...new Set(dispositions.filter((d) => d.kind === 'discard-staged').map((d) => d.shardId))].sort()

  const capacityAtRollback = computeCapacity(draft.sourceTopology, {
    artifacts: draft.artifacts,
    extraTopologies: [draft.targetTopology],
  })

  const sourceIntact =
    draft.sourceShards.length === expandSourceArtifacts(draft.sourceTopology).length &&
    draft.sourceShards.every((s) => s.state === 'source-live' && shardOf(s.shardId).tensorHash === s.tensorHash)

  const invariants: RollbackInvariants = {
    topologyRestored: draft.activeTopologyVersionId === draft.sourceTopology.versionId,
    sourceReferencesPreserved: preservedSourceShards.every((ref) => ref.refCount > 0 && ref.referencedBy.includes(draft.task.taskId)),
    sourceArtifactsIntact: sourceIntact,
    confirmedMarkedOrphaned: draft.artifacts
      .filter((a) => a.runId === draft.runId && draft.failure?.confirmedShards.includes(a.shardId))
      .every((a) => a.state === 'orphaned-pending'),
    orphansNotMarkedRestored: draft.artifacts.every((a) => !(a.state === 'active')),
    noTargetActiveAfterRollback: draft.artifacts.every((a) => a.state !== 'active'),
    rollbackScopedToRun: draft.artifacts.every((a) => a.runId === draft.runId),
  }

  const orphanGB = capacityAtRollback.orphanBytes
  let conclusion: string
  if (orphanedShardIds.length > 0) {
    conclusion =
      `回滚完成：生效拓扑已恢复为提交前版本 ${draft.sourceTopology.versionId}。` +
      `源检查点 ${draft.checkpoint.checkpointId} 的 ${preservedSourceShards.length} 个源分片仍被训练任务 ${draft.task.taskId} 引用，全部保留未删除。` +
      `本次已确认的 ${orphanedShardIds.join('、')}（${orphanKeys.length} 个目标副本，${orphanGB} GB）未被记为恢复，已标记为「孤立待清理」；` +
      `临时分片 ${discardedShardIds.join('、') || '无'} 已撤销。` +
      `容量统计：提交态 ${capacityAtRollback.committedBytes} GB（源拓扑基线），含孤立物理占用 ${capacityAtRollback.physicalBytes} GB。恢复结论：可基于源拓扑与源检查点恢复训练，孤立分片待 GC 清理。`
  } else {
    conclusion =
      `回滚完成：生效拓扑已恢复为提交前版本 ${draft.sourceTopology.versionId}。` +
      `提交前失败时序下没有已确认目标分片；本次迁移写入的临时目标分片 ${discardedShardIds.join('、') || '无'} 已全部撤销。` +
      `源检查点 ${draft.checkpoint.checkpointId} 的 ${preservedSourceShards.length} 个源分片仍被训练任务 ${draft.task.taskId} 引用，全部保留。` +
      `容量统计回到提交前基线：提交态 ${capacityAtRollback.committedBytes} GB / 物理 ${capacityAtRollback.physicalBytes} GB。恢复结论：源拓扑即当前可用拓扑，可直接恢复训练。`
  }

  draft.rollback = {
    rollbackId,
    runId: draft.runId,
    at: clock,
    restoredTopologyVersionId: draft.sourceTopology.versionId,
    activeTopologyVersionIdAfter: draft.activeTopologyVersionId,
    sourceCheckpointId: draft.checkpoint.checkpointId,
    preservedSourceShards,
    dispositions,
    orphanedShardIds,
    discardedShardIds,
    orphanArtifactKeys: orphanKeys,
    capacityAtRollback,
    conclusion,
    invariants,
  }
  draft.phase = 'rolled-back'

  pushEvent(draft, {
    at: clock,
    stage: 'rollback',
    level: 'ok',
    message: `拓扑已恢复 → ${draft.sourceTopology.versionId}；源引用保护核验 ${preservedSourceShards.length}/${preservedSourceShards.length}；撤销临时产物 ${dispositions.filter((d) => d.kind === 'discard-staged').length} 个`,
  })
  if (orphanKeys.length > 0) {
    pushEvent(draft, {
      at: clock,
      stage: 'rollback',
      level: 'warn',
      message: `已确认分片 ${orphanedShardIds.join('、')} 的 ${orphanKeys.length} 个目标副本标记为 orphaned-pending（孤立待清理，${orphanGB} GB），状态不是「已恢复」`,
    })
  }
  pushEvent(draft, { at: clock, stage: 'rollback', level: 'ok', message: conclusion })

  return draft
}

/** 清理回滚遗留的孤立目标分片，释放物理容量；不改动回滚时刻的记录快照。 */
export function cleanupOrphans(previous: LiveRun, at?: string): LiveRun {
  if (previous.phase !== 'rolled-back' || !previous.rollback) return previous
  const draft: LiveRun = structuredClone(previous)
  const clock = at ?? `cleanup+${draft.events.length}`
  const cleanedKeys: string[] = []
  draft.artifacts.forEach((artifact) => {
    if (artifact.state === 'orphaned-pending') {
      artifact.state = 'cleaned'
      cleanedKeys.push(artifact.key)
    }
  })
  const capacityAfterCleanup = computeCapacity(draft.sourceTopology, {
    artifacts: draft.artifacts,
    extraTopologies: [draft.targetTopology],
  })
  draft.cleanup = { at: clock, cleanedKeys, capacityAfterCleanup }
  pushEvent(draft, {
    at: clock,
    stage: 'cleanup',
    level: 'ok',
    message: `孤立清理完成：${cleanedKeys.length} 个副本（${previous.rollback.orphanedShardIds.join('、')}）已回收；物理占用回落至 ${capacityAfterCleanup.physicalBytes} GB`,
  })
  return draft
}

/** 回滚后基于仍受引用的源检查点恢复训练。 */
export function resumeFromSource(previous: LiveRun, at?: string): LiveRun {
  if (previous.phase !== 'rolled-back' || !previous.rollback) return previous
  const draft: LiveRun = structuredClone(previous)
  const clock = at ?? `resume+${draft.events.length}`
  draft.task.status = 'resumed'
  draft.resumedAt = clock
  pushEvent(draft, {
    at: clock,
    stage: 'reference',
    level: 'ok',
    message: `训练任务 ${draft.task.name} 基于源检查点 ${draft.checkpoint.checkpointId}（${draft.sourceTopology.versionId}）恢复，step ${draft.task.step}`,
  })
  return draft
}

/** 人工重新校验源摘要（不改变状态，仅追加核验事件）。 */
export function recheckSource(previous: LiveRun, at?: string): LiveRun {
  const draft: LiveRun = structuredClone(previous)
  const clock = at ?? `recheck+${draft.events.length}`
  const matched = draft.sourceShards.every((s) => s.state === 'source-live' && s.tensorHash === shardOf(s.shardId).tensorHash)
  pushEvent(draft, {
    at: clock,
    stage: 'reference',
    level: matched ? 'ok' : 'error',
    message: `重新校验源检查点：${draft.sourceShards.length} 个源副本摘要 ${matched ? '全部一致' : '存在异常'}；引用任务 ${draft.task.taskId}`,
  })
  return draft
}

/** 当前实时容量（含本次运行产物状态），供 UI 即时刷新。 */
export function liveCapacity(run: LiveRun): CapacityStats {
  return computeCapacity(run.sourceTopology, {
    artifacts: run.artifacts,
    extraTopologies: [run.targetTopology],
  })
}

/* ----------------------------- 阶段视图 ----------------------------- */

export type StageView = 'done' | 'current' | 'failed' | 'rolledback' | 'pending'

export function stageViews(run: LiveRun): StageView[] {
  const failedStage: PipelineStage | null = run.failure
    ? run.failure.stageCode === 'commit-prepare'
      ? 2
      : 2
    : null
  return [0, 1, 2, 3].map((stage) => {
    const steps = run.plan
      .map((step, index) => ({ step, index }))
      .filter((entry) => entry.step.stage === stage)
    const executedCount = steps.filter((entry) => entry.index < run.cursor).length
    if (run.phase === 'succeeded') return 'done'
    if (failedStage === stage && run.phase === 'failed') return 'failed'
    if (failedStage === stage && run.phase === 'rolled-back') return 'rolledback'
    if (executedCount === steps.length && steps.length > 0) return 'done'
    if (executedCount > 0) return 'current'
    if (stage === 0 && run.cursor === 0 && run.phase === 'running') return 'current'
    return 'pending'
  }) as StageView[]
}

/** 单个逻辑分片在目标侧的副本聚合视图。 */
export interface ShardTargetView {
  shardId: string
  totalReplicas: number
  stateCounts: Partial<Record<ArtifactState, number>>
  hostNodes: string[]
  /** 该分片所有副本的主导状态（用于表格徽标）。 */
  displayState: ArtifactState | 'none'
}

export function shardTargetView(run: LiveRun | null, shardId: string): ShardTargetView {
  if (!run) {
    return { shardId, totalReplicas: 0, stateCounts: {}, hostNodes: [], displayState: 'none' }
  }
  const replicas = run.artifacts.filter((artifact) => artifact.shardId === shardId)
  const stateCounts: Partial<Record<ArtifactState, number>> = {}
  replicas.forEach((artifact) => {
    stateCounts[artifact.state] = (stateCounts[artifact.state] ?? 0) + 1
  })
  const priority: ArtifactState[] = ['active', 'confirmed', 'staged', 'orphaned-pending', 'discarded', 'cleaned']
  const displayState =
    priority.find((state) => (stateCounts[state] ?? 0) > 0) ?? 'none'
  return {
    shardId,
    totalReplicas: replicas.length,
    stateCounts,
    hostNodes: [...new Set(replicas.map((artifact) => artifact.nodeId))],
    displayState,
  }
}

/* ----------------------------- 运行记录（追加式哈希链） ----------------------------- */

export interface RunRecordDoc {
  recordId: string
  runId: string
  seq: number
  startedAt: string
  finalizedAt: string
  params: MigrationParams
  timing: TimingChoice
  outcome: 'succeeded' | 'failed-pre-commit' | 'failed-partial-commit'
  checkpoint: CheckpointSummary
  sourceTopology: TopologyVersion
  targetTopology: TopologyVersion
  confirmedShards: string[]
  stagedShards: string[]
  failureStageCode: FailureStageCode | null
  failureStageLabel: string | null
  failureReason: string | null
  failureAt: string | null
  rollbackId: string | null
  rollbackConclusion: string | null
  orphanedShardIds: string[] | null
  discardedShardIds: string[] | null
  capacitySummary: {
    sourceCommittedBytes: number
    targetPlannedCommittedBytes: number
    targetPlacementFeasible: boolean
    targetOverloadNodes: string[]
    rollbackCommittedBytes: number
    rollbackOrphanBytes: number
    rollbackPhysicalBytes: number
  }
}

export function buildRunRecord(run: LiveRun, finalizedAt: string): RunRecordDoc {
  const targetCapacity = computeCapacity(run.targetTopology)
  const rollbackCapacity = run.rollback?.capacityAtRollback
  return {
    recordId: run.recordId,
    runId: run.runId,
    seq: run.seq,
    startedAt: run.startedAt,
    finalizedAt,
    params: { ...run.params },
    timing: run.timing,
    outcome:
      run.phase === 'succeeded'
        ? 'succeeded'
        : run.failure?.timing === 'pre-commit'
          ? 'failed-pre-commit'
          : 'failed-partial-commit',
    checkpoint: run.checkpoint,
    sourceTopology: run.sourceTopology,
    targetTopology: run.targetTopology,
    confirmedShards: [...run.confirmedShards],
    stagedShards: [...run.stagedShards],
    failureStageCode: run.failure?.stageCode ?? null,
    failureStageLabel: run.failure?.stageLabel ?? null,
    failureReason: run.failure?.reason ?? null,
    failureAt: run.failure?.at ?? null,
    rollbackId: run.rollback?.rollbackId ?? null,
    rollbackConclusion: run.rollback?.conclusion ?? null,
    orphanedShardIds: run.rollback?.orphanedShardIds ?? null,
    discardedShardIds: run.rollback?.discardedShardIds ?? null,
    capacitySummary: {
      sourceCommittedBytes: computeCapacity(run.sourceTopology).committedBytes,
      targetPlannedCommittedBytes: targetCapacity.committedBytes,
      targetPlacementFeasible: targetCapacity.placementFeasible,
      targetOverloadNodes: targetCapacity.committedOverloadNodes,
      rollbackCommittedBytes: rollbackCapacity?.committedBytes ?? computeCapacity(run.sourceTopology).committedBytes,
      rollbackOrphanBytes: rollbackCapacity?.orphanBytes ?? 0,
      rollbackPhysicalBytes: rollbackCapacity?.physicalBytes ?? computeCapacity(run.sourceTopology).committedBytes,
    },
  }
}

export interface LedgerEntry {
  seq: number
  entryType: 'run.record' | 'run.rollback' | 'orphan.cleaned' | 'task.resumed'
  runId: string
  at: string
  payload: unknown
  prevHash: string
  hash: string
}

export class RunLedger {
  entries: LedgerEntry[] = []

  append(input: { entryType: LedgerEntry['entryType']; runId: string; at: string; payload: unknown }): LedgerEntry {
    const prevHash = this.entries.length ? this.entries[this.entries.length - 1].hash : 'GENESIS'
    const seq = this.entries.length + 1
    const hash = cyrb53Hex(
      stableStringify({ seq, entryType: input.entryType, runId: input.runId, at: input.at, payload: input.payload, prevHash }),
    )
    const entry: LedgerEntry = Object.freeze({ seq, ...input, prevHash, hash }) as LedgerEntry
    this.entries.push(entry)
    return entry
  }

  hydrate(entries: LedgerEntry[]): void {
    this.entries = entries.map((entry) => ({ ...entry }))
  }

  verifyChain(): { ok: boolean; brokenSeq?: number } {
    let prevHash = 'GENESIS'
    for (const entry of this.entries) {
      const expected = cyrb53Hex(
        stableStringify({
          seq: entry.seq,
          entryType: entry.entryType,
          runId: entry.runId,
          at: entry.at,
          payload: entry.payload,
          prevHash,
        }),
      )
      if (entry.hash !== expected || entry.prevHash !== prevHash) return { ok: false, brokenSeq: entry.seq }
      prevHash = entry.hash
    }
    return { ok: true }
  }

  toJSONL(): string {
    return this.entries.map((entry) => JSON.stringify(entry)).join('\n')
  }
}

/** 便于 UI / 脚本读取的状态文案。 */
export function phaseLabel(run: LiveRun | null): string {
  if (!run) return '待执行'
  switch (run.phase) {
    case 'running': {
      const view = stageViews(run)
      const current = view.findIndex((v) => v === 'current')
      const labels = ['冻结训练步', '写入临时分片', '提交目标拓扑', '恢复并校验']
      return current >= 0 ? `执行中 · ${labels[current]}` : '执行中'
    }
    case 'failed':
      return run.failure?.stageCode === 'commit-prepare' ? '提交前失败 · 待回滚' : '部分提交失败 · 待回滚'
    case 'rolled-back':
      if (run.cleanup && run.rollback?.orphanedShardIds.length) return '已回滚源拓扑 · 孤立分片已清理'
      return run.rollback?.orphanedShardIds.length ? '已回滚源拓扑 · 孤立待清理' : '已回滚源拓扑'
    case 'succeeded':
      return '迁移完成 · 目标拓扑生效'
  }
}
