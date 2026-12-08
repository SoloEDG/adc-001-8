import { useEffect, useMemo, useRef, useState, type ComponentType } from 'react'
import {
  Activity,
  ArrowDownUp,
  Ban,
  Boxes,
  Check,
  CircleAlert,
  CircleCheck,
  Clock3,
  Database,
  Download,
  FileStack,
  Gauge,
  History,
  Link2,
  Pause,
  Play,
  RotateCcw,
  ShieldCheck,
  StepForward,
  Terminal,
  Trash2,
  TriangleAlert,
  Undo2,
} from 'lucide-react'
import { seedShards } from './domain'
import {
  SOURCE_TOPOLOGY,
  checkpointSummary,
  phaseLabel,
  stageViews,
  shardTargetView,
  startRun as engineStartRun,
  advanceRun,
  rollbackRun,
  cleanupOrphans,
  resumeFromSource,
  recheckSource,
  buildTopology,
  buildRunRecord,
  computeCapacity,
  liveCapacity,
  RunLedger,
  type ArtifactState,
  type CleanupResult,
  type LedgerEntry,
  type LiveRun,
  type MigrationParams,
  type Mode,
  type RollbackResult,
  type RunRecordDoc,
  type StageView,
  type TimingChoice,
} from './migration'

const LEDGER_KEY = 'adc001-run-ledger-v1'

const areas = [
  { id: 'topology', label: '拓扑与容量', icon: Boxes },
  { id: 'schedule', label: '迁移与回滚', icon: ArrowDownUp },
  { id: 'restore', label: '引用与恢复', icon: ShieldCheck },
  { id: 'records', label: '运行记录', icon: History },
  { id: 'compare', label: '耗时模型', icon: Gauge },
]

const TIMING_OPTIONS: Array<{ id: TimingChoice; label: string; hint: string; icon: ComponentType<{ size?: number; className?: string }> }> = [
  { id: 'pre-commit', label: '提交前失败', hint: '版本登记故障 · 0 确认', icon: Ban },
  { id: 'partial-commit', label: '部分提交失败', hint: 'S0/S1 已确认 · S2 超时', icon: TriangleAlert },
  { id: 'success', label: '完整提交', hint: '切换拓扑 · 校验恢复', icon: CircleCheck },
]

const ARTIFACT_META: Record<ArtifactState | 'none', { label: string; cls: string }> = {
  none: { label: '未创建', cls: 'art-none' },
  staged: { label: '临时分片', cls: 'art-staged' },
  confirmed: { label: '已确认', cls: 'art-confirmed' },
  active: { label: '已生效', cls: 'art-active' },
  'orphaned-pending': { label: '孤立待清理', cls: 'art-orphan' },
  discarded: { label: '已撤销', cls: 'art-discarded' },
  cleaned: { label: '已清理', cls: 'art-cleaned' },
}

const STAGE_NAMES = ['冻结训练步', '写入临时分片', '提交目标拓扑', '恢复并校验']

const clockNow = () => new Date().toLocaleTimeString('zh-CN', { hour12: false })
const shortId = (versionId: string) => versionId.replace('TOPO-', '')

interface RunGroup {
  runId: string
  maxSeq: number
  record?: RunRecordDoc
  rollback?: RollbackResult
  cleaned?: CleanupResult
  resumedAt?: string
  entries: LedgerEntry[]
}

function groupLedger(entries: LedgerEntry[]): RunGroup[] {
  const map = new Map<string, RunGroup>()
  entries.forEach((entry) => {
    let group = map.get(entry.runId)
    if (!group) {
      group = { runId: entry.runId, maxSeq: entry.seq, entries: [] }
      map.set(entry.runId, group)
    }
    group.entries.push(entry)
    group.maxSeq = Math.max(group.maxSeq, entry.seq)
    if (entry.entryType === 'run.record') group.record = entry.payload as RunRecordDoc
    if (entry.entryType === 'run.rollback') group.rollback = entry.payload as RollbackResult
    if (entry.entryType === 'orphan.cleaned') group.cleaned = entry.payload as CleanupResult
    if (entry.entryType === 'task.resumed') group.resumedAt = (entry.payload as { at?: string }).at
  })
  return [...map.values()].sort((a, b) => b.maxSeq - a.maxSeq)
}

function stageDetail(run: LiveRun | null, index: number): string {
  if (!run) return ['step 48,200 已固定', '6 分片 · 摘要校验', '逐分片确认后切换版本', 'tensor / state / step'][index]
  if (index === 0) {
    if (run.task.status === 'frozen') return 'step 48,200 已固定 · 检查点引用保留'
    if (run.task.status === 'resumed') return '训练已恢复 · step 48,200'
    return '等待冻结训练步'
  }
  if (index === 1) {
    return run.artifacts.length
      ? `${run.checkpoint.shardIds.length} 逻辑分片 / ${run.artifacts.length} 目标副本 · digest 通过`
      : '临时区写入并校验 tensor 摘要'
  }
  if (index === 2) {
    if (run.failure) return `${run.failure.stageCode} · 已确认 ${run.confirmedShards.length}/6`
    if (run.activeTopologyVersionId === run.targetTopology.versionId) return `提交点到达 · 指针切换 ${shortId(run.targetTopology.versionId)}`
    return `逐分片确认 · 已确认 ${run.confirmedShards.length}/6`
  }
  return run.phase === 'succeeded' ? '6/6 摘要一致 · 训练任务已恢复' : 'tensor / optimizer / global step 逐项校验'
}

function stageTime(run: LiveRun | null, stage: number): string {
  if (!run) return '—'
  const event = [...run.events].reverse().find((item) => item.stage === stage)
  return event?.at ?? '—'
}

function rowConclusion(run: LiveRun | null, shardId: string, displayState: ArtifactState | 'none'): { text: string; cls: string } {
  if (!run) return { text: '等待迁移运行', cls: 'rc-muted' }
  if (run.phase === 'succeeded') return { text: '目标副本已生效 · 摘要一致', cls: 'rc-ok' }
  if (run.phase === 'failed') {
    if (displayState === 'confirmed') return { text: '已确认持久化 · 提交点未到达', cls: 'rc-warn' }
    if (displayState === 'staged') return { text: '临时分片 · 提交前不进入拓扑', cls: 'rc-muted' }
    return { text: '—', cls: 'rc-muted' }
  }
  if (run.phase === 'rolled-back') {
    if (displayState === 'orphaned-pending') return { text: '孤立待清理 · 不计为已恢复', cls: 'rc-orphan' }
    if (displayState === 'cleaned') return { text: '孤立副本已清理', cls: 'rc-muted' }
    if (displayState === 'discarded') return { text: '本次临时目标分片已撤销', cls: 'rc-muted' }
    return { text: '—', cls: 'rc-muted' }
  }
  return { text: '迁移进行中…', cls: 'rc-muted' }
}

function OutcomeTag({ group }: { group: RunGroup }) {
  const record = group.record
  if (!record) return <span className="outcome-tag out-pre">事件记录</span>
  if (record.outcome === 'succeeded') return <span className="outcome-tag out-ok"><CircleCheck size={11} />迁移成功</span>
  if (record.outcome === 'failed-pre-commit') return <span className="outcome-tag out-pre"><Ban size={11} />提交前失败</span>
  return <span className="outcome-tag out-partial"><TriangleAlert size={11} />部分提交失败</span>
}

function RecordCard({ group, awaitingRollback, onRollbackCurrent }: { group: RunGroup; awaitingRollback: boolean; onRollbackCurrent: () => void }) {
  const record = group.record
  const rollback = group.rollback
  return (
    <article className="record-card">
      <header className="record-head">
        <div className="record-title">
          <b className="mono">{record?.recordId ?? group.runId}</b>
          <span className="mono record-runid">{group.runId}</span>
          <OutcomeTag group={group} />
          {rollback && <span className="outcome-tag out-rollback"><Undo2 size={11} />已回滚</span>}
          {group.cleaned && <span className="outcome-tag out-cleaned"><Trash2 size={11} />孤立已清理</span>}
          {group.resumedAt && <span className="outcome-tag out-ok"><ShieldCheck size={11} />训练已恢复</span>}
        </div>
        <div className="record-time mono">{record?.startedAt} → {record?.finalizedAt}</div>
      </header>

      {record && (
        <div className="record-grid">
          <div className="field">
            <span className="field-label">迁移参数 / 时序</span>
            <span className="field-value mono">{record.params.nodeCount} 节点 · {record.params.mode === 'partitioned' ? '参数分片' : '全量复制'} · {record.timing === 'success' ? '完整提交' : record.timing === 'pre-commit' ? '提交前失败' : '部分提交后失败'}</span>
          </div>
          <div className="field">
            <span className="field-label">源拓扑版本（提交前）</span>
            <span className="field-value mono" title={record.sourceTopology.layoutDigest}>{record.sourceTopology.versionId}<em>指纹 {record.sourceTopology.layoutDigest.slice(0, 12)}</em></span>
          </div>
          <div className="field">
            <span className="field-label">目标拓扑版本（本次计划）</span>
            <span className="field-value mono" title={record.targetTopology.layoutDigest}>{record.targetTopology.versionId}<em>{record.targetTopology.signature} · 指纹 {record.targetTopology.layoutDigest.slice(0, 12)}</em></span>
          </div>
          <div className="field">
            <span className="field-label">输入检查点摘要</span>
            <span className="field-value mono">{record.checkpoint.checkpointId} · step {record.checkpoint.step} · {record.checkpoint.shardIds.length} 分片 · {record.checkpoint.totalBytes} GB<em>{record.checkpoint.digest} / {record.checkpoint.crc}</em></span>
          </div>
          <div className="field">
            <span className="field-label">已确认分片</span>
            <span className="field-value">
              {record.confirmedShards.length ? record.confirmedShards.map((id) => <code className="shard-chip confirmed" key={id}>{id}</code>) : <code className="shard-chip empty">[] 无</code>}
              <em>暂存 {record.stagedShards.length} 个逻辑分片</em>
            </span>
          </div>
          <div className="field">
            <span className="field-label">失败阶段</span>
            <span className="field-value">
              {record.failureStageCode ? <><code className="shard-chip fail">{record.failureStageCode}</code> {record.failureStageLabel}</> : <span className="rc-ok">无失败（提交成功）</span>}
              {record.failureReason && <em className="reason">{record.failureReason}</em>}
            </span>
          </div>
          <div className="field field-wide">
            <span className="field-label">容量核验快照</span>
            <span className="field-value mono">
              目标布局占用 {record.capacitySummary.targetPlannedCommittedBytes} GB · {record.capacitySummary.targetPlacementFeasible ? '布局可行' : `过载 ${record.capacitySummary.targetOverloadNodes.join(', ')}`}
              {rollback && <> ｜ 回滚后：提交态 {rollback.capacityAtRollback.committedBytes} GB · 孤立 {rollback.capacityAtRollback.orphanBytes} GB · 物理 {rollback.capacityAtRollback.physicalBytes} GB</>}
            </span>
          </div>
          {rollback && (
            <div className="field field-wide">
              <span className="field-label">回滚结论与不变量</span>
              <span className="field-value conclusion">{rollback.conclusion}</span>
              <span className="invariant-row">
                {[
                  ['拓扑恢复源版本', rollback.invariants.topologyRestored],
                  ['源引用保留', rollback.invariants.sourceReferencesPreserved],
                  ['源分片完整', rollback.invariants.sourceArtifactsIntact],
                  ['确认分片标记孤立', rollback.invariants.confirmedMarkedOrphaned],
                  ['孤立未记恢复', rollback.invariants.orphansNotMarkedRestored],
                  ['回滚范围仅限本次运行', rollback.invariants.rollbackScopedToRun],
                ].map(([label, ok]) => (
                  <code key={label as string} className={`invariant ${ok ? 'ok' : 'bad'}`}>{ok ? <Check size={10} /> : <CircleAlert size={10} />}{label}</code>
                ))}
              </span>
            </div>
          )}
          {awaitingRollback && (
            <div className="field field-wide">
              <button className="lab-btn rollback small" onClick={onRollbackCurrent}><Undo2 size={13} />对当前运行执行回滚</button>
            </div>
          )}
        </div>
      )}
      <footer className="record-hash mono">
        {group.entries.map((entry) => <span key={entry.seq}>#{entry.seq} {entry.entryType} <b>{entry.hash.slice(0, 8)}</b></span>)}
      </footer>
    </article>
  )
}

export function App() {
  const [nodeCount, setNodeCount] = useState(4)
  const [mode, setMode] = useState<Mode>('partitioned')
  const [timing, setTiming] = useState<TimingChoice>('partial-commit')
  const [activeNav, setActiveNav] = useState('topology')
  const [live, setLive] = useState<LiveRun | null>(null)
  const [autoPlay, setAutoPlay] = useState(true)
  const [ledgerTick, setLedgerTick] = useState(0)
  const logRef = useRef<HTMLDivElement>(null)
  const archivedRef = useRef<Set<string>>(new Set())

  const ledgerRef = useRef<RunLedger | null>(null)
  if (ledgerRef.current === null) {
    const ledger = new RunLedger()
    try {
      const raw = window.localStorage.getItem(LEDGER_KEY)
      if (raw) ledger.hydrate(JSON.parse(raw) as LedgerEntry[])
    } catch {
      /* 本地账本不可用时退化为内存账本 */
    }
    ledgerRef.current = ledger
  }
  const ledger = ledgerRef.current
  const seqRef = useRef(ledger.entries.filter((entry) => entry.entryType === 'run.record').length)

  const groups = useMemo(() => groupLedger(ledger.entries), [ledger, ledgerTick])
  const chain = useMemo(() => ledger.verifyChain(), [ledger, ledgerTick])
  const recordCount = groups.length

  const previewTopo = useMemo(() => buildTopology({ nodeCount, mode }, 'target'), [nodeCount, mode])
  const previewCap = useMemo(() => computeCapacity(previewTopo), [previewTopo])
  const sourceCap = useMemo(() => computeCapacity(SOURCE_TOPOLOGY), [])
  const currentCap = live ? liveCapacity(live) : sourceCap
  const activeTopo = live
    ? live.activeTopologyVersionId === live.targetTopology.versionId
      ? live.targetTopology
      : live.sourceTopology
    : SOURCE_TOPOLOGY
  const paramsMatchLive = !!live && live.targetTopology.versionId === previewTopo.versionId
  const views: StageView[] = live ? stageViews(live) : (['pending', 'pending', 'pending', 'pending'] as StageView[])
  const hasOrphanPending = !!live?.artifacts.some((artifact) => artifact.state === 'orphaned-pending')
  const sourceCapNode = (id: string) => sourceCap.nodes.find((node) => node.nodeId === id)

  /* 自动推进状态机 */
  useEffect(() => {
    if (!autoPlay || !live || live.phase !== 'running') return
    const timer = window.setTimeout(() => {
      setLive((previous) => (previous && previous.phase === 'running' ? advanceRun(previous, clockNow()) : previous))
    }, 720)
    return () => window.clearTimeout(timer)
  }, [live, autoPlay])

  /* 事件日志滚动到底部 */
  useEffect(() => {
    const element = logRef.current
    if (element) element.scrollTop = element.scrollHeight
  }, [live?.events.length])

  /* 持久化追加式账本 */
  useEffect(() => {
    try {
      window.localStorage.setItem(LEDGER_KEY, JSON.stringify(ledger.entries))
    } catch {
      /* 存储满或被禁用时忽略 */
    }
  }, [ledger, ledgerTick])

  /* 终态归档：失败/成功的 run.record 只追加一次；回滚/清理/恢复各自追加 */
  useEffect(() => {
    if (!live) return
    const archive = (key: string, entry: Parameters<RunLedger['append']>[0]) => {
      if (archivedRef.current.has(key)) return
      archivedRef.current.add(key)
      ledger.append(entry)
      setLedgerTick((tick) => tick + 1)
    }
    if ((live.phase === 'failed' || live.phase === 'succeeded') && !archivedRef.current.has(`${live.runId}:record`)) {
      archive(`${live.runId}:record`, { entryType: 'run.record', runId: live.runId, at: clockNow(), payload: buildRunRecord(live, clockNow()) })
    }
    if (live.phase === 'rolled-back' && live.rollback) {
      archive(`${live.runId}:rollback`, { entryType: 'run.rollback', runId: live.runId, at: clockNow(), payload: live.rollback })
    }
    if (live.cleanup) {
      archive(`${live.runId}:cleanup`, { entryType: 'orphan.cleaned', runId: live.runId, at: clockNow(), payload: live.cleanup })
    }
    if (live.phase === 'rolled-back' && live.task.status === 'resumed' && live.resumedAt) {
      archive(`${live.runId}:resume`, {
        entryType: 'task.resumed',
        runId: live.runId,
        at: live.resumedAt,
        payload: { taskId: live.task.taskId, status: live.task.status, at: live.resumedAt },
      })
    }
  }, [live, ledger])

  function handleStart() {
    if (live?.phase === 'running') return
    seqRef.current += 1
    setAutoPlay(true)
    setLive(engineStartRun({ nodeCount, mode }, timing, seqRef.current, clockNow()))
  }

  function stepOnce() {
    setAutoPlay(false)
    setLive((previous) => (previous ? advanceRun(previous, clockNow()) : previous))
  }

  function doRollback() {
    setAutoPlay(false)
    setLive((previous) => (previous ? rollbackRun(previous, clockNow()) : previous))
  }

  function doCleanup() {
    setLive((previous) => (previous ? cleanupOrphans(previous, clockNow()) : previous))
  }

  function doResume() {
    setLive((previous) => (previous ? resumeFromSource(previous, clockNow()) : previous))
  }

  function doRecheck() {
    setLive((previous) => (previous ? recheckSource(previous, clockNow()) : previous))
  }

  function resetExperiment() {
    setNodeCount(4)
    setMode('partitioned')
    setTiming('partial-commit')
    setAutoPlay(true)
    setLive(null)
  }

  function exportLedger() {
    const blob = new Blob([ledger.toJSONL()], { type: 'application/x-jsonlines;charset=utf-8' })
    const url = URL.createObjectURL(blob)
    const anchor = document.createElement('a')
    anchor.href = url
    anchor.download = `checkpoint-run-ledger-${new Date().toISOString().slice(0, 19).replace(/[:T]/g, '-')}.jsonl`
    anchor.click()
    URL.revokeObjectURL(url)
  }

  const headerAction = () => {
    if (!live || live.phase === 'succeeded' || live.phase === 'rolled-back') handleStart()
    else if (live.phase === 'failed') doRollback()
  }
  const headerButton = (() => {
    if (live?.phase === 'running') return { label: '迁移执行中', icon: <Activity size={15} className="spin" fill="currentColor" />, rollback: false, disabled: true }
    if (live?.phase === 'failed') return { label: '执行回滚', icon: <Undo2 size={15} />, rollback: true, disabled: false }
    if (live?.phase === 'rolled-back' || live?.phase === 'succeeded') return { label: '用当前参数再运行', icon: <Play size={15} fill="currentColor" />, rollback: false, disabled: false }
    return { label: '运行迁移', icon: <Play size={15} fill="currentColor" />, rollback: false, disabled: false }
  })()

  const restoreSummary = (() => {
    if (!live) return { text: '尚未运行迁移 — 选择失败时序后点击「运行迁移」', cls: 'rc-muted' }
    if (live.phase === 'failed') return { text: `${phaseLabel(live)}：失败阶段 ${live.failure?.stageCode}，已确认 ${live.confirmedShards.join('、') || '无'}`, cls: 'rc-warn' }
    if (live.phase === 'rolled-back') {
      if (live.rollback?.orphanedShardIds.length) return { text: `已回到 ${shortId(live.sourceTopology.versionId)}；孤立分片 ${live.rollback.orphanedShardIds.join('、')} 待清理；源检查点 6/6 保留`, cls: 'rc-orphan' }
      return { text: `已回到 ${shortId(live.sourceTopology.versionId)}；临时产物全部撤销；源检查点 6/6 保留`, cls: 'rc-ok' }
    }
    if (live.phase === 'succeeded') return { text: `目标拓扑 ${shortId(live.targetTopology.versionId)} 已生效，6/6 摘要一致`, cls: 'rc-ok' }
    return { text: `迁移执行中：${phaseLabel(live)}`, cls: 'rc-warn' }
  })()

  return (
    <main className="shell">
      <header className="topbar">
        <a className="brand" href="#"><span className="brand-mark"><Activity size={18} /></span><span>Checkpoint Transfer Lab<small>TRAINING SYSTEMS / MIGRATION ROLLBACK</small></span></a>
        <div className="top-meta">
          <span className="live-dot" />模拟集群在线
          <span className="divider" />
          <span className="mono top-ledger">账本 {ledger.entries.length} 条 · 链 {chain.ok ? '完整' : '异常'}</span>
          <span className="avatar" title="ML · 迁移工程值班">ML</span>
        </div>
      </header>

      <div className="layout">
        <aside className="rail">
          <div className="rail-title">工作区</div>
          <nav>
            {areas.map(({ id, label, icon: Icon }) => (
              <button
                key={id}
                className={activeNav === id ? 'nav-item selected' : 'nav-item'}
                onClick={() => {
                  setActiveNav(id)
                  document.getElementById(id)?.scrollIntoView({ behavior: 'smooth', block: 'start' })
                }}
              >
                <Icon size={17} />{label}
                {id === 'records' && recordCount > 0 && <span className="nav-count">{recordCount}</span>}
                {id === 'restore' && live?.phase === 'rolled-back' && <ShieldCheck className="nav-check" size={15} />}
              </button>
            ))}
          </nav>
          <div className="rail-bottom">
            <div className="rail-title">当前任务 / 引用</div>
            <div className="task-card">
              <span className="task-status">RUNNING · MIGRATION GUARDED</span>
              <b>decoder-v4 / 18B</b>
              <small>step 48,200 · optimizer AdamW</small>
              <small className="ref-line"><Link2 size={11} />引用 {checkpointSummary.checkpointId} · 6 源分片</small>
              <small>global batch 512</small>
            </div>
            <button className="rail-link" onClick={resetExperiment}><RotateCcw size={14} />重置实验（保留运行记录）</button>
          </div>
        </aside>

        <section className="work-area">
          <div className="page-head">
            <div>
              <div className="crumb">TRAINING / ELASTICITY / CHECKPOINT-48200 · COMMIT-ROLLBACK</div>
              <h1>弹性检查点迁移与提交回滚</h1>
              <p>提交失败时回到提交前拓扑：只撤销本次迁移创建的目标分片，源检查点的训练引用始终保留；部分确认分片回滚后标记为孤立待清理。</p>
            </div>
            <button className={`primary ${headerButton.rollback ? 'primary-rollback' : ''}`} onClick={headerAction} disabled={headerButton.disabled}>
              {headerButton.icon}{headerButton.label}
            </button>
          </div>

          <div className="metrics">
            <div className="metric">
              <span>输入检查点摘要</span>
              <b>{checkpointSummary.totalBytes}<i> GB</i></b>
              <small>{checkpointSummary.shardIds.length} 分片 · Tensor {checkpointSummary.tensorBytes} / Opt {checkpointSummary.optimizerBytes} · {checkpointSummary.digest}</small>
            </div>
            <div className="metric">
              <span>当前生效拓扑版本</span>
              <b className="metric-word mono" title={`${activeTopo.versionId} · ${activeTopo.signature} · digest ${activeTopo.layoutDigest}`}>{shortId(activeTopo.versionId)}</b>
              <small>{activeTopo.nodeCount} 节点 · {activeTopo.mode === 'partitioned' ? '参数分片' : '全量复制'} · 指针随提交/回滚切换</small>
            </div>
            <div className="metric">
              <span>容量统计（GB）</span>
              <b>{currentCap.committedBytes}<i> / {currentCap.totalCapacity} GB 提交态</i></b>
              <small className={currentCap.orphanBytes > 0 ? 'metric-warn' : ''}>
                {currentCap.orphanBytes > 0 ? `孤立 ${currentCap.orphanBytes} · 物理 ${currentCap.physicalBytes}` : `物理 ${currentCap.physicalBytes} · 过载节点 ${currentCap.committedOverloadNodes.join(', ') || '无'}`}
              </small>
            </div>
            <div className="metric">
              <span>恢复结论</span>
              <b className={`metric-word ${live?.phase === 'failed' ? 'metric-warn' : live?.phase === 'rolled-back' ? 'metric-amber' : live?.phase === 'succeeded' ? 'metric-ok' : ''}`}>{phaseLabel(live)}</b>
              <small>{live?.rollback ? `源 ${live.rollback.preservedSourceShards.length}/6 保留 · 孤立 ${live.rollback.orphanedShardIds.length} 分片` : live?.failure ? `失败阶段 ${live.failure.stageCode}` : '两种失败时序 + 参数矩阵已内置核验'}</small>
            </div>
          </div>

          <div className="content-grid">
            {/* ---------------- 拓扑与容量 ---------------- */}
            <article id="topology" className="panel topology-panel">
              <div className="panel-head">
                <div>
                  <h2>拓扑版本与分片映射</h2>
                  <p>源拓扑是训练任务当前基线；下方参数定义下一次运行的目标拓扑版本，改参数即重算容量。</p>
                </div>
                <div className="ver-chips">
                  <span className="ver-chip src" title={`${SOURCE_TOPOLOGY.versionId} · ${SOURCE_TOPOLOGY.signature} · ${SOURCE_TOPOLOGY.layoutDigest}`}>SRC {shortId(SOURCE_TOPOLOGY.versionId)}</span>
                  <span className="ver-chip tgt" title={`${previewTopo.versionId} · ${previewTopo.signature} · ${previewTopo.layoutDigest}`}>TGT {shortId(previewTopo.versionId)}</span>
                </div>
              </div>

              <div className="controls">
                <label className="toggle-row">
                  全量复制
                  <input type="checkbox" checked={mode === 'replicated'} disabled={live?.phase === 'running'} onChange={(event) => setMode(event.target.checked ? 'replicated' : 'partitioned')} />
                  <span className="switch" />
                  <span className="toggle-state">{mode === 'replicated' ? 'REPLICATED' : 'PARAMETER SHARDING'}</span>
                </label>
                <div className="stepper">
                  <span>目标工作节点</span>
                  <button aria-label="减少节点" disabled={live?.phase === 'running'} onClick={() => setNodeCount((value) => Math.max(2, value - 1))}>−</button>
                  <b>{nodeCount}</b>
                  <button aria-label="增加节点" disabled={live?.phase === 'running'} onClick={() => setNodeCount((value) => Math.min(8, value + 1))}>+</button>
                </div>
              </div>

              {live && !paramsMatchLive && (
                <div className="mismatch-note"><CircleAlert size={14} /><span>参数已修改：节点网格当前展示新目标 <b className="mono">{previewTopo.versionId}</b>；最近运行 {live.recordId} 锁定 <b className="mono">{live.targetTopology.versionId}</b>，其版本快照与运行记录不会被新参数覆盖。</span></div>
              )}

              <div id="shards" className="node-grid">
                {previewTopo.nodes.map((slot) => {
                  const capNode = previewCap.nodes.find((node) => node.nodeId === slot.id)
                  const used = capNode?.committedBytes ?? 0
                  const ratio = Math.min(1, used / slot.capacity)
                  return (
                    <div className={`node ${capNode?.committedOverCapacity ? 'node-over' : ''}`} key={slot.id}>
                      <div className="node-head">
                        <span><i className="node-dot" />{slot.id}</span>
                        <small className={capNode?.committedOverCapacity ? 'text-warn' : ''}>{used}/{slot.capacity} GB{capNode?.committedOverCapacity ? ' · 过载' : ''}</small>
                      </div>
                      <div className="capacity"><span className={capNode?.committedOverCapacity ? 'bar-over' : ''} style={{ width: `${ratio * 100}%` }} /></div>
                      <div className="shard-list">
                        {slot.shardIds.length ? slot.shardIds.map((shardId) => {
                          const shard = seedShards.find((item) => item.id === shardId)!
                          const artifacts = live && paramsMatchLive ? live.artifacts.filter((artifact) => artifact.shardId === shardId && artifact.nodeId === slot.id) : []
                          const state = artifacts.length ? artifacts[0].state : 'none'
                          const meta = ARTIFACT_META[state]
                          const extra = artifacts.length > 1 ? ` ×${artifacts.length}` : ''
                          return (
                            <div className={`shard shard-live ${meta.cls}`} key={shardId}>
                              <b>{shardId}</b>
                              <span>{shard.bytes} GB 权重</span>
                              <span className="shard-state-cell">
                                <span>{shard.optimizerBytes} GB 状态</span>
                                <em className={`art-badge ${meta.cls}`}>{meta.label}{extra}</em>
                              </span>
                            </div>
                          )
                        }) : <div className="empty-node">空闲节点，可接收迁移分片</div>}
                      </div>
                    </div>
                  )
                })}
              </div>

              <div className="cap-strip">
                <span className={`cap-chip ${previewCap.placementFeasible ? 'ok' : 'bad'}`}>
                  <Gauge size={12} />目标布局核验：{previewCap.committedBytes}/{previewCap.totalCapacity} GB · {previewCap.placementFeasible ? '容量可行' : `过载 ${previewCap.committedOverloadNodes.join(', ')}`}
                </span>
                {live && (
                  <span className={`cap-chip ${currentCap.orphanBytes > 0 ? 'warn' : 'ok'}`}>
                    <Database size={12} />本次运行物理视图：提交 {currentCap.committedBytes} · 临时 {currentCap.stagedBytes} · 已确认 {currentCap.confirmedBytes} · 孤立 {currentCap.orphanBytes} GB
                  </span>
                )}
              </div>

              <div className="source-strip">
                <div className="source-strip-head">
                  <ShieldCheck size={14} />
                  <b>提交前源拓扑基线</b>
                  <span className="mono">{SOURCE_TOPOLOGY.versionId}</span>
                  <span className="source-ref"><Link2 size={11} />{checkpointSummary.checkpointId} 被 decoder-v4/18B 引用 · 回滚不删除源分片</span>
                </div>
                <div className="source-nodes">
                  {SOURCE_TOPOLOGY.nodes.map((node) => {
                    const stat = sourceCapNode(node.id)
                    return (
                      <div className={`source-node ${stat?.committedOverCapacity ? 'over' : ''}`} key={node.id}>
                        <div><b>{node.id}</b><small>{stat?.committedBytes}/{node.capacity} GB</small></div>
                        <div className="capacity mini"><span style={{ width: `${Math.min(100, ((stat?.committedBytes ?? 0) / node.capacity) * 100)}%` }} /></div>
                        <span className="mono source-shards">{node.shardIds.join(' · ')}</span>
                      </div>
                    )
                  })}
                </div>
              </div>

              <div className="legend">
                <span><i className="legend-a" />张量权重</span>
                <span><i className="legend-b" />优化器状态</span>
                <span className="legend-orphan"><i className="legend-o" />孤立待清理（回滚遗留）</span>
                <span className="hint">参数变更后目标版本与容量立即重算；运行记录保留当时快照</span>
              </div>
            </article>

            {/* ---------------- 迁移调度 / 回滚控制台 ---------------- */}
            <article id="schedule" className="panel schedule-panel">
              <div className="panel-head">
                <div>
                  <h2>迁移提交控制台</h2>
                  <p>选择失败时序驱动状态机；失败后执行回滚，全程事件留痕。</p>
                </div>
                <span className={`tag tag-phase phase-${live?.phase ?? 'idle'}`}>{phaseLabel(live)}</span>
              </div>

              <div className="seg" role="tablist" aria-label="失败时序">
                {TIMING_OPTIONS.map(({ id, label, hint, icon: Icon }) => (
                  <button
                    key={id}
                    role="tab"
                    aria-selected={timing === id}
                    className={`seg-btn ${timing === id ? 'selected' : ''} seg-${id}`}
                    disabled={live?.phase === 'running'}
                    onClick={() => setTiming(id)}
                    title={hint}
                  >
                    <Icon size={14} />
                    <span><b>{label}</b><small>{hint}</small></span>
                  </button>
                ))}
              </div>

              <ol className="steps">
                {STAGE_NAMES.map((name, index) => {
                  const view = views[index]
                  const icon = view === 'done' || view === 'rolledback' ? <Check size={13} /> : view === 'failed' ? <CircleAlert size={13} /> : index + 1
                  return (
                    <li key={name} className={`${view} ${view === 'current' ? 'current' : ''}`}>
                      <span className="step-icon">{icon}</span>
                      <div><b>{name}</b><small>{stageDetail(live, index)}</small></div>
                      <time>{stageTime(live, index)}</time>
                    </li>
                  )
                })}
              </ol>

              <div className="console">
                <button className="lab-btn primary" onClick={handleStart} disabled={live?.phase === 'running'}>
                  <Play size={13} fill="currentColor" />{live ? '新运行' : '运行迁移'}
                </button>
                <button className="lab-btn ghost" onClick={stepOnce} disabled={!live || live.phase !== 'running'}>
                  <StepForward size={13} />推进一步
                </button>
                <button className={`lab-btn ghost ${autoPlay ? 'toggled' : ''}`} onClick={() => setAutoPlay((value) => !value)} disabled={!live || live.phase !== 'running'}>
                  {autoPlay ? <Pause size={13} /> : <Play size={13} />}自动{autoPlay ? '中' : '停'}
                </button>
                {live?.phase === 'failed' && (
                  <button className="lab-btn rollback" onClick={doRollback}><Undo2 size={14} />执行回滚</button>
                )}
                {live?.phase === 'rolled-back' && (
                  <>
                    <button className="lab-btn warn" onClick={doCleanup} disabled={!hasOrphanPending}><Trash2 size={13} />清理孤立分片{live.rollback?.orphanedShardIds.length ? `（${live.rollback.orphanArtifactKeys.length} 副本）` : ''}</button>
                    <button className="lab-btn ok" onClick={doResume} disabled={live.task.status === 'resumed'}><ShieldCheck size={13} />源检查点恢复训练</button>
                  </>
                )}
              </div>

              <div className="checkpoint">
                <div><FileStack size={17} /><b>{checkpointSummary.checkpointId}</b><span className="mono ckpt-digest">{checkpointSummary.digest}</span></div>
                <small>{checkpointSummary.shardIds.length} shards · {checkpointSummary.totalBytes} GB · {checkpointSummary.crc} · step {checkpointSummary.step}</small>
              </div>

              <div className="event-log" ref={logRef} aria-live="polite">
                <div className="event-log-head"><Terminal size={12} />运行事件流 {live ? `· ${live.runId}` : '· 等待启动'}</div>
                {live ? live.events.map((event) => (
                  <div key={event.seq} className={`event event-${event.level}`}>
                    <span className="event-at mono">{event.at}</span>
                    <span className="event-dot" />
                    <span className="event-msg">{event.message}</span>
                  </div>
                )) : <div className="event-empty">选择时序并运行后，这里会记录冻结、暂存、确认、失败阶段与回滚处置。</div>}
              </div>

              <div className={`notice notice-${live?.phase ?? 'idle'}`}>
                <CircleAlert size={16} />
                <span>{noticeText(live, timing)}</span>
              </div>
            </article>

            {/* ---------------- 引用关系与恢复验证 ---------------- */}
            <article id="restore" className="panel table-panel restore-panel">
              <div className="panel-head">
                <div>
                  <h2>引用关系与分片恢复核验</h2>
                  <p>源分片始终归属于训练任务引用的 checkpoint；目标分片按本次运行的确认/回滚状态逐项核验。</p>
                </div>
                <button className="text-button" onClick={doRecheck} disabled={!live}>重新校验源摘要</button>
              </div>

              <div className="summary-chips">
                <span className="sum-chip ok"><ShieldCheck size={12} />源检查点 {live ? `${live.sourceShards.filter((s) => s.state === 'source-live').length}/6 保留` : '6/6 基线'}</span>
                <span className="sum-chip"><Link2 size={12} />训练引用 1 任务 · 6 分片 refCount=1</span>
                <span className={`sum-chip ${live?.confirmedShards.length ? 'ok' : ''}`}>已确认目标 {live?.confirmedShards.length ?? 0}/6</span>
                <span className={`sum-chip ${(live?.rollback?.orphanedShardIds.length ?? 0) > 0 ? 'warn' : ''}`}>
                  孤立 {live?.rollback?.orphanedShardIds.length ?? 0} 分片 / {live?.rollback?.orphanArtifactKeys.length ?? 0} 副本
                </span>
                <span className={`sum-chip ${live?.failure ? 'bad' : 'ok'}`}>失败阶段 {live?.failure?.stageCode ?? '—'}</span>
                <span className={`sum-chip conclusion-chip ${restoreSummary.cls}`}>{restoreSummary.text}</span>
              </div>

              <div className="table-wrap">
                <table>
                  <thead>
                    <tr><th>Shard</th><th>源 Tensor digest</th><th>容量 (W+O)</th><th>训练引用</th><th>源检查点状态</th><th>本次目标产物</th><th>恢复 / 回滚结论</th></tr>
                  </thead>
                  <tbody>
                    {seedShards.map((shard) => {
                      const view = shardTargetView(live, shard.id)
                      const conclusion = rowConclusion(live, shard.id, view.displayState)
                      const meta = ARTIFACT_META[view.displayState]
                      return (
                        <tr key={shard.id}>
                          <td><b className="shard-id">{shard.id}</b></td>
                          <td className="mono">{shard.tensorHash} <span className="digest-arrow">→ 目标 {shard.tensorHash}</span></td>
                          <td className="mono">{shard.bytes + shard.optimizerBytes} GB</td>
                          <td><span className="ref-tag"><Link2 size={10} />decoder-v4</span></td>
                          <td><span className="status-ok">保留 · source-live</span></td>
                          <td>
                            {live ? (
                              <span className={`art-badge ${meta.cls}`}>{meta.label}{view.totalReplicas > 1 ? ` ×${view.totalReplicas}` : ''}</span>
                            ) : <span className="status-pending">未创建</span>}
                          </td>
                          <td><span className={`row-conclusion ${conclusion.cls}`}>{conclusion.text}</span></td>
                        </tr>
                      )
                    })}
                  </tbody>
                </table>
              </div>
            </article>

            {/* ---------------- 运行记录 ---------------- */}
            <article id="records" className="panel records-panel">
              <div className="panel-head">
                <div>
                  <h2>运行记录 · 追加式账本</h2>
                  <p>每条记录固化源/目标拓扑版本、输入检查点摘要、已确认分片与失败阶段；修改参数后的新运行只追加，不覆盖历史。</p>
                </div>
                <div className="records-actions">
                  <span className={`chain-chip ${chain.ok ? 'ok' : 'bad'}`}>{chain.ok ? <CircleCheck size={12} /> : <CircleAlert size={12} />}哈希链 {chain.ok ? '完整' : '异常'} · {ledger.entries.length} 条</span>
                  <button className="text-button" onClick={exportLedger}><Download size={12} />导出 JSONL</button>
                </div>
              </div>
              <div className="records-body">
                {groups.length === 0 ? (
                  <div className="empty-ledger">
                    <History size={26} />
                    <b>尚无运行记录</b>
                    <p>选择「提交前失败」或「部分提交失败」时序并运行迁移；失败回滚后，这里会追加包含拓扑版本、检查点摘要、已确认分片与失败阶段的不可覆盖记录。也可运行 <code>npm run verify</code> 查看 47 项时序核验。</p>
                  </div>
                ) : (
                  groups.map((group) => (
                    <RecordCard
                      key={group.runId}
                      group={group}
                      awaitingRollback={live?.phase === 'failed' && live.runId === group.runId}
                      onRollbackCurrent={doRollback}
                    />
                  ))
                )}
              </div>
            </article>

            {/* ---------------- 耗时模型 ---------------- */}
            <article id="compare" className="panel perf-panel">
              <div className="panel-head">
                <div><h2>迁移耗时估计</h2><p>基于分片字节数和链路带宽的模型值</p></div>
                <span className="muted-label"><Clock3 size={14} />MODEL</span>
              </div>
              <div className="bars">
                {['冻结', '打包', '传输', '恢复'].map((label, index) => (
                  <div className="bar-row" key={label}>
                    <span>{label}</span>
                    <div><i style={{ width: `${[22, 42, 78, 35][index]}%` }} /></div>
                    <b>{[8, 21, 47, 18][index]}s</b>
                  </div>
                ))}
              </div>
              <div className="perf-foot">目标节点 {nodeCount} 个 <span>·</span> {mode === 'partitioned' ? '参数分片 6 组' : `全量复制 ${6 * nodeCount} 副本`} <span>·</span> 链路 7.2 GB/s</div>
            </article>
          </div>

          <footer>
            <span>Simulation model · tensor/optimizer digests are deterministic sample data · rollback engine shared with <code>scripts/verify-rollback.ts</code>（47 assertions）</span>
            <span>local append-only ledger / {ledger.entries.length} entries</span>
          </footer>
        </section>
      </div>
    </main>
  )
}

function noticeText(live: LiveRun | null, timing: TimingChoice): string {
  if (!live) {
    if (timing === 'pre-commit') return '时序 A：迁移会走到提交事务/目标拓扑版本登记处并故障，任何分片都不会确认；回滚将撤销全部临时分片并回到源拓扑。'
    if (timing === 'partial-commit') return '时序 B：提交阶段先确认 S0、S1，随后在 S2 确认超时；回滚只撤销本次目标产物，S0/S1 会标记为孤立待清理，源检查点保持引用。'
    return '对照时序：6 个分片全部确认后原子切换目标拓扑并校验恢复；不触发回滚。'
  }
  if (live.phase === 'running') return '状态机正在按计划推进：冻结 → 临时分片 → 逐分片确认 → 提交切换 → 校验。可关闭自动推进后单步核验每个阶段。'
  if (live.phase === 'failed') {
    return live.failure?.stageCode === 'commit-prepare'
      ? '提交前失败：拓扑指针从未切换，已确认分片为空。点击「执行回滚」撤销临时区产物，拓扑回到提交前源版本。'
      : '部分提交后失败：S0、S1 已在目标节点确认并持久化，但提交点（拓扑切换）未到达。回滚不会把它们记为恢复，而会标记为「孤立待清理」。'
  }
  if (live.phase === 'rolled-back') {
    return live.rollback?.orphanedShardIds.length
      ? `回滚完成并已恢复源拓扑 ${live.sourceTopology.versionId}：源检查点 6/6 仍被训练任务引用；${live.rollback.orphanedShardIds.join('、')} 的目标副本为孤立待清理（${live.rollback.capacityAtRollback.orphanBytes} GB），清理后容量回落基线。`
      : `回滚完成并已恢复源拓扑 ${live.sourceTopology.versionId}：临时目标分片全部撤销，无孤立产物；容量回到提交前基线，可基于源检查点恢复训练。`
  }
  return `迁移成功：生效拓扑已切换到 ${live.targetTopology.versionId}，分片摘要全部一致，训练任务已恢复；运行记录已追加到账本。`
}
