import { useMemo, useState } from 'react'
import { Activity, ArrowDownUp, Boxes, Check, CircleAlert, Clock3, FileStack, Gauge, Play, RotateCcw, ShieldCheck } from 'lucide-react'
import { allocateShards, checksum, seedShards } from './domain'

const areas = [
  { id: 'topology', label: '训练拓扑', icon: Boxes },
  { id: 'shards', label: '分片检查点', icon: FileStack },
  { id: 'schedule', label: '迁移调度', icon: ArrowDownUp },
  { id: 'restore', label: '恢复验证', icon: ShieldCheck },
  { id: 'compare', label: '性能对比', icon: Gauge },
]

export function App() {
  const [nodes, setNodes] = useState(4)
  const [partitioned, setPartitioned] = useState(true)
  const [active, setActive] = useState('topology')
  const [interrupted, setInterrupted] = useState(false)
  const [confirmed, setConfirmed] = useState<string[]>(['S0', 'S1'])
  const [run, setRun] = useState(0)
  const slots = useMemo(() => {
    const target = allocateShards(nodes)
    return partitioned ? target : target.map((slot) => ({ ...slot, shards: seedShards.map((shard) => shard.id), capacity: 384 }))
  }, [nodes, partitioned])
  const total = seedShards.reduce((sum, shard) => sum + shard.bytes + shard.optimizerBytes, 0)
  const stage = interrupted ? '暂停于 02 / 04' : run ? '迁移已完成' : '待执行'
  const restored = confirmed.length === seedShards.length

  function startMigration() {
    setRun((value) => value + 1)
    setInterrupted(false)
    setConfirmed(['S0', 'S1', 'S2', 'S3', 'S4', 'S5'])
  }

  return <main className="shell">
    <header className="topbar">
      <a className="brand" href="#"><span className="brand-mark"><Activity size={18} /></span><span>Checkpoint Transfer Lab<small>TRAINING SYSTEMS / MIGRATION</small></span></a>
      <div className="top-meta"><span className="live-dot" />模拟集群在线 <span className="divider" /> run-0248 <button className="avatar">ML</button></div>
    </header>
    <div className="layout">
      <aside className="rail">
        <div className="rail-title">工作区</div>
        <nav>{areas.map(({ id, label, icon: Icon }) => <button key={id} className={active === id ? 'nav-item selected' : 'nav-item'} onClick={() => { setActive(id); document.getElementById(id)?.scrollIntoView({ behavior: 'smooth', block: 'center' }) }}><Icon size={17} />{label}{id === 'restore' && restored && <Check className="nav-check" size={15} />}</button>)}</nav>
        <div className="rail-bottom"><div className="rail-title">当前任务</div><div className="task-card"><span className="task-status">RUNNING</span><b>decoder-v4 / 18B</b><small>step 48,200 · optimizer AdamW</small><small>global batch 512</small></div><button className="rail-link" onClick={() => { setNodes(4); setPartitioned(true); setInterrupted(false); setConfirmed(['S0', 'S1']); setRun(0) }}><RotateCcw size={14} />重置实验</button></div>
      </aside>
      <section className="work-area">
        <div className="page-head"><div><div className="crumb">TRAINING / ELASTICITY / RUN-0248</div><h1>弹性检查点迁移</h1><p>调整集群拓扑，预演分片迁移并验证训练状态可恢复。</p></div><button className="primary" onClick={startMigration}><Play size={15} fill="currentColor" />运行迁移</button></div>
        <div className="metrics">
          <div className="metric"><span>检查点总量</span><b>{total}<i> GB</i></b><small>Tensor 108 GB · Optimizer 216 GB</small></div>
          <div className="metric"><span>迁移阶段</span><b className="metric-word">{stage}</b><small>{interrupted ? '已确认分片可继续' : '4 个阶段 · 增量提交'}</small></div>
          <div className="metric"><span>恢复一致性</span><b>{restored ? '100%' : '33%'}<i> 验证</i></b><small>tensor + optimizer + step</small></div>
          <div className="metric"><span>预计停顿</span><b>2.8<i> min</i></b><small>跨节点传输 / 估算</small></div>
        </div>
        <div className="content-grid">
          <article id="topology" className="panel topology-panel">
            <div className="panel-head"><div><h2>拓扑与分片映射</h2><p>节点数改变后，查看目标布局与容量边界。</p></div><span className="tag">{partitioned ? 'PARAMETER SHARDING' : 'REPLICATED'}</span></div>
            <div className="controls"><label className="toggle-row">参数分片<input type="checkbox" checked={partitioned} onChange={(event) => setPartitioned(event.target.checked)} /><span className="switch" /></label><div className="stepper"><span>工作节点</span><button aria-label="减少节点" onClick={() => setNodes((value) => Math.max(2, value - 1))}>−</button><b>{nodes}</b><button aria-label="增加节点" onClick={() => setNodes((value) => Math.min(8, value + 1))}>+</button></div></div>
            <div id="shards" className="node-grid">{slots.map((slot) => {
              const assigned = seedShards.filter((shard) => slot.shards.includes(shard.id))
              const used = assigned.reduce((sum, shard) => sum + shard.bytes + shard.optimizerBytes, 0)
              return <div className="node" key={slot.id}><div className="node-head"><span><i className="node-dot" />{slot.id}</span><small>{used}/{slot.capacity} GB</small></div><div className="capacity"><span style={{ width: `${Math.min(100, used / slot.capacity * 100)}%` }} /></div><div className="shard-list">{assigned.length ? assigned.map((shard) => <div className="shard" key={shard.id}><b>{shard.id}</b><span>{shard.bytes} GB weights</span><span>{shard.optimizerBytes} GB state</span></div>) : <div className="empty-node">空闲节点，可接收迁移分片</div>}</div></div>
            })}</div>
            <div className="legend"><span><i className="legend-a" />张量权重</span><span><i className="legend-b" />优化器状态</span><span className="hint">拖动参数后自动重算目标分配</span></div>
          </article>
          <article id="schedule" className="panel schedule-panel">
            <div className="panel-head"><div><h2>迁移检查点</h2><p>每个阶段单独确认后才能用于恢复。</p></div><span className="tag tag-orange">{interrupted ? 'PAUSED' : 'CHECKPOINTED'}</span></div>
            <ol className="steps">{['冻结训练步', '写入临时分片', '提交目标拓扑', '恢复并校验'].map((item, index) => <li key={item} className={index < (interrupted ? 2 : run ? 4 : 1) ? 'done' : index === 2 && interrupted ? 'current' : ''}><span className="step-icon">{index < (interrupted ? 2 : run ? 4 : 1) ? <Check size={13} /> : index + 1}</span><div><b>{item}</b><small>{['step 48,200 已固定', 'S0、S1 已确认', '等待目标节点就绪', 'tensor / state / step'][index]}</small></div><time>{index === 0 ? '09:41:03' : index === 1 ? '09:41:08' : '—'}</time></li>)}</ol>
            <div className="checkpoint"><div><FileStack size={17} /><b>checkpoint-48200</b></div><small>6 shards · 324 GB · crc verified</small><button onClick={() => { if (interrupted) { setInterrupted(false); setConfirmed(seedShards.map((shard) => shard.id)); setRun((value) => value + 1) } else { setInterrupted(true); setConfirmed(['S0', 'S1']) } }}>{interrupted ? '继续迁移' : '模拟中断'}</button></div>
            <div className="notice"><CircleAlert size={16} /><span>{interrupted ? '迁移已停在已确认边界。继续时将跳过 S0、S1。' : '中断只保留已确认分片，未提交目标拓扑不会覆盖当前训练状态。'}</span></div>
          </article>
          <article id="restore" className="panel table-panel"><div className="panel-head"><div><h2>分片恢复验证</h2><p>源分片与目标分片逐项比较校验摘要。</p></div><button className="text-button" onClick={() => setConfirmed(['S0', 'S1', 'S2', 'S3', 'S4', 'S5'])}>重新校验</button></div><div className="table-wrap"><table><thead><tr><th>Shard</th><th>Tensor digest</th><th>Optimizer</th><th>Global step</th><th>状态</th></tr></thead><tbody>{seedShards.map((shard) => <tr key={shard.id}><td>{shard.id}</td><td className="mono">{shard.tensorHash} → {shard.tensorHash}</td><td>{confirmed.includes(shard.id) ? 'MATCH' : 'PENDING'}</td><td>48,200</td><td><span className={confirmed.includes(shard.id) ? 'status-ok' : 'status-pending'}>{confirmed.includes(shard.id) ? '一致' : '待验证'}</span></td></tr>)}</tbody></table></div></article>
          <article id="compare" className="panel perf-panel"><div className="panel-head"><div><h2>迁移耗时估计</h2><p>基于分片字节数和链路带宽的模型值</p></div><span className="muted-label"><Clock3 size={14} /> MODEL</span></div><div className="bars">{['冻结', '打包', '传输', '恢复'].map((label, index) => <div className="bar-row" key={label}><span>{label}</span><div><i style={{ width: `${[22, 42, 78, 35][index]}%` }} /></div><b>{[8, 21, 47, 18][index]}s</b></div>)}</div><div className="perf-foot">目标节点 {nodes} 个 <span>·</span> 分片 {partitioned ? 6 : 1} 组 <span>·</span> 链路 7.2 GB/s</div></article>
        </div>
        <footer><span>Simulation model · tensor and optimizer digests are deterministic sample data.</span><span>local experiment / revision {run + 1}</span></footer>
      </section>
    </div>
  </main>
}
