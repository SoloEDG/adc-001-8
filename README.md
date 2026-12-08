# adc-001 Checkpoint Transfer Lab

Local run

```bash
npm ci
npm run dev
```

Container run

```bash
docker compose up --build
```

The workbench runs deterministic checkpoint migration scenarios in the browser.
Tensor and optimizer digests are sample data.

## 迁移提交失败与回滚语义

迁移状态机（`src/migration.ts`，与 UI 共用同一套纯函数引擎）包含四个阶段：
冻结训练步 → 写入临时分片 → 提交目标拓扑（逐分片确认 + 原子切换拓扑指针）→ 恢复校验。

工作台提供三种时序：

- **提交前失败（`pre-commit` / `commit-prepare`）**：提交事务、目标拓扑版本登记阶段故障，
  没有任何分片进入 `confirmed`，拓扑指针始终停留在源版本。回滚撤销全部 `staged` 临时目标副本
  （`discarded`），无孤立分片，容量回到提交前基线。
- **部分提交后失败（`partial-commit` / `commit-confirm`）**：`S0、S1` 已在目标节点 durable
  确认，确认 `S2` 时超时。回滚后拓扑恢复为提交前源版本；本次已确认的目标副本被标记为
  `orphaned-pending`（**孤立待清理，不是已恢复**），仍计入物理容量；执行「清理孤立分片」后
  回收容量。
- **完整提交（`success`）**：全部分片确认后切换目标拓扑并校验摘要。

回滚边界与引用保护：

- 回滚只处置本次运行 `runId` 创建的目标侧产物（`TargetArtifact`），不触碰源检查点；
- 源检查点 `checkpoint-48200`（6 分片 / 324 GB / step 48,200）始终被训练任务
  `decoder-v4 / 18B`（`task-decoder-v4-18b`）引用，`refCount=1`，冻结步骤也不解除引用；
- 容量统计同时给出拓扑提交态（committed）与物理占用（含 staged / confirmed / orphan），
  节点级过载可见；
- 每次运行在「运行记录 · 追加式账本」中固化源与目标拓扑版本（含布局指纹）、输入检查点摘要、
  已确认分片、失败阶段与原因、回滚处置、容量快照与不变量；账本为哈希链（`RunLedger`），
  持久化到 `localStorage`，修改参数后的新运行只追加、不覆盖历史，支持导出 JSONL。

参数（目标节点数 2–8、参数分片 / 全量复制）变更后，目标拓扑版本标识与容量核验立即重算；
运行中的历史版本快照保留在对应记录中。

## 时序核验

```bash
npm run verify
```

该命令用 esbuild 打包 `scripts/verify-rollback.ts` 并以 Node 执行，复用 `src/migration.ts`
引擎，覆盖：

1. 两种失败时序下的拓扑恢复、引用关系（6/6 源分片保留）与容量统计断言；
2. 完整成功对照；
3. 参数矩阵（6P / 8P / 5P / 4R）修改参数后重验容量、状态摘要与恢复结论；
4. 20 条哈希链账本记录的完整性、载荷指纹不变性与 JSONL 落盘回读。

当前结果：**47/47 断言通过**，产物写入 `verification/`：

- `rollback-verification-report.md` / `.json` —— 中文核验报告与结构化结果；
- `run-ledger.jsonl` —— 本次核验会话的追加式运行账本；
- `ui/` —— Playwright 端到端流程截图（`scripts/e2e-smoke.mjs`，8/8 流程通过）。

浏览器端到端冒烟（可选，需自行安装 Playwright 与浏览器依赖）：

```bash
npm install --no-save playwright@1.58.0
npx playwright install chromium
npm run preview -- --host 127.0.0.1 --port 4173   # 另一个终端
node scripts/e2e-smoke.mjs
```
