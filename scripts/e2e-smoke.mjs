/**
 * 浏览器端到端冒烟：用 Playwright 驱动构建后的 Workbench，
 * 核验两种失败时序的 UI 流程、孤立标记、参数重验与账本持久化。
 *
 * 前置（本机无系统浏览器库时）：
 *   npm install --no-save playwright@1.58.0
 *   npx playwright install chromium
 *   并把缺失的 .deb 依赖解包到本地前缀，通过 LD_LIBRARY_PATH 注入（见项目核验记录）。
 * 运行：node scripts/e2e-smoke.mjs   （先启动 npm run preview -- --host 127.0.0.1 --port 4173）
 */
import { chromium } from 'playwright'
import { mkdirSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const SHOT_DIR = resolve(ROOT, 'verification/ui')
mkdirSync(SHOT_DIR, { recursive: true })

const BASE = process.env.E2E_BASE ?? 'http://127.0.0.1:4173/'
const SHELL = process.env.PW_HEADLESS_SHELL ?? '/home/node/.cache/ms-playwright/chromium_headless_shell-1208/chrome-linux/headless_shell'
const LIB_PATH = '/tmp/chromelibs/root/usr/lib/aarch64-linux-gnu:/tmp/chromelibs/root/lib/aarch64-linux-gnu'

const results = []
function step(name, fn) {
  return fn().then(() => {
    results.push({ name, pass: true })
    console.log(`✓ ${name}`)
  }).catch((error) => {
    results.push({ name, pass: false, detail: String(error?.message ?? error) })
    console.error(`✗ ${name}\n  ${error?.message ?? error}`)
  })
}

const browser = await chromium.launch({
  executablePath: SHELL,
  headless: true,
  args: ['--no-sandbox', '--disable-dev-shm-usage', '--disable-gpu', '--disable-setuid-sandbox'],
  env: { ...process.env, LD_LIBRARY_PATH: `${LIB_PATH}:${process.env.LD_LIBRARY_PATH ?? ''}` },
})
const context = await browser.newContext({ viewport: { width: 1440, height: 1000 }, locale: 'zh-CN' })
const page = await context.newPage()

const consoleErrors = []
const pageErrors = []
page.on('console', (msg) => {
  if (msg.type() === 'error') consoleErrors.push(msg.text())
})
page.on('pageerror', (error) => pageErrors.push(String(error)))

try {
  await step('页面加载且无渲染异常', async () => {
    await page.goto(BASE, { waitUntil: 'networkidle' })
    await page.getByRole('heading', { name: /弹性检查点迁移与提交回滚/ }).waitFor({ timeout: 15000 })
    await page.waitForSelector('.empty-ledger', { timeout: 5000 })
    await page.screenshot({ path: resolve(SHOT_DIR, 'ui-01-initial.png'), fullPage: true })
  })

  await step('时序 B（默认部分提交失败）自动推进到失败', async () => {
    const selected = await page.locator('.seg-btn.seg-partial-commit').getAttribute('aria-selected')
    if (selected !== 'true') throw new Error('默认时序应为部分提交失败')
    await page.locator('.page-head .primary').click()
    await page.locator('#schedule .lab-btn.rollback').waitFor({ state: 'visible', timeout: 25000 })
    await page.waitForFunction(() => document.body.innerText.includes('commit-confirm'), null, { timeout: 8000 })
    const label = await page.locator('.metrics .metric').nth(3).locator('.metric-word').innerText()
    if (!label.includes('部分提交失败')) throw new Error(`恢复结论指标异常: ${label}`)
    await page.screenshot({ path: resolve(SHOT_DIR, 'ui-02-partial-failed.png'), fullPage: true })
  })

  await step('B 回滚：拓扑恢复 + S0/S1 标记孤立待清理（非恢复）', async () => {
    await page.waitForSelector('.record-card .lab-btn.rollback', { timeout: 8000 })
    const awaitingCardButtons = await page.locator('.record-card .lab-btn.rollback').count()
    if (awaitingCardButtons !== 1) throw new Error(`失败待回滚时记录卡应显示 1 个回滚入口，实际 ${awaitingCardButtons}`)
    await page.locator('#schedule .lab-btn.rollback').click()
    await page.waitForSelector('#topology .art-badge.art-orphan', { timeout: 10000 })
    await page.waitForFunction(() => document.querySelectorAll('#restore table .art-badge.art-orphan').length === 2, null, { timeout: 8000 })
    const gridOrphans = await page.locator('#topology .shard-live.art-orphan').count()
    if (gridOrphans !== 2) throw new Error(`拓扑网格孤立行应为 2，实际 ${gridOrphans}`)
    await page.waitForFunction(() => document.querySelectorAll('.record-card .lab-btn.rollback').length === 0, null, { timeout: 8000 })
    const recordCard = page.locator('.record-card').first()
    await recordCard.waitFor({ timeout: 8000 })
    const cardText = await recordCard.innerText()
    for (const needle of ['MR-0001', '部分提交失败', '已回滚', '孤立待清理', 'TOPO-SRC-4P-', 'TOPO-TGT-4P-', 'checkpoint-48200', 'commit-confirm', 'S0', 'S1']) {
      if (!cardText.includes(needle)) throw new Error(`记录卡片缺少字段: ${needle}`)
    }
    await page.screenshot({ path: resolve(SHOT_DIR, 'ui-03-rolled-back-partial.png'), fullPage: true })
  })

  await step('B 清理孤立分片并基于源检查点恢复训练', async () => {
    await page.locator('#schedule .lab-btn.warn').click()
    await page.waitForFunction(() => document.querySelectorAll('#topology .art-badge.art-cleaned').length === 2, null, { timeout: 8000 })
    await page.locator('#schedule .lab-btn.ok').click()
    await page.waitForFunction(() => document.body.innerText.includes('训练已恢复'), null, { timeout: 8000 })
    const chain = await page.locator('.chain-chip').innerText()
    if (!chain.includes('完整')) throw new Error(`哈希链状态异常: ${chain}`)
    await page.screenshot({ path: resolve(SHOT_DIR, 'ui-04-cleaned-resumed.png'), fullPage: true })
  })

  await step('刷新页面后历史运行记录仍在（localStorage 追加账本）', async () => {
    await page.waitForTimeout(600)
    await page.reload({ waitUntil: 'networkidle' })
    await page.getByRole('heading', { name: /弹性检查点迁移与提交回滚/ }).waitFor()
    await page.waitForSelector('.record-card', { timeout: 8000 })
    const cards = await page.locator('.record-card').count()
    if (cards < 1) throw new Error('刷新后记录丢失')
    const ledgerText = await page.locator('.top-ledger').innerText()
    if (!/账本\s*\d+\s*条\s*·\s*链\s*完整/.test(ledgerText)) throw new Error(`顶栏账本状态异常: ${ledgerText}`)
    await page.screenshot({ path: resolve(SHOT_DIR, 'ui-05-reload-history.png'), fullPage: true })
  })

  await step('时序 A（提交前失败）回滚后无孤立、临时分片全部撤销', async () => {
    await page.locator('.seg-btn.seg-pre-commit').click()
    await page.locator('.page-head .primary').click()
    await page.locator('#schedule .lab-btn.rollback').waitFor({ state: 'visible', timeout: 25000 })
    await page.waitForFunction(() => document.body.innerText.includes('commit-prepare'), null, { timeout: 8000 })
    await page.locator('#schedule .lab-btn.rollback').click()
    await page.waitForFunction(() => document.querySelectorAll('#restore table .art-badge.art-discarded').length === 6, null, { timeout: 8000 })
    const orphanBadges = await page.locator('#restore table .art-badge.art-orphan').count()
    if (orphanBadges !== 0) throw new Error(`提交前时序不应有孤立徽标，实际 ${orphanBadges}`)
    const cards = page.locator('.record-card')
    await cards.first().waitFor()
    const newest = await cards.first().innerText()
    for (const needle of ['MR-0002', '提交前失败', 'commit-prepare', '[] 无']) {
      if (!newest.includes(needle)) throw new Error(`最新记录缺少: ${needle}`)
    }
    await page.screenshot({ path: resolve(SHOT_DIR, 'ui-06-pre-commit-rollback.png'), fullPage: true })
  })

  await step('修改参数为 6 节点后重验容量并产生新记录（旧记录保留）', async () => {
    await page.locator('button[aria-label="增加节点"]').click()
    await page.locator('button[aria-label="增加节点"]').click()
    await page.waitForFunction(() => document.querySelector('.ver-chip.tgt')?.textContent?.includes('TGT-6P-'), null, { timeout: 5000 })
    const capChip = await page.locator('.cap-chip.ok').first().innerText()
    if (!capChip.includes('324/576')) throw new Error(`目标容量核验文本异常: ${capChip}`)
    await page.locator('.seg-btn.seg-partial-commit').click()
    await page.locator('.page-head .primary').click()
    await page.locator('#schedule .lab-btn.rollback').waitFor({ state: 'visible', timeout: 25000 })
    await page.locator('#schedule .lab-btn.rollback').click()
    await page.waitForFunction(() => document.querySelectorAll('#topology .node').length === 6, null, { timeout: 8000 })
    await page.waitForFunction(() => document.querySelectorAll('#topology .shard-live.art-orphan').length === 2, null, { timeout: 8000 })
    const cards = page.locator('.record-card')
    const count = await cards.count()
    if (count !== 3) throw new Error(`应有 3 张历史记录卡，实际 ${count}`)
    const newest = await cards.first().innerText()
    if (!newest.includes('MR-0003') || !newest.includes('TOPO-TGT-6P-')) throw new Error('新参数运行记录版本不正确')
    const oldest = await cards.last().innerText()
    if (!oldest.includes('MR-0001') || !oldest.includes('TOPO-TGT-4P-')) throw new Error('最早历史记录被新结果覆盖')
    await page.screenshot({ path: resolve(SHOT_DIR, 'ui-07-params-6p.png'), fullPage: true })
  })

  await step('浏览器无未捕获运行时错误', async () => {
    const realErrors = pageErrors.filter((e) => !/ResizeObserver|Failed to load resource/.test(e))
    if (realErrors.length) throw new Error(realErrors.join('\n'))
    const badConsole = consoleErrors.filter((e) => !/favicon|Failed to load resource|404/.test(e))
    if (badConsole.length) throw new Error(badConsole.join('\n'))
  })
} finally {
  await context.close()
  await browser.close()
}

const failed = results.filter((r) => !r.pass)
console.log(`\nE2E ${results.length - failed.length}/${results.length} 流程通过；截图见 verification/ui/`)
if (failed.length) {
  console.error('失败流程:', failed.map((r) => r.name).join('；'))
  process.exitCode = 1
}
