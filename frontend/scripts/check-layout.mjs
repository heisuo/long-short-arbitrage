// Local-only browser QA. All API data is synthetic; no trading requests are sent.
// PLAYWRIGHT_MODULE may point to a bundled Playwright installation.
import assert from 'node:assert/strict'
import { createRequire } from 'node:module'
import { mkdir } from 'node:fs/promises'
import { resolve } from 'node:path'

const require = createRequire(import.meta.url)
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || 'playwright')
const origin = process.env.PREVIEW_URL || 'http://127.0.0.1:5175'
assert(['127.0.0.1', 'localhost'].includes(new URL(origin).hostname), 'Use a local preview only')
const out = resolve(process.env.SCREENSHOT_DIR || 'artifacts/layout')
await mkdir(out, { recursive: true })
const now = '2026-09-05T12:00:00Z'
const symbol = { id: 1, strategy_id: 11, contract: 'SOXL_USDT', leverage: '20', base_margin_usdt: '1.5', lifecycle_state: 'running', replenishment_enabled: true, source_enabled: true, target_enabled: true, removed_at: null }
const stopped = { ...symbol, id: 2, strategy_id: 12, contract: 'BNB_USDT', lifecycle_state: 'stopped' }
const group = { id: 7, name: '主套利组', api_connection_id: 1, status: 'running', config_version: 2, version: 2, cross_symbol_aggregate_enabled: true, symbols: [symbol, stopped], replenishment_rules: [{ layer_no: 1, quantity_multiple: '1', price_gap_rate: '2', callback_rate: '0.5' }], take_profit_tiers: [{ tier_no: 1, activation_profit_rate: '1.5', peak_drawdown_rate: '15' }] }
const groups = [group, { ...group, id: 8, name: '备用策略组', status: 'draft', symbols: [stopped] }]
const engine = {
  mode: 'rust', status: 'healthy', healthy: true, promotion_eligible: true,
  engine_generation: 'engine-fixture-0123456789abcdef0123456789', observed_at: now,
  ws_generation: 1, evaluation_mode: 'event_driven', market_event_count: 12131, evaluation_count: 12131,
  market_queue_depth: 0, market_queue_high_water: 84, market_queue_capacity: 16384,
  queue_latency_us_p50: 0, queue_latency_us_p99: 0, queue_latency_us_max: 12,
  evaluation_duration_us_p50: 46, evaluation_duration_us_p99: 177, evaluation_duration_us_max: 378,
  last_evaluation_at: now, last_evaluated_sequence: 12131, execution_fence_open: true,
  subscriptions: ['SOXL_USDT'], last_batch_at: now, last_batch_events: 4, last_batch_duration_us: 73,
  batch_events: 12131, batch_duration_us_p50: 46, batch_duration_us_p99: 177, batch_duration_us_max: 378,
  buffer_depth: 0, buffer_high_water: 84, bid: '109.170000000000000000', ask: '109.180000000000000000', quote_received_at: now,
  dynamic_layer: 11, trigger_zone: 'waiting', peak: null, pullback_price: null,
  side_audits: [
    { side: 'long', dynamic_layer: 11, replenishment_armed: true, replenishment_peak: '108.9', replenishment_callback_price: '109.44', take_profit_tier: null, take_profit_peak_rate: '1.02', take_profit_callback_price: null },
    { side: 'short', dynamic_layer: 2, replenishment_armed: false, replenishment_peak: null, replenishment_callback_price: null, take_profit_tier: 1, take_profit_peak_rate: '2.1', take_profit_callback_price: '109.51' },
  ], aggregate_audits: [], cross_target_contract: null, cross_selection_share: null, cross_current_pnl_rate: null, faults: [], latest_candidate: null,
}
const layers = [{ strategy_id: 11, strategy_name: 'SOXL 多空套利', run_id: 12, contract: 'SOXL_USDT', run_status: 'running', updated_at: now, engine,
  sides: ['long', 'short'].map((side, index) => ({ side, total_remaining: '137', layers: [
    { batch_id: index * 2 + 1, sequence_no: 1, layer_no: 0, role: 'base', original_quantity: '20', remaining_quantity: '13', average_price: '156.33', virtual_aggregate_average_price: null, virtual_aggregate_base_quantity: null, opened_at: now },
    { batch_id: index * 2 + 2, sequence_no: 2, layer_no: 1, role: 'tail', original_quantity: '124', remaining_quantity: '124', average_price: '108.17', virtual_aggregate_average_price: '109.12', virtual_aggregate_base_quantity: '1', opened_at: now },
  ] })) }]
const local = Object.fromEntries(['long', 'short'].map(side => [side, { size: '137', average_price: '109.17' }]))
const gate = Object.fromEntries(['long', 'short'].map(side => [side, { size: '137', entry_price: '109.17', mark_price: '109.18', margin: '30', unrealized_pnl: '0.12', liquidation_price: '60', leverage: '20' }]))
const latest = [{ id: 1, run_id: 12, strategy_id: 11, environment: 'live', settle: 'usdt', contract: 'SOXL_USDT', observed_at: now, reason: 'periodic', consistency_status: 'matched', safe_error_code: null, gate, local, open_ordinary_orders: 0, open_condition_orders: 1 }]

function fixture(path, signedIn) {
  if (path === '/api/auth/status') return { initialized: true, authenticated: signedIn }
  if (path === '/api/auth/session') return { authenticated: signedIn, csrf_token: 'fixture-only' }
  if (path === '/api/worker/status') return { enabled: true, phase: 'observing', online: true, environment: 'live', observer_only: false, active_runs: 1, active_contracts: 1, updated_at: now, error: null }
  if (path === '/api/connections') return [{ id: 1, name: 'Gate 主账户', status: 'valid', environment: 'live', api_key_masked: 'fixture••••', permission_summary: '只读权限', last_tested_at: now, created_at: now }]
  if (path === '/api/gate/account/summary') return { total: '500.25', available: '420.5', unrealized_pnl: '12.75', position_margin: '50', order_margin: '17', in_dual_mode: true }
  if (path === '/api/gate/account/positions') return ['long', 'short'].map(side => ({ symbol: 'SOXL_USDT', side, size: '137', entry_price: '109.17', mark_price: '109.18', leverage: '20', unrealized_pnl: '0.12', liquidation_price: '60' }))
  if (path === '/api/notifications/settings') return { configured: true, enabled: true, token_masked: 'fixture••••', transaction_enabled: true, network_enabled: true, risk_enabled: true, service_enabled: true, quiet_minutes: 5, version: 2, last_request_at: now, last_request_status: 'sent', last_message_id: null }
  if (path === '/api/statistics/arbitrage') return { period: 'current_cycle', rows: [{ strategy_id: 11, strategy_name: 'SOXL 多空套利', strategy_group_id: 7, strategy_group_name: '主套利组', symbol: 'SOXL_USDT', gross_realized_pnl: '4.35', fees: '0.15', net_arbitrage_pnl: '4.2', aggregate_exit_count: 8, cross_symbol_source_exit_count: 0, cross_symbol_target_exit_count: 0, calculation_complete: true }] }
  if (path === '/api/statistics/arbitrage/daily') return { range: '7d', timezone: 'Asia/Shanghai', calculation_complete: true, points: Array.from({ length: 7 }, (_, i) => ({ date: `2026-09-0${i + 1}`, daily_net_arbitrage_pnl: String(i % 3 - 0.5), cumulative_net_arbitrage_pnl: String(i / 2) })) }
  if (path === '/api/statistics/position-records') return { items: [{ id: 1, strategy_id: 11, strategy_name: 'SOXL 多空套利', strategy_group_id: 7, strategy_group_name: '主套利组', run_id: 12, symbol: 'SOXL_USDT', side: 'long', action: 'close', purpose: 'take_profit', quantity: '1', price: '109.17', fee: '0.01', occurred_at: now, cross_symbol_aggregate_group_id: null, cross_symbol_role: null, cross_symbol_peer_contract: null }] }
  if (path === '/api/audit-logs') return [{ id: 1, event_type: 'connection.create', result: 'success', resource_type: 'api_connection', resource_id: '1', detail: { name: 'Gate 主账户' }, created_at: now }]
  if (path === '/api/strategy-groups/7') return group
  if (path === '/api/strategy-groups') return groups
  if (path === '/api/strategies') return [symbol, stopped].map(s => ({ id: s.strategy_id, name: s.contract, symbol: s.contract }))
  if (path === '/api/position-audit/layers') return layers
  if (path === '/api/position-audit/latest') return latest
  if (path === '/api/position-audit/history') return { items: latest, next_cursor: null }
  if (path === '/api/gate/contracts') return { items: ['SOXL_USDT', 'BNB_USDT', 'BTC_USDT', 'ETH_USDT'].map(symbol => ({ symbol, status: 'trading', leverage_max: '100' })), is_stale: false, synced_at: now }
  return []
}

const browser = await chromium.launch({ headless: true, executablePath: process.env.CHROMIUM_EXECUTABLE || chromium.executablePath() })
const failures = []
try {
  for (const width of [1440, 1024, 390, 320]) {
    const page = await browser.newPage({ viewport: { width, height: 1000 }, locale: 'zh-CN' })
    let signedIn = true
    page.on('pageerror', error => { failures.push(`${width}: ${error.message}`); console.error(error.message) })
    await page.route('**/*', route => {
      const url = new URL(route.request().url())
      if (url.origin !== origin) return route.abort()
      if (!url.pathname.startsWith('/api/')) return route.continue()
      assert.equal(route.request().method(), 'GET', 'Visual QA must not submit account actions')
      return route.fulfill({ json: fixture(url.pathname, signedIn) })
    })
    for (const [name, path, ready] of [
      ['overview', '/', '.position-table-wrap td'],
      ['strategies', '/strategies', '.strategy-group-card'],
      ['editor', '/strategy-groups/7', '.group-symbol-editor'],
      ['legacy-editor', '/strategies/new', '.preview-card'],
      ['audit', '/position-audit/groups/7', '.engine-audit'],
      ['audit-groups', '/position-audit', '.audit-group-card'],
      ['connections', '/connections', '.connection-card'],
      ['contracts', '/contracts', '.data-table td'],
      ['statistics', '/statistics', '.statistics-card'],
      ['records', '/position-records', '.data-table td'],
      ['notifications', '/notifications', '.notification-token-state'],
      ['logs', '/logs', '.log-row'],
      ['security', '/security', '.security-password-form'],
    ]) {
      await page.goto(origin + path)
      await page.locator(ready).first().waitFor({ timeout: 10000 }).catch(async error => { console.error(await page.locator('body').innerText()); throw error })
      await page.evaluate(() => document.fonts.ready)
      const checks = await page.evaluate(() => {
        const sizes = [...document.querySelectorAll('.data-table td, .layer-table td')].map(el => parseFloat(getComputedStyle(el).fontSize))
        const sidebar = getComputedStyle(document.querySelector('.sidebar'))
        const rgb = sidebar.backgroundColor.match(/\d+/g)?.slice(0, 3).map(Number) || []
        return {
          overflow: document.documentElement.scrollWidth - innerWidth,
          tableReadable: sizes.every(size => size >= 13),
          sidebarLight: rgb.length === 3 && rgb.every(channel => channel > 220),
        }
      })
      for (const [check, ok] of Object.entries({ noPageOverflow: checks.overflow <= 1, tableReadable: checks.tableReadable, sidebarLight: checks.sidebarLight })) {
        if (!ok) failures.push(`${name} ${width}: ${check} (${JSON.stringify(checks)})`)
      }
      if (name === 'strategies') {
        assert(await page.getByRole('button', { name: '删除策略组 主套利组' }).isDisabled())
        assert(await page.getByRole('button', { name: '删除策略组 备用策略组' }).isEnabled())
        assert(await page.getByRole('button', { name: '一键平仓', exact: true }).isEnabled())
      }
      if (name === 'audit') {
        assert.equal(await page.locator('.engine-diagnostics').getAttribute('open'), null)
        await page.locator('.engine-diagnostics summary').click()
        assert.notEqual(await page.locator('.engine-diagnostics').getAttribute('open'), null)
        await page.locator('.engine-diagnostics summary').click()
      }
      if (width === 1440 || width === 390) {
        await page.evaluate(() => scrollTo(0, 0))
        await page.screenshot({ path: resolve(out, `${name}-${width}.png`), fullPage: true })
      }
    }
    if (width < 780) {
      await page.getByRole('button', { name: '打开菜单' }).click()
      assert(await page.locator('.sidebar--open').isVisible())
      await page.getByRole('navigation', { name: '主导航' }).getByRole('link', { name: '量化策略' }).click()
      await page.locator('.strategy-group-card').first().waitFor()
      assert.equal(await page.locator('.sidebar--open').count(), 0)
    }
    signedIn = false
    await page.goto(origin)
    await page.locator('.login-card').waitFor()
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1))
    const focusContrast = await page.locator('.login-card input').evaluate(input => {
      input.focus()
      const style = getComputedStyle(input)
      const [r, g, b, alpha = 1] = style.outlineColor.match(/[\d.]+/g).map(Number)
      const linear = [r, g, b].map(channel => (channel * alpha + 255 * (1 - alpha)) / 255).map(channel => channel <= .04045 ? channel / 12.92 : ((channel + .055) / 1.055) ** 2.4)
      return parseFloat(style.outlineWidth) >= 2 ? 1.05 / (linear[0] * .2126 + linear[1] * .7152 + linear[2] * .0722 + .05) : 0
    })
    if (focusContrast < 3) failures.push(`login ${width}: focus contrast ${focusContrast.toFixed(2)} < 3`)
    if (width === 1440 || width === 390) await page.screenshot({ path: resolve(out, `login-${width}.png`) })
    await page.close()
  }
  assert.deepEqual(failures, [], 'Layout/readability regression')
  console.log('PASS: 13 pages at 1440/1024/390/320px, login, mobile navigation, audit details and action guards; no API writes.')
} finally {
  await browser.close()
}
