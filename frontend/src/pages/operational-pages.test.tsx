import { render, screen } from '@testing-library/react'
import { afterEach, expect, test, vi } from 'vitest'

import App from '../App'

const json = (body: unknown) => Promise.resolve(new Response(JSON.stringify(body), { status: 200, headers: { 'Content-Type': 'application/json' } }))

afterEach(() => { window.history.pushState({}, '', '/'); vi.restoreAllMocks() })

function auth(path: string) {
  if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
  if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
  return null
}


test('overview renders Gate account metrics and both position sides', async () => {
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    const authResult = auth(path); if (authResult) return authResult
    if (path.endsWith('/api/connections')) return json([{ id: 1, name: 'Gate', status: 'valid' }])
    if (path.endsWith('/api/worker/status')) return json({ enabled: true, phase: 'observing', online: true, environment: 'testnet', observer_only: true, active_runs: 2, active_contracts: 1, consecutive_rest_failures: 0, last_heartbeat_at: '2026-08-10T08:00:00Z', last_ws_message_at: '2026-08-10T08:00:00Z', last_rest_success_at: '2026-08-10T07:59:59Z', last_error_code: null })
    if (path.includes('/api/gate/account/summary')) return json({ total: '500.25', available: '420.5', unrealized_pnl: '12.75', position_margin: '50', order_margin: '17', in_dual_mode: true })
    if (path.includes('/api/gate/account/positions')) return json([{ symbol: 'BTC_USDT', side: 'long', size: '3', entry_price: '62000', mark_price: '62500', leverage: '20', unrealized_pnl: '7.5', liquidation_price: '59000' }])
    if (path.endsWith('/api/strategies')) return json([])
    return json({})
  }))

  render(<App />)

  expect(await screen.findByText('500.25 USDT')).toBeInTheDocument()
  expect(screen.getByText('420.5 USDT')).toBeInTheDocument()
  expect(screen.getByText('+12.75 USDT')).toBeInTheDocument()
  expect(screen.getByText('BTC_USDT')).toBeInTheDocument()
  expect(screen.getByText('多仓')).toBeInTheDocument()
  expect(screen.getByText('模拟盘观察中')).toBeInTheDocument()
  expect(screen.getByText('2 个运行 · 1 个合约')).toBeInTheDocument()
  expect(screen.getByText('仅观察，不会自动下单')).toBeInTheDocument()
})


test('worker presentation covers every safe runtime state', async () => {
  const { workerPresentation } = await import('./OverviewPage')
  const base = { enabled: true, online: true } as const
  expect(workerPresentation({ ...base, phase: 'starting' }).label).toBe('正在启动')
  expect(workerPresentation({ ...base, phase: 'reconciling' }).label).toBe('正在恢复核对')
  expect(workerPresentation({ ...base, phase: 'observing' }).label).toBe('模拟盘观察中')
  expect(workerPresentation({ ...base, phase: 'paused' }).label).toBe('观察已暂停')
  expect(workerPresentation({ ...base, phase: 'error' }).label).toBe('观察进程异常')
  expect(workerPresentation({ ...base, phase: 'stopped' }).label).toBe('已停止')
  expect(workerPresentation({ enabled: false, online: false, phase: 'stopped' }).label).toBe('观察 Worker 未启用')
  expect(workerPresentation({ enabled: true, online: false, phase: 'observing' }).label).toBe('观察 Worker 离线')
})


test('overview labels an authorized live executor without observer wording', async () => {
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    const authResult = auth(path); if (authResult) return authResult
    if (path.endsWith('/api/connections')) return json([{ id: 1, name: 'Gate Live', status: 'valid' }])
    if (path.endsWith('/api/worker/status')) return json({ enabled: true, phase: 'observing', online: true, environment: 'live', observer_only: false, active_runs: 1, active_contracts: 1, consecutive_rest_failures: 0, last_heartbeat_at: '2026-08-11T08:00:00Z', last_ws_message_at: null, last_rest_success_at: '2026-08-11T08:00:00Z', last_error_code: null })
    if (path.includes('/api/gate/account/summary')) return json({ total: '300', available: '299', unrealized_pnl: '0', position_margin: '1', order_margin: '0', in_dual_mode: true })
    if (path.includes('/api/gate/account/positions')) return json([])
    if (path.endsWith('/api/strategies')) return json([{ status: 'validated' }])
    return json({})
  }))

  render(<App />)

  expect(await screen.findByText('实盘策略运行中')).toBeInTheDocument()
  expect(screen.getByText('LIVE EXECUTION')).toBeInTheDocument()
  expect(screen.getByText('按已校验策略自动管理真实委托')).toBeInTheDocument()
  expect(screen.queryByText('仅观察，不会自动下单')).not.toBeInTheDocument()
  expect(screen.queryByText('Gate 只读模式')).not.toBeInTheDocument()
  expect(screen.getByText('Gate 实盘执行')).toBeInTheDocument()
})


test('audit page presents redacted configuration events', async () => {
  window.history.pushState({}, '', '/logs')
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    const authResult = auth(path); if (authResult) return authResult
    if (path.endsWith('/api/audit-logs')) return json([{ id: 1, event_type: 'connection.create', result: 'success', resource_type: 'api_connection', resource_id: '1', detail: { name: 'Gate TestNet' }, created_at: '2026-08-06T08:00:00Z' }])
    return json({})
  }))

  render(<App />)

  expect(await screen.findByText('连接已创建')).toBeInTheDocument()
  expect(screen.getByText('Gate TestNet')).toBeInTheDocument()
  expect(screen.getByText('成功')).toBeInTheDocument()
})
