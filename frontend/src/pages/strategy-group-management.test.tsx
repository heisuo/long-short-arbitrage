import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, expect, test, vi } from 'vitest'
import App from '../App'

const json = (body: unknown, status = 200) => Promise.resolve(new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } }))
const btc = { id: 1, strategy_id: 11, contract: 'BTC_USDT', leverage: '20', base_margin_usdt: '2.5', lifecycle_state: 'running', replenishment_enabled: true, source_enabled: true, target_enabled: true, removed_at: null }
const eth = { ...btc, id: 2, strategy_id: 12, contract: 'ETH_USDT', lifecycle_state: 'stopped' }
const group = { id: 7, name: '主套利组', api_connection_id: 1, status: 'running', cross_symbol_aggregate_enabled: true, symbols: [btc, eth], replenishment_rules: [{ layer_no: 1, quantity_multiple: '1', price_gap_rate: '2', callback_rate: '0.5' }], take_profit_tiers: [{ tier_no: 1, activation_profit_rate: '1.5', peak_drawdown_rate: '15' }] }
const catalog = ['BTC_USDT', 'ETH_USDT', 'SOXL_USDT', ...Array.from({ length: 200 }, (_, i) => `TEST${i}_USDT`)].map(symbol => ({ symbol, status: 'trading', leverage_max: '100' }))

function setup(extra?: (path: string, init?: RequestInit) => Promise<Response> | undefined) {
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
    const path = String(input)
    const custom = extra?.(path, init)
    if (custom) return custom
    if (path.endsWith('/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/connections')) return json([{ id: 1, name: 'Gate', status: 'valid' }])
    if (path.includes('/gate/contracts')) return json({ items: catalog, is_stale: false, synced_at: '2026-09-04T08:00:00Z' })
    if (path.endsWith('/strategy-groups/7')) return json(group)
    if (path.endsWith('/strategy-groups')) return json([group])
    if (path.endsWith('/strategies')) return json([{ id: 11, name: '兼容 BTC', symbol: 'BTC_USDT' }, { id: 12, name: '兼容 ETH', symbol: 'ETH_USDT' }])
    return json([])
  }))
  window.history.pushState({}, '', '/strategy-groups/7')
}

afterEach(() => vi.unstubAllGlobals())

test('search covers the entire catalog and adding to running group sends no unchanged patches or start', async () => {
  const writes: Array<{ path: string; body: Record<string, unknown> }> = []
  setup((path, init) => {
    if (init?.method && init.method !== 'GET') {
      writes.push({ path, body: JSON.parse(String(init.body || '{}')) })
      return json({ ...eth, id: 3, contract: 'TEST199_USDT' })
    }
  })
  render(<App />)
  const search = await screen.findByRole('searchbox', { name: '搜索 Gate 合约' })
  fireEvent.change(search, { target: { value: 'test199' } })
  fireEvent.click(await screen.findByLabelText('选择 TEST199_USDT'))
  expect(screen.getByLabelText('BTC_USDT 杠杆')).toBeDisabled()
  expect(screen.getByLabelText('BTC_USDT 首单保证金')).toBeDisabled()
  fireEvent.submit(document.getElementById('strategy-group-form')!)
  await waitFor(() => expect(writes).toHaveLength(1))
  expect(writes[0]).toEqual({ path: '/api/strategy-groups/7/symbols', body: expect.objectContaining({ contract: 'TEST199_USDT' }) })
  expect(await screen.findByText(/保存成功/)).toBeInTheDocument()
})

test('removal stays in group page, preserves other edits and running symbol cannot be removed', async () => {
  const deletes: string[] = []
  setup((path, init) => {
    if (init?.method === 'DELETE') { deletes.push(path); return Promise.resolve(new Response(null, { status: 204 })) }
  })
  vi.spyOn(window, 'confirm').mockReturnValue(true)
  render(<App />)
  expect(await screen.findByRole('button', { name: '移除 BTC_USDT' })).toBeDisabled()
  fireEvent.change(screen.getByLabelText('策略组名称'), { target: { value: '尚未保存名称' } })
  fireEvent.click(screen.getByRole('button', { name: '移除 ETH_USDT' }))
  await waitFor(() => expect(screen.queryByLabelText('ETH_USDT 首单保证金')).not.toBeInTheDocument())
  expect(screen.getByLabelText('策略组名称')).toHaveValue('尚未保存名称')
  expect(deletes).toEqual(['/api/strategy-groups/7/symbols/2'])
})

test('group list never duplicates members as legacy strategies', async () => {
  setup()
  window.history.pushState({}, '', '/strategies')
  render(<App />)
  expect(await screen.findByText('主套利组')).toBeInTheDocument()
  expect(screen.queryByRole('link', { name: '编辑 兼容 BTC' })).not.toBeInTheDocument()
  expect(screen.queryByText('旧版单币种配置')).not.toBeInTheDocument()
})

test('start refuses unsaved role changes instead of starting the old configuration', async () => {
  const commands: string[] = []
  setup((path, init) => {
    if (init?.method === 'POST') { commands.push(path); return json({ ...eth, lifecycle_state: 'start_requested' }) }
  })
  render(<App />)
  fireEvent.click(await screen.findByLabelText('ETH_USDT 可作盈利源'))
  fireEvent.click(screen.getByRole('button', { name: '启动' }))
  expect(await screen.findByRole('alert')).toHaveTextContent('先保存')
  expect(commands).toEqual([])
})
