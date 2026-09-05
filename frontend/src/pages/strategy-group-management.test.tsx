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
    if (path.split('?')[0].endsWith('/strategy-groups')) return json([group])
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

test('whole-group delete is visible, refuses running groups and removes stopped group card', async () => {
  let deleted = false
  const stopped = { ...group, id: 8, name: '停止组', status: 'draft', symbols: [{ ...eth, id: 3 }] }
  setup((path, init) => {
    if (init?.method === 'DELETE') { expect(path).toBe('/api/strategy-groups/8'); deleted = true; return Promise.resolve(new Response(null, { status: 204 })) }
    if (path.split('?')[0].endsWith('/strategy-groups')) return json(deleted ? [group] : [group, stopped])
  })
  vi.spyOn(window, 'confirm').mockReturnValue(true)
  window.history.pushState({}, '', '/strategies')
  render(<App />)
  expect(await screen.findByRole('button', { name: '删除策略组 主套利组' })).toBeDisabled()
  fireEvent.click(screen.getByRole('button', { name: '删除策略组 停止组' }))
  await waitFor(() => expect(screen.queryByText('停止组')).not.toBeInTheDocument())
})

test('audit opens group directory then sends only group-scoped requests including history pagination', async () => {
  const requests: string[] = []
  setup((path) => {
    if (path.includes('/position-audit/')) {
      requests.push(path)
      if (path.includes('/history')) return json({ items: [], next_cursor: path.includes('cursor=') ? null : 'next-page' })
      return json([])
    }
  })
  window.history.pushState({}, '', '/position-audit')
  render(<App />)
  fireEvent.click(await screen.findByRole('link', { name: '查看审计 主套利组' }))
  await screen.findByLabelText('合约筛选')
  fireEvent.change(screen.getByLabelText('合约筛选'), { target: { value: 'BTC_USDT' } })
  fireEvent.click(screen.getByRole('button', { name: '应用筛选' }))
  await waitFor(() => expect(requests.some(path => path.includes('contract=BTC_USDT'))).toBe(true))
  fireEvent.click(screen.getByRole('button', { name: '加载更多' }))
  await waitFor(() => expect(requests.some(path => path.includes('cursor=next-page'))).toBe(true))
  expect(requests.length).toBeGreaterThanOrEqual(4)
  expect(requests.every(path => new URL(path, 'http://test').searchParams.get('group_id') === '7')).toBe(true)
})

test('delete refusal survives background refresh and clears after a successful retry', async () => {
  let groupReads = 0
  let attempts = 0
  const stopped = { ...group, id: 8, name: '停止组', status: 'validated', symbols: [eth] }
  setup((path, init) => {
    if (init?.method === 'DELETE') {
      attempts += 1
      return attempts === 1 ? json({ detail: '仍有待确认的账户操作' }, 409) : Promise.resolve(new Response(null, { status: 204 }))
    }
    if (path.split('?')[0].endsWith('/strategy-groups')) {
      groupReads += 1
      return json(attempts > 1 ? [] : [stopped])
    }
  })
  vi.spyOn(window, 'confirm').mockReturnValue(true)
  window.history.pushState({}, '', '/strategies')
  render(<App />)
  fireEvent.click(await screen.findByRole('button', { name: '删除策略组 停止组' }))
  expect(await screen.findByRole('alert')).toHaveTextContent('仍有待确认的账户操作')
  await waitFor(() => expect(groupReads).toBeGreaterThanOrEqual(2), { timeout: 3500 })
  expect(screen.getByRole('alert')).toHaveTextContent('仍有待确认的账户操作')
  fireEvent.click(screen.getByRole('button', { name: '删除策略组 停止组' }))
  await waitFor(() => expect(screen.queryByText('停止组')).not.toBeInTheDocument())
  expect(screen.queryByRole('alert')).not.toBeInTheDocument()
})

test('archived groups remain in audit directory but do not reappear as legacy strategies', async () => {
  setup(path => path.split('?')[0].endsWith('/strategy-groups') ? json([{ ...group, removed_at: '2026-09-04T10:00:00Z' }]) : undefined)
  window.history.pushState({}, '', '/strategies')
  const view = render(<App />)
  expect(await screen.findByText('还没有多币种策略组')).toBeInTheDocument()
  expect(screen.queryByText('兼容 BTC')).not.toBeInTheDocument()
  view.unmount()
  window.history.pushState({}, '', '/position-audit')
  render(<App />)
  expect(await screen.findByRole('link', { name: '查看审计 主套利组' })).toBeInTheDocument()
  expect(screen.getByText('已删除 · 历史保留')).toBeInTheDocument()
})

test('legacy audit entry requests only ungrouped history instead of all groups', async () => {
  const requests: string[] = []
  setup(path => {
    if (path.includes('/position-audit/')) { requests.push(path); return json(path.includes('/history') ? { items: [], next_cursor: null } : []) }
  })
  window.history.pushState({}, '', '/position-audit')
  render(<App />)
  fireEvent.click(await screen.findByRole('link', { name: '未分组旧策略审计' }))
  await screen.findByLabelText('合约筛选')
  expect(requests.length).toBeGreaterThanOrEqual(3)
  expect(requests.every(path => new URL(path, 'http://test').searchParams.get('ungrouped') === 'true')).toBe(true)
})
