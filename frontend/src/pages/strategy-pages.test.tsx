import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, expect, test, vi } from 'vitest'

import App from '../App'


function json(body: unknown, status = 200) {
  return Promise.resolve(new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } }))
}

afterEach(() => {
  window.history.pushState({}, '', '/')
  vi.restoreAllMocks()
})


test('new strategy contains the approved 30 layers and only aggregate take profit', async () => {
  window.history.pushState({}, '', '/strategies/new')
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/api/connections')) return json([{ id: 1, name: 'Gate TestNet', environment: 'testnet', status: 'valid' }])
    if (path.includes('/api/gate/contracts')) return json({ is_stale: false, synced_at: '2026-08-06T08:00:00Z', items: [{ symbol: 'BTC_USDT', status: 'trading', leverage_max: '100' }] })
    return json({})
  }))

  render(<App />)

  expect(await screen.findByRole('heading', { name: '新建量化策略' })).toBeInTheDocument()
  expect(screen.getByText('完整尾单 + 计划首仓张数')).toBeInTheDocument()
  expect(screen.getByText('50% ÷ N，四舍五入，最低 1 张')).toBeInTheDocument()
  expect(screen.getByText(/虚拟组合只用于计算移动止盈/)).toBeInTheDocument()
  expect(screen.getByText('第 30 单')).toBeInTheDocument()
  expect(screen.getByText('50%')).toBeInTheDocument()
  expect(screen.getByText('1.67%')).toBeInTheDocument()
  expect(screen.getAllByText('0.5%').length).toBeGreaterThanOrEqual(30)
  expect(screen.getByText('1.5% / 回撤 15%')).toBeInTheDocument()
  expect(screen.getByText('4% / 回撤 10%')).toBeInTheDocument()
  expect(screen.getByText('多空两侧首单均由 1B 增加至 2B，后续补仓倍数不变')).toBeInTheDocument()
  expect(screen.getByRole('checkbox', { name: '跨方向首仓聚合' })).not.toBeChecked()
  expect(screen.queryByText('明确单边后，逆势侧增加 1B 首单基准仓位')).not.toBeInTheDocument()
  expect(screen.queryByText('尾单独立止盈')).not.toBeInTheDocument()
  expect(screen.queryByText('全仓均价止盈')).not.toBeInTheDocument()
})


test('local preview displays fixed 30B 31B and 32B before save', async () => {
  window.history.pushState({}, '', '/strategies/new')
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/api/connections')) return json([{ id: 1, name: 'Gate', environment: 'live', status: 'valid' }])
    if (path.includes('/api/gate/contracts')) return json({ is_stale: false, synced_at: null, items: [{ symbol: 'BTC_USDT', status: 'trading', leverage_max: '100' }] })
    return json({})
  }))

  render(<App />)

  expect((await screen.findAllByText('30B')).length).toBeGreaterThanOrEqual(2)
  expect(screen.getByText('31B')).toBeInTheDocument()
  expect(screen.getByText('32B')).toBeInTheDocument()
  expect(screen.getByText('80 USDT')).toBeInTheDocument()
  expect(screen.getByText('1,600 USDT')).toBeInTheDocument()
})


test('risk preview follows the configured maximum layer count', async () => {
  const user = userEvent.setup()
  window.history.pushState({}, '', '/strategies/new')
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/api/connections')) return json([{ id: 1, name: 'Gate', environment: 'live', status: 'valid' }])
    if (path.includes('/api/gate/contracts')) return json({ is_stale: false, synced_at: null, items: [{ symbol: 'BTC_USDT', status: 'trading', leverage_max: '100' }] })
    return json({})
  }))

  render(<App />)
  const maxLayers = await screen.findByLabelText('最大补仓层数')
  await user.clear(maxLayers)
  await user.type(maxLayers, '5')

  expect(screen.getByText('5B')).toBeInTheDocument()
  expect(screen.getByText('6B')).toBeInTheDocument()
  expect(screen.getByText('7B')).toBeInTheDocument()
  expect(screen.getByText('17.5 USDT')).toBeInTheDocument()
})


test('existing strategy loads into the editor and saves with PATCH', async () => {
  const fetchMock = vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
    const path = String(input)
    if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/api/connections')) return json([{ id: 2, name: 'Gate Live', environment: 'live', status: 'valid' }])
    if (path.endsWith('/api/strategies/7') && !init?.method) return json({
      id: 7,
      name: 'SUI 双开配置',
      api_connection_id: 2,
      symbol: 'SUI_USDT',
      cycle_mode: 'cycle',
      leverage: '10',
      base_margin_usdt: '5',
      opening_double_enabled: false,
      cross_first_order_aggregate_enabled: true,
      max_layers: 20,
      risk_warning_layer: 8,
      replenishment_rules: defaultRulesForTest(),
      take_profit_tiers: [
        { tier_no: 1, activation_profit_rate: '1.5', peak_drawdown_rate: '15' },
        { tier_no: 2, activation_profit_rate: '2.2', peak_drawdown_rate: '10' },
        { tier_no: 3, activation_profit_rate: '3.5', peak_drawdown_rate: '10' },
        { tier_no: 4, activation_profit_rate: '4', peak_drawdown_rate: '10' },
      ],
    })
    if (path.includes('/api/gate/contracts')) return json({ is_stale: false, synced_at: null, items: [{ symbol: 'SUI_USDT', status: 'trading', leverage_max: '100' }] })
    if (path.endsWith('/api/strategies/7') && init?.method === 'PATCH') return json({ id: 7 })
    if (path.endsWith('/api/strategies')) return json([])
    return json({})
  })
  vi.stubGlobal('fetch', fetchMock)
  window.history.pushState({}, '', '/strategies/7')

  render(<App />)

  expect(await screen.findByRole('heading', { name: '编辑量化策略' })).toBeInTheDocument()
  expect(await screen.findByDisplayValue('SUI 双开配置')).toBeInTheDocument()
  expect(screen.getByRole('checkbox', { name: '跨方向首仓聚合' })).toBeChecked()
  expect(screen.getByText(/只聚合多空中补仓层数更多一侧的滚动首仓/)).toBeInTheDocument()
  expect(screen.getByText(/按该侧当前总层数计算 50% ÷ N（最低 1 张）/)).toBeInTheDocument()
  await screen.findByRole('option', { name: 'SUI_USDT' })
  expect(screen.getByRole('button', { name: '保存修改' })).toBeInTheDocument()
  fireEvent.submit(document.getElementById('strategy-form') as HTMLFormElement)

  await waitFor(() => expect(fetchMock).toHaveBeenCalledWith('/api/strategies/7', expect.objectContaining({ method: 'PATCH' })))
})


test('running strategy only applies base margin to future positions', async () => {
  const fetchMock = vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
    const path = String(input)
    if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/api/connections')) return json([{ id: 2, name: 'Gate Live', environment: 'live', status: 'valid' }])
    if (path.endsWith('/api/strategies/7') && !init?.method) return json({
      id: 7,
      name: 'SOXL 多空套利',
      api_connection_id: 2,
      symbol: 'SOXL_USDT',
      cycle_mode: 'cycle',
      leverage: '20',
      base_margin_usdt: '0.5',
      opening_double_enabled: false,
      cross_first_order_aggregate_enabled: false,
      max_layers: 30,
      risk_warning_layer: 10,
      status: 'running',
      replenishment_rules: defaultRulesForTest(),
      take_profit_tiers: [
        { tier_no: 1, activation_profit_rate: '1.5', peak_drawdown_rate: '15' },
        { tier_no: 2, activation_profit_rate: '2.2', peak_drawdown_rate: '10' },
        { tier_no: 3, activation_profit_rate: '3.5', peak_drawdown_rate: '10' },
        { tier_no: 4, activation_profit_rate: '4', peak_drawdown_rate: '10' },
      ],
    })
    if (path.includes('/api/gate/contracts')) return json({ is_stale: false, synced_at: null, items: [{ symbol: 'SOXL_USDT', status: 'trading', leverage_max: '100' }] })
    if (path.endsWith('/api/strategies/7/base-margin') && init?.method === 'PATCH') return json({ id: 7, base_margin_usdt: '1.5' })
    if (path.endsWith('/api/strategies/7/cross-first-order-aggregate') && init?.method === 'PATCH') {
      const enabled = JSON.parse(String(init.body)).enabled
      return enabled
        ? json({ strategy_id: 7, enabled: true, run_id: 11, run_version: 2, runtime_status: 'enabled_waiting_cycle' })
        : json({ detail: '存在状态未确定的订单，请稍后重试' }, 409)
    }
    if (path.endsWith('/api/strategies')) return json([])
    return json({})
  })
  vi.stubGlobal('fetch', fetchMock)
  window.history.pushState({}, '', '/strategies/7')

  render(<App />)

  expect(await screen.findByText('仅影响之后的新首单和补单，已有仓位不会改变。')).toBeInTheDocument()
  expect(screen.getByLabelText('策略名称')).toBeDisabled()
  expect(screen.getByLabelText('API 连接')).toBeDisabled()
  expect(screen.getByLabelText('杠杆倍数')).toBeDisabled()
  expect(screen.getByLabelText('最大补仓层数')).toBeDisabled()
  const crossAggregate = screen.getByRole('checkbox', { name: '跨方向首仓聚合' })
  expect(crossAggregate).toBeEnabled()
  expect(crossAggregate).not.toBeChecked()
  const baseMargin = screen.getByLabelText('单边首单保证金')
  expect(baseMargin).toBeEnabled()
  expect(screen.queryByRole('button', { name: '保存并运行' })).not.toBeInTheDocument()

  fireEvent.click(crossAggregate)
  await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
    '/api/strategies/7/cross-first-order-aggregate',
    expect.objectContaining({ method: 'PATCH', body: JSON.stringify({ enabled: true }) }),
  ))
  expect(screen.getByText('已打开，等待下一轮首仓')).toBeInTheDocument()
  fireEvent.click(crossAggregate)
  expect(await screen.findByText('存在状态未确定的订单，请稍后重试')).toBeInTheDocument()
  expect(crossAggregate).toBeChecked()

  fireEvent.change(baseMargin, { target: { value: '1.5' } })
  expect(screen.getByRole('button', { name: '应用到未来仓位' })).toBeEnabled()
  fireEvent.submit(document.getElementById('strategy-form') as HTMLFormElement)

  await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
    '/api/strategies/7/base-margin',
    expect.objectContaining({ method: 'PATCH', body: JSON.stringify({ base_margin_usdt: 1.5 }) }),
  ))
})

function defaultRulesForTest() {
  return Array.from({ length: 30 }, (_, index) => ({
    layer_no: index + 1,
    quantity_multiple: '1',
    price_gap_rate: String(index < 3 ? 2 : index < 11 ? 3 : index < 18 ? 4 : index < 24 ? 5 : 6),
    callback_rate: '0.5',
  }))
}


test('new strategy group sends multiple symbols with independent risk and roles', async () => {
  const user = userEvent.setup()
  const submission: { value: Record<string, unknown> | null } = { value: null }
  const fetchMock = vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
    const path = String(input)
    if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/api/connections')) return json([{ id: 2, name: 'Gate Live', environment: 'live', status: 'valid' }])
    if (path.includes('/api/gate/contracts')) return json({
      is_stale: false,
      synced_at: null,
      items: [
        { symbol: 'BTC_USDT', status: 'trading', leverage_max: '100' },
        { symbol: 'ETH_USDT', status: 'trading', leverage_max: '100' },
      ],
    })
    if (path.endsWith('/api/strategy-groups') && init?.method === 'POST') {
      submission.value = JSON.parse(String(init.body))
      return json({ id: 9 })
    }
    return json([])
  })
  vi.stubGlobal('fetch', fetchMock)
  window.history.pushState({}, '', '/strategy-groups/new')

  render(<App />)

  expect(await screen.findByRole('heading', { name: '新建多币种策略组' })).toBeInTheDocument()
  await user.click(await screen.findByRole('checkbox', { name: '选择 BTC_USDT' }))
  await user.click(screen.getByRole('checkbox', { name: '选择 ETH_USDT' }))
  await user.clear(screen.getByLabelText('ETH_USDT 杠杆'))
  await user.type(screen.getByLabelText('ETH_USDT 杠杆'), '12')
  await user.clear(screen.getByLabelText('ETH_USDT 首单保证金'))
  await user.type(screen.getByLabelText('ETH_USDT 首单保证金'), '3.5')
  await user.click(screen.getByLabelText('BTC_USDT 可作聚合目标'))
  fireEvent.submit(document.getElementById('strategy-group-form') as HTMLFormElement)

  await waitFor(() => expect(submission.value).not.toBeNull())
  const submitted = submission.value as Record<string, unknown>
  const symbols = submitted.symbols as Array<Record<string, unknown>>
  expect(symbols).toEqual([
    expect.objectContaining({ contract: 'BTC_USDT', leverage: 20, base_margin_usdt: 2.5, target_enabled: false }),
    expect.objectContaining({ contract: 'ETH_USDT', leverage: 12, base_margin_usdt: 3.5, target_enabled: true }),
  ])
  expect((submitted.replenishment_rules as unknown[])).toHaveLength(30)
  expect((submitted.take_profit_tiers as unknown[])).toHaveLength(4)
})
