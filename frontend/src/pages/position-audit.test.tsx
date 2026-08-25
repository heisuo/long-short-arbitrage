import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, expect, test, vi } from 'vitest'

import App from '../App'


const json = (body: unknown) => Promise.resolve(new Response(JSON.stringify(body), {
  status: 200,
  headers: { 'Content-Type': 'application/json' },
}))

const local = {
  long: { size: '7', average_price: '132' },
  short: { size: '7', average_price: '134' },
}

const gate = {
  long: { size: '8', entry_price: '132', mark_price: '133', margin: '4', unrealized_pnl: '1', liquidation_price: '70', leverage: '20' },
  short: { size: '7', entry_price: '134', mark_price: '133', margin: '4', unrealized_pnl: '1', liquidation_price: '170', leverage: '20' },
}

const latest = [{
  id: 3,
  run_id: 11,
  strategy_id: 1,
  environment: 'live',
  settle: 'usdt',
  contract: 'SOXL_USDT',
  observed_at: '2026-08-11T05:00:00Z',
  reason: 'position_mismatch',
  consistency_status: 'mismatch',
  safe_error_code: null,
  gate,
  local,
  open_ordinary_orders: 0,
  open_condition_orders: 1,
}]

const firstHistory = {
  items: [latest[0], {
    ...latest[0],
    id: 2,
    observed_at: '2026-08-11T04:59:00Z',
    reason: 'execution_error',
    consistency_status: 'unavailable',
    safe_error_code: 'GATE_READ_FAILED',
    gate: null,
  }],
  next_cursor: 'next-page',
}

const layers = [{
  strategy_id: 1,
  strategy_name: 'SOXL 多空套利',
  run_id: 11,
  contract: 'SOXL_USDT',
  run_status: 'running',
  updated_at: '2026-08-11T05:00:00Z',
  sides: [{
    side: 'long',
    total_remaining: '21',
    layers: [
      { batch_id: 1, sequence_no: 1, layer_no: 0, role: 'base', original_quantity: '7', remaining_quantity: '7', average_price: '132', virtual_aggregate_average_price: null, virtual_aggregate_base_quantity: null, cross_first_order_aggregate: { display_status: 'active', configured_enabled: true, runtime_status: 'enabled', opposite_side: 'short', opposite_layer_count: 1, long_layer_count: 10, short_layer_count: 1, total_layer_count: 11, selection_share: '0.045454545454545455', reference_quantity: '24', aggregate_quantity: '1', net_quantity: '23', virtual_price: '399.995', group_id: 7, group_version: 3, group_status: 'active' }, opened_at: '2026-08-11T04:00:00Z' },
      { batch_id: 2, sequence_no: 2, layer_no: 1, role: 'middle', original_quantity: '7', remaining_quantity: '7', average_price: '129', virtual_aggregate_average_price: '9.995', virtual_aggregate_base_quantity: '1', opened_at: '2026-08-11T04:30:00Z' },
      { batch_id: 3, sequence_no: 3, layer_no: 2, role: 'tail', original_quantity: '7', remaining_quantity: '7', average_price: '126', virtual_aggregate_average_price: '127.096', virtual_aggregate_base_quantity: '4', opened_at: '2026-08-11T04:45:00Z' },
    ],
  }, {
    side: 'short',
    total_remaining: '14',
    layers: [
      { batch_id: 4, sequence_no: 1, layer_no: 1, role: 'base', original_quantity: '7', remaining_quantity: '6', average_price: '134', virtual_aggregate_average_price: null, virtual_aggregate_base_quantity: null, opened_at: '2026-08-11T04:00:00Z' },
      { batch_id: 5, sequence_no: 2, layer_no: 2, role: 'tail', original_quantity: '8', remaining_quantity: '8', average_price: '137', virtual_aggregate_average_price: null, virtual_aggregate_base_quantity: null, opened_at: '2026-08-11T04:45:00Z' },
    ],
  }],
}]

afterEach(() => {
  window.history.pushState({}, '', '/')
  vi.restoreAllMocks()
})


test('position audit shows latest Gate/local comparison and event timeline', async () => {
  window.history.pushState({}, '', '/position-audit')
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/api/worker/status')) return json({ enabled: true, phase: 'observing', online: true, environment: 'live', observer_only: false })
    if (path.endsWith('/api/position-audit/latest')) return json(latest)
    if (path.endsWith('/api/position-audit/layers')) return json(layers)
    if (path.includes('/api/position-audit/history')) return json(firstHistory)
    return json({})
  }))

  render(<App />)

  expect(await screen.findByRole('heading', { name: '仓位审计' })).toBeInTheDocument()
  expect(screen.getByRole('link', { name: /仓位审计/ })).toBeInTheDocument()
  expect((await screen.findAllByText('SOXL_USDT')).length).toBeGreaterThan(0)
  expect(screen.getByText('最后仓位事件')).toBeInTheDocument()
  expect(screen.getByText('交易所实际仓位')).toBeInTheDocument()
  expect(screen.getByText('本地批次账本')).toBeInTheDocument()
  expect(screen.getAllByText('不一致').length).toBeGreaterThan(0)
  expect(screen.getAllByText('无法读取').length).toBeGreaterThan(1)
  expect(screen.getByText('GATE_READ_FAILED')).toBeInTheDocument()
  expect(screen.getByText('逐层仓位实时展示，事件历史继续永久留痕。')).toBeInTheDocument()
  expect(screen.getAllByText('滚动首单').length).toBe(2)
  expect(screen.getByText('中间层')).toBeInTheDocument()
  expect(screen.getAllByText('当前尾单').length).toBe(2)
  expect(screen.getAllByText('虚拟聚合均价').length).toBeGreaterThan(0)
  expect(screen.getAllByText('跨方向首仓聚合').length).toBeGreaterThan(0)
  expect(screen.getByText('目标多仓首仓 · 参考11层 · 比例4.55% · 聚合1张 · 虚拟聚合价 400.00')).toBeInTheDocument()
  expect(screen.getByText('127.10（聚合首单4张）')).toBeInTheDocument()
  expect(screen.getByText('10.00（聚合首单1张）')).toBeInTheDocument()
  const baseRow = screen.getAllByText('滚动首单')[0].closest('tr')
  expect(baseRow).not.toBeNull()
  expect(within(baseRow as HTMLTableRowElement).getByText('—')).toBeInTheDocument()
  const invalidTailRow = screen.getAllByText('当前尾单')[1].closest('tr')
  expect(invalidTailRow).not.toBeNull()
  expect(within(invalidTailRow as HTMLTableRowElement).getByText('不可计算')).toBeInTheDocument()
  expect(screen.queryByText('已平')).not.toBeInTheDocument()
})


test('position audit applies filters and loads the next cursor page', async () => {
  window.history.pushState({}, '', '/position-audit')
  const requested: string[] = []
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    requested.push(path)
    if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/api/worker/status')) return json({ enabled: true, phase: 'observing', online: true, environment: 'live', observer_only: false })
    if (path.endsWith('/api/position-audit/latest')) return json(latest)
    if (path.endsWith('/api/position-audit/layers')) return json(layers)
    if (path.includes('cursor=next-page')) return json({ items: [{ ...latest[0], id: 1, contract: 'BTC_USDT', consistency_status: 'matched' }], next_cursor: null })
    if (path.includes('/api/position-audit/history')) return json(firstHistory)
    return json({})
  }))
  const user = userEvent.setup()

  render(<App />)
  await screen.findByRole('heading', { name: '仓位审计' })
  await user.type(screen.getByLabelText('合约筛选'), 'SOXL_USDT')
  await user.selectOptions(screen.getByLabelText('一致性筛选'), 'mismatch')
  await user.click(screen.getByRole('button', { name: '应用筛选' }))
  await waitFor(() => expect(requested.some((path) => path.includes('contract=SOXL_USDT') && path.includes('consistency_status=mismatch'))).toBe(true))

  await user.click(screen.getByRole('button', { name: '加载更多' }))
  expect(await screen.findByText('BTC_USDT')).toBeInTheDocument()
  expect(requested.some((path) => path.includes('cursor=next-page'))).toBe(true)
})


test('position audit renders cross aggregate lifecycle states', async () => {
  window.history.pushState({}, '', '/position-audit')
  const baseCross = {
    configured_enabled: true,
    runtime_status: 'enabled',
    opposite_side: 'short',
    opposite_layer_count: 2,
    long_layer_count: 4,
    short_layer_count: 2,
    total_layer_count: 5,
    selection_share: null,
    reference_quantity: '24',
    aggregate_quantity: null,
    net_quantity: null,
    virtual_price: null,
    group_id: null,
    group_version: null,
    group_status: null,
  }
  const states = [
    { display_status: 'disabled', configured_enabled: false, runtime_status: 'disabled' },
    { display_status: 'waiting', runtime_status: 'enabled_waiting_cycle' },
    { display_status: 'draining', runtime_status: 'draining', selection_share: '0.25', aggregate_quantity: '5', net_quantity: '19', virtual_price: '123.455', group_id: 9, group_version: 4, group_status: 'draining' },
    { display_status: 'unavailable' },
  ]
  const stateLayers = states.map((state, index) => ({
    strategy_id: index + 1,
    strategy_name: `状态 ${index + 1}`,
    run_id: 100 + index,
    contract: `STATE_${index + 1}`,
    run_status: 'running',
    updated_at: '2026-08-11T05:00:00Z',
    sides: [{
      side: 'long',
      total_remaining: '24',
      layers: [{
        batch_id: 100 + index,
        sequence_no: 1,
        layer_no: 0,
        role: 'base_tail',
        original_quantity: '24',
        remaining_quantity: '24',
        average_price: '100',
        virtual_aggregate_average_price: null,
        virtual_aggregate_base_quantity: null,
        cross_first_order_aggregate: { ...baseCross, ...state },
        opened_at: '2026-08-11T04:00:00Z',
      }],
    }],
  }))
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/api/worker/status')) return json({ enabled: true, phase: 'observing', online: true, environment: 'live', observer_only: false })
    if (path.endsWith('/api/position-audit/latest')) return json([])
    if (path.endsWith('/api/position-audit/layers')) return json(stateLayers)
    if (path.includes('/api/position-audit/history')) return json({ items: [], next_cursor: null })
    return json({})
  }))

  render(<App />)

  expect(await screen.findByText('已关闭')).toBeInTheDocument()
  expect(screen.getByText('关闭收口中 · 目标多仓首仓 · 参考5层 · 比例25% · 聚合5张 · 虚拟聚合价 123.46')).toBeInTheDocument()
  expect(screen.getAllByText('不可计算')).toHaveLength(2)
})


test('position audit has a clear empty state', async () => {
  window.history.pushState({}, '', '/position-audit')
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/api/worker/status')) return json({ enabled: false, phase: 'stopped', online: false, environment: 'testnet', observer_only: true })
    if (path.endsWith('/api/position-audit/latest')) return json([])
    if (path.endsWith('/api/position-audit/layers')) return json([])
    if (path.includes('/api/position-audit/history')) return json({ items: [], next_cursor: null })
    return json({})
  }))

  render(<App />)

  expect(await screen.findByText('还没有仓位事件')).toBeInTheDocument()
  expect(screen.getByText('开仓、成交、撤单、恢复或异常发生后，这里会追加记录。')).toBeInTheDocument()
})


test('position audit shows cross-symbol profit without a virtual cross-symbol price', async () => {
  window.history.pushState({}, '', '/position-audit')
  const groupedLayers = [{
    strategy_id: 2,
    strategy_name: 'ETH_USDT',
    strategy_group_id: 7,
    strategy_group_name: '主套利组',
    run_id: 22,
    contract: 'ETH_USDT',
    run_status: 'running',
    updated_at: '2026-08-25T05:00:00Z',
    cross_symbol_aggregates: [{
      group_id: 31,
      owner_contract: 'ETH_USDT',
      source_contract: 'ETH_USDT',
      source_side: 'short',
      target_contract: 'BTC_USDT',
      target_side: 'long',
      target_loss_layers: 9,
      target_layer_count: 10,
      selection_share: '0.05',
      target_quantity: '1',
      projected_source_pnl_usdt: '2',
      projected_target_pnl_usdt: '-0.75',
      projected_combined_pnl_usdt: '1.25',
      current_profit_rate: '1.25',
      peak_profit_rate: '1.4',
      trigger_profit_rate: '1.19',
      active_tier: 1,
      realized_combined_pnl_usdt: null,
      realized_profit_rate: null,
      status: 'tracking',
      version: 2,
    }],
    sides: [],
  }]
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/api/worker/status')) return json({ enabled: true, phase: 'observing', online: true, environment: 'live', observer_only: false })
    if (path.endsWith('/api/position-audit/latest')) return json([])
    if (path.endsWith('/api/position-audit/layers')) return json(groupedLayers)
    if (path.includes('/api/position-audit/history')) return json({ items: [], next_cursor: null })
    return json({})
  }))

  render(<App />)

  expect(await screen.findByText('目标 BTC_USDT 多仓 · 参考10层 · 比例5.00% · 聚合1张')).toBeInTheDocument()
  expect(screen.getByText('跨币种聚合盈亏 1.25%')).toBeInTheDocument()
  expect(screen.queryByText(/虚拟聚合价/)).not.toBeInTheDocument()
})
