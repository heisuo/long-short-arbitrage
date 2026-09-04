import { act, render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, expect, test, vi } from 'vitest'

import App from '../App'
import { PositionAuditPage } from './PositionAuditPage'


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
  vi.useRealTimers()
  window.history.pushState({}, '', '/')
  vi.restoreAllMocks()
})


test('position audit shows latest Gate/local comparison and event timeline', async () => {
  window.history.pushState({}, '', '/position-audit/groups/7')
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    if (path.endsWith('/api/strategy-groups/7')) return json({ id: 7, name: '测试审计组', status: 'running', symbols: [] })
    if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/api/worker/status')) return json({ enabled: true, phase: 'observing', online: true, environment: 'live', observer_only: false })
    if (path.includes('/api/position-audit/latest')) return json(latest)
    if (path.includes('/api/position-audit/layers')) return json(layers)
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
  window.history.pushState({}, '', '/position-audit/groups/7')
  const requested: string[] = []
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    if (path.endsWith('/api/strategy-groups/7')) return json({ id: 7, name: '测试审计组', status: 'running', symbols: [] })
    requested.push(path)
    if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/api/worker/status')) return json({ enabled: true, phase: 'observing', online: true, environment: 'live', observer_only: false })
    if (path.includes('/api/position-audit/latest')) return json(latest)
    if (path.includes('/api/position-audit/layers')) return json(layers)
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
  window.history.pushState({}, '', '/position-audit/groups/7')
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
    if (path.endsWith('/api/strategy-groups/7')) return json({ id: 7, name: '测试审计组', status: 'running', symbols: [] })
    if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/api/worker/status')) return json({ enabled: true, phase: 'observing', online: true, environment: 'live', observer_only: false })
    if (path.includes('/api/position-audit/latest')) return json([])
    if (path.includes('/api/position-audit/layers')) return json(stateLayers)
    if (path.includes('/api/position-audit/history')) return json({ items: [], next_cursor: null })
    return json({})
  }))

  render(<App />)

  expect(await screen.findByText('已关闭')).toBeInTheDocument()
  expect(screen.getByText('关闭收口中 · 目标多仓首仓 · 参考5层 · 比例25% · 聚合5张 · 虚拟聚合价 123.46')).toBeInTheDocument()
  expect(screen.getAllByText('不可计算')).toHaveLength(2)
})


test('position audit renders one unified target, all three modes, and GTC refill', async () => {
  window.history.pushState({}, '', '/position-audit/groups/7')
  const target = {
    contract: 'SNDK_USDT',
    side: 'long',
    current_price_depth: 11,
    target_reference_quantity: '19',
    target_remaining_quantity: '6',
    refill_deficit: '13',
    refill_limit_price: '156.33',
    refill_order_status: 'open',
  }
  const runs = [{
    strategy_id: 1,
    strategy_name: 'SNDK strategy',
    run_id: 201,
    contract: 'SNDK_USDT',
    run_status: 'running',
    updated_at: '2026-08-31T04:00:00Z',
    group_target: target,
    sides: [
      { side: 'long', total_remaining: '6', aggregation_mode: 'same_direction', layers: [] },
      { side: 'short', total_remaining: '2', aggregation_mode: 'same_contract_cross_side', layers: [] },
    ],
  }, {
    strategy_id: 2,
    strategy_name: 'SOXL strategy',
    run_id: 202,
    contract: 'SOXL_USDT',
    run_status: 'running',
    updated_at: '2026-08-31T04:00:00Z',
    group_target: target,
    sides: [
      { side: 'long', total_remaining: '3', aggregation_mode: 'cross_contract', layers: [] },
    ],
  }]
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    if (path.endsWith('/api/strategy-groups/7')) return json({ id: 7, name: '测试审计组', status: 'running', symbols: [] })
    if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/api/worker/status')) return json({ enabled: true, phase: 'observing', online: true, environment: 'live', observer_only: false })
    if (path.includes('/api/position-audit/latest')) return json([])
    if (path.includes('/api/position-audit/layers')) return json(runs)
    if (path.includes('/api/position-audit/history')) return json({ items: [], next_cursor: null })
    return json({})
  }))

  render(<App />)

  expect((await screen.findAllByText('策略组唯一聚合目标：SNDK_USDT 多仓')).length).toBe(2)
  expect(screen.getAllByText(/当前价格处于第 11 层.*冻结完整首仓 19 张.*当前剩余 6 张/)).toHaveLength(2)
  expect(screen.getAllByText(/普通 GTC 限价 156.33.*订单状态 open/)).toHaveLength(2)
  expect(screen.getByText(/剩余 6 张.*同向聚合/)).toBeInTheDocument()
  expect(screen.getByText(/剩余 2 张.*同币种跨仓聚合/)).toBeInTheDocument()
  expect(screen.getByText(/剩余 3 张.*跨币种聚合/)).toBeInTheDocument()
})


test('position audit has a clear empty state', async () => {
  window.history.pushState({}, '', '/position-audit/groups/7')
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    if (path.endsWith('/api/strategy-groups/7')) return json({ id: 7, name: '测试审计组', status: 'running', symbols: [] })
    if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/api/worker/status')) return json({ enabled: false, phase: 'stopped', online: false, environment: 'testnet', observer_only: true })
    if (path.includes('/api/position-audit/latest')) return json([])
    if (path.includes('/api/position-audit/layers')) return json([])
    if (path.includes('/api/position-audit/history')) return json({ items: [], next_cursor: null })
    return json({})
  }))

  render(<App />)

  expect(await screen.findByText('还没有仓位事件')).toBeInTheDocument()
  expect(screen.getByText('开仓、成交、撤单、恢复或异常发生后，这里会追加记录。')).toBeInTheDocument()
})


test('position audit shows cross-symbol profit without a virtual cross-symbol price', async () => {
  window.history.pushState({}, '', '/position-audit/groups/7')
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
      target_layer_count: 2,
      selection_share: '0.25',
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
    if (path.endsWith('/api/strategy-groups/7')) return json({ id: 7, name: '测试审计组', status: 'running', symbols: [] })
    if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
    if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
    if (path.endsWith('/api/worker/status')) return json({ enabled: true, phase: 'observing', online: true, environment: 'live', observer_only: false })
    if (path.includes('/api/position-audit/latest')) return json([])
    if (path.includes('/api/position-audit/layers')) return json(groupedLayers)
    if (path.includes('/api/position-audit/history')) return json({ items: [], next_cursor: null })
    return json({})
  }))

  render(<App />)

  expect(await screen.findByText('目标 BTC_USDT 多仓 · 参考2层 · 比例25.00% · 聚合1张')).toBeInTheDocument()
  expect(screen.getByText('跨币种聚合盈亏 1.25%')).toBeInTheDocument()
  expect(screen.queryByText(/虚拟聚合价/)).not.toBeInTheDocument()
})


test('engine audit separates live tracking from collapsed diagnostics without losing evidence or price precision', async () => {
  const user = userEvent.setup()
  const candidate = {
    candidate_id: 'cand-1',
    trigger_identity: 'trigger-1',
    purpose: 'take_profit',
    side: 'sell',
    quantity: '3',
    reduce_only: true,
    layer_no: 4,
    quote_sequence: 81,
    quote_received_at: '2026-08-29T05:00:00Z',
    trigger_price: '103',
    bid: '101.1',
    ask: '101.2',
    interval_peak: '104',
    callback_price: '103',
    actual_layer: 4,
    share: '0.05',
    source_value: '300',
    target_reference_price: '60000',
    quantity_before_rounding: '3.4',
    quantity_after_rounding: '3',
    batch_ids: ['10', '11'],
    aggregate_kind: 'cross_symbol',
    aggregate_role: 'source',
  }
  const engineBase = {
    healthy: false,
    promotion_eligible: false,
    engine_generation: 'gen-7',
    observed_at: '2026-08-29T05:00:01Z',
    ws_generation: 9,
    evaluation_mode: 'event_driven' as const,
    market_event_count: 12,
    evaluation_count: 12,
    market_queue_depth: 2,
    market_queue_high_water: 7,
    market_queue_capacity: 16_384,
    queue_latency_us_p50: 8,
    queue_latency_us_p99: 31,
    queue_latency_us_max: 45,
    evaluation_duration_us_p50: 21,
    evaluation_duration_us_p99: 77,
    evaluation_duration_us_max: 88,
    last_evaluation_at: '2026-08-29T05:00:00Z',
    last_evaluated_sequence: 81,
    execution_fence_open: true,
    subscriptions: ['SHADOW_USDT'],
    last_batch_at: '2026-08-29T05:00:00Z',
    last_batch_events: 3,
    last_batch_duration_us: 19,
    batch_events: 12,
    batch_duration_us_p50: 21,
    batch_duration_us_p99: 77,
    batch_duration_us_max: 88,
    buffer_depth: 2,
    buffer_high_water: 7,
    bid: '101.100000000000000000',
    ask: '101.200000000000000000',
    quote_received_at: '2026-08-29T05:00:00Z',
    dynamic_layer: null,
    trigger_zone: null,
    peak: null,
    pullback_price: null,
    side_audits: [{
      side: 'long' as const,
      dynamic_layer: 7,
      replenishment_armed: true,
      replenishment_peak: '94',
      replenishment_callback_price: '94.94',
      take_profit_tier: null,
      take_profit_peak_rate: '0',
      take_profit_callback_price: null,
    }, {
      side: 'short' as const,
      dynamic_layer: 2,
      replenishment_armed: false,
      replenishment_peak: null,
      replenishment_callback_price: null,
      take_profit_tier: 1,
      take_profit_peak_rate: '1.25',
      take_profit_callback_price: '100.230000000000000000',
    }],
    aggregate_audits: [{
      kind: 'cross_symbol' as const,
      aggregate_group_id: 9,
      source_contract: 'SHADOW_USDT',
      source_side: 'long' as const,
      target_contract: 'BTC_USDT',
      target_side: 'short' as const,
      current_rate: '1.25',
      dynamic_layer: 7,
      selection_share: '0.05',
      active_tier: 1,
      peak_rate: '2',
      trigger_rate: '1.7',
      callback_price: null,
    }],
    cross_target_contract: 'BTC_USDT',
    cross_selection_share: '0.05',
    cross_current_pnl_rate: '1.25',
    faults: ['shadow candidate differs'],
    latest_candidate: candidate,
  }
  const engineRuns = [{
    strategy_id: 1,
    strategy_name: 'Shadow strategy',
    run_id: 71,
    contract: 'SHADOW_USDT',
    run_status: 'running',
    updated_at: '2026-08-29T05:00:01Z',
    engine: { ...engineBase, mode: 'shadow', status: 'shadow_mismatch' },
    sides: [],
  }, {
    strategy_id: 2,
    strategy_name: 'Rust strategy',
    run_id: 72,
    contract: 'RUST_USDT',
    run_status: 'running',
    updated_at: '2026-08-29T05:00:01Z',
    engine: {
      ...engineBase,
      mode: 'rust',
      status: 'stale',
      promotion_eligible: null,
      engine_generation: 'gen-8',
      subscriptions: ['RUST_USDT'],
      side_audits: [],
      aggregate_audits: [],
      cross_target_contract: null,
      cross_selection_share: null,
      cross_current_pnl_rate: null,
      latest_candidate: null,
      faults: ['quote stale'],
    },
    sides: [],
  }, {
    strategy_id: 3,
    strategy_name: 'Failed strategy',
    run_id: 73,
    contract: 'FAILED_USDT',
    run_status: 'running',
    updated_at: '2026-08-29T05:00:01Z',
    engine: {
      ...engineBase,
      mode: 'rust',
      status: 'failed',
      engine_generation: 'gen-9',
      subscriptions: ['FAILED_USDT'],
      bid: '0.00000000000000012300',
      ask: '12345678901234567890.123400',
      execution_fence_open: false,
      latest_candidate: null,
      faults: ['public websocket failed'],
    },
    sides: [],
  }, {
    strategy_id: 4,
    strategy_name: 'Python strategy',
    run_id: 74,
    contract: 'PYTHON_USDT',
    run_status: 'running',
    updated_at: '2026-08-29T05:00:01Z',
    engine: null,
    engine_mode: 'python' as const,
    sides: [],
  }]
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    if (path.endsWith('/api/strategy-groups/7')) return json({ id: 7, name: '测试审计组', status: 'running', symbols: [] })
    if (path.includes('/api/position-audit/latest')) return json([])
    if (path.includes('/api/position-audit/layers')) return json(engineRuns)
    if (path.includes('/api/position-audit/history')) return json({ items: [], next_cursor: null })
    return json({})
  }))

  render(<PositionAuditPage />)

  const shadowCard = (await screen.findByRole('heading', { name: 'SHADOW_USDT' })).closest('article')
  expect(shadowCard).not.toBeNull()
  expect(within(shadowCard as HTMLElement).getByText('Rust 影子')).toBeInTheDocument()
  expect(within(shadowCard as HTMLElement).getByText('影子不匹配')).toBeInTheDocument()
  const shadowScope = within(shadowCard as HTMLElement)
  const diagnostics = shadowScope.getByText('技术详情').closest('details')!
  expect(diagnostics).not.toHaveAttribute('open')
  expect(shadowScope.getByText(/代次 gen-7/)).not.toBeVisible()
  expect(shadowScope.getByRole('alert')).toHaveTextContent('shadow candidate differs')
  expect(shadowScope.getByRole('alert').closest('details')).toBeNull()
  expect(shadowScope.getByText('101.1')).toBeVisible()
  expect(shadowScope.getByText('101.2')).toBeVisible()
  const longTracking = shadowScope.getByRole('region', { name: '多仓追踪' })
  expect(longTracking).toHaveTextContent('动态浮亏第 7 层')
  expect(within(longTracking).getByText('补仓追踪').parentElement).toHaveTextContent('已进入')
  expect(within(longTracking).getByText('峰值价格').parentElement).toHaveTextContent('94')
  expect(within(longTracking).getAllByText('回调下单价')[0].parentElement).toHaveTextContent('94.94')
  const shortTracking = shadowScope.getByRole('region', { name: '空仓追踪' })
  expect(within(shortTracking).getByText('补仓追踪').parentElement).toHaveTextContent('未进入')
  expect(within(shortTracking).getByText('止盈追踪').parentElement).toHaveTextContent('第 1 档')
  expect(within(shortTracking).getByText('100.23')).toBeVisible()
  const aggregation = shadowScope.getByRole('region', { name: '聚合信息' })
  expect(aggregation).toHaveTextContent('SHADOW_USDT 多仓 → BTC_USDT 空仓')
  expect(aggregation).toHaveTextContent('1.25%')
  expect(aggregation).toHaveTextContent('5%')
  await user.click(shadowScope.getByText('技术详情'))
  expect(diagnostics).toHaveAttribute('open')
  expect(within(shadowCard as HTMLElement).getByText(/代次 gen-7.*健康标记 否.*不可推广/)).toBeInTheDocument()
  expect(within(shadowCard as HTMLElement).getByText(/最后即时求值.*本次 3 事件 \/ 19.*累计 12 事件.*P50 21.*P99 77.*Max 88/)).toBeInTheDocument()
  expect(within(diagnostics).getByText(/WS #9.*订阅 SHADOW_USDT/)).toBeVisible()
  expect(within(shadowCard as HTMLElement).getByText(/缓冲 2\/16384.*高水位 7.*排队 P99 31.*求值 P99 77.*栅栏 开放/)).toBeInTheDocument()
  expect(within(shadowCard as HTMLElement).getByText(/动态第 — 层.*触发区 —.*峰值 —.*回调下单 —/)).toBeInTheDocument()
  expect(within(shadowCard as HTMLElement).getByText(/最近候选（历史证据）.*cand-1.*trigger-1.*take_profit.*sell 3 张.*Reduce-only/)).toBeInTheDocument()
  expect(within(shadowCard as HTMLElement).getByText(/报价 #81.*触发 103.*Bid 101.1.*Ask 101.2.*区间峰值 104.*回调 103/)).toBeInTheDocument()
  expect(within(shadowCard as HTMLElement).getByText(/实际层级 4.*比例 5%.*源价值 300.*目标参考价 60000/)).toBeInTheDocument()
  expect(within(shadowCard as HTMLElement).getByText(/舍入前 3.4.*舍入后 3.*批次 10, 11.*cross_symbol.*source/)).toBeInTheDocument()
  await user.click(shadowScope.getByText('技术详情'))
  expect(diagnostics).not.toHaveAttribute('open')

  const rustCard = screen.getByRole('heading', { name: 'RUST_USDT' }).closest('article')
  expect(rustCard).not.toBeNull()
  expect(within(rustCard as HTMLElement).getByText('Rust 实盘')).toBeInTheDocument()
  expect(within(rustCard as HTMLElement).getByText('数据过期')).toBeInTheDocument()
  expect(within(rustCard as HTMLElement).queryByText('推广待定')).not.toBeInTheDocument()
  expect(within(rustCard as HTMLElement).getByText('暂无聚合目标')).toBeVisible()
  expect(within(rustCard as HTMLElement).getByText('暂无多仓追踪数据')).toBeVisible()
  expect(within(rustCard as HTMLElement).getByText('暂无候选')).not.toBeVisible()

  const failedCard = screen.getByRole('heading', { name: 'FAILED_USDT' }).closest('article')
  expect(failedCard).not.toBeNull()
  expect(within(failedCard as HTMLElement).getByText('失败')).toBeInTheDocument()
  expect(within(failedCard as HTMLElement).getByText('0.000000000000000123')).toBeVisible()
  expect(within(failedCard as HTMLElement).getByText('12345678901234567890.1234')).toBeVisible()
  expect(within(failedCard as HTMLElement).getByText('执行通道已暂停')).toBeVisible()

  const pythonCard = screen.getByRole('heading', { name: 'PYTHON_USDT' }).closest('article')
  expect(pythonCard).not.toBeNull()
  expect(within(pythonCard as HTMLElement).getByText('Python')).toBeInTheDocument()
  expect(within(pythonCard as HTMLElement).getByText('当前由 Python 策略引擎计算')).toBeInTheDocument()
})


test('position audit keeps engine polling at exactly 1000ms', async () => {
  vi.useFakeTimers()
  let layerRequests = 0
  let latestRequests = 0
  let historyRequests = 0
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    if (path.endsWith('/api/strategy-groups/7')) return json({ id: 7, name: '测试审计组', status: 'running', symbols: [] })
    if (path.includes('/api/position-audit/layers')) {
      layerRequests += 1
      return json([])
    }
    if (path.includes('/api/position-audit/latest')) {
      latestRequests += 1
      return json([])
    }
    if (path.includes('/api/position-audit/history')) {
      historyRequests += 1
      return json({ items: [], next_cursor: null })
    }
    return json({})
  }))

  render(<PositionAuditPage />)
  await act(async () => { await vi.advanceTimersByTimeAsync(0) })
  expect(layerRequests).toBe(1)
  expect(latestRequests).toBe(1)
  expect(historyRequests).toBe(1)

  await act(async () => { await vi.advanceTimersByTimeAsync(999) })
  expect(layerRequests).toBe(1)
  expect(latestRequests).toBe(1)
  expect(historyRequests).toBe(1)

  await act(async () => { await vi.advanceTimersByTimeAsync(1) })
  expect(layerRequests).toBe(2)
  expect(latestRequests).toBe(2)
  expect(historyRequests).toBe(1)
})
