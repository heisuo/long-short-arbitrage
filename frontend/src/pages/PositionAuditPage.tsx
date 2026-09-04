import { Database, ListChecks, RefreshCw, Scale, ServerCog } from 'lucide-react'
import { FormEvent, useEffect, useState } from 'react'
import { Link } from 'react-router-dom'

import { apiRequest } from '../api/client'
import { StatusBadge } from '../components/StatusBadge'


type Consistency = 'matched' | 'mismatch' | 'unavailable'
type GateSide = {
  size: string
  entry_price: string | null
  mark_price: string | null
  margin: string | null
  unrealized_pnl: string | null
  liquidation_price: string | null
  leverage: string | null
}
type LocalSide = { size: string; average_price: string | null }
type PositionAudit = {
  id: number
  run_id: number
  strategy_id: number
  environment: 'testnet' | 'live'
  settle: string
  contract: string
  observed_at: string
  reason: string
  consistency_status: Consistency
  safe_error_code: string | null
  gate: { long: GateSide; short: GateSide } | null
  local: { long: LocalSide; short: LocalSide }
  open_ordinary_orders: number
  open_condition_orders: number
}
type HistoryResponse = { items: PositionAudit[]; next_cursor: string | null }
type CrossFirstOrderAggregateAudit = {
  display_status: 'disabled' | 'waiting' | 'not_applicable' | 'active' | 'draining' | 'unavailable'
  configured_enabled: boolean
  runtime_status: 'disabled' | 'enabled_waiting_cycle' | 'enabled' | 'draining'
  opposite_side: 'long' | 'short'
  opposite_layer_count: number | null
  long_layer_count: number | null
  short_layer_count: number | null
  total_layer_count: number | null
  selection_share: string | null
  reference_quantity: string | null
  aggregate_quantity: string | null
  net_quantity: string | null
  virtual_price: string | null
  group_id: number | null
  group_version: number | null
  group_status: string | null
}
type Layer = {
  batch_id: number
  sequence_no: number
  layer_no: number
  role: 'base' | 'tail' | 'base_tail' | 'middle'
  original_quantity: string
  remaining_quantity: string
  average_price: string
  virtual_aggregate_average_price: string | null
  virtual_aggregate_base_quantity: string | null
  cross_first_order_aggregate: CrossFirstOrderAggregateAudit | null
  opened_at: string
}
type CrossSymbolAggregate = {
  group_id: number
  owner_contract: string
  source_contract: string
  source_side: 'long' | 'short'
  target_contract: string
  target_side: 'long' | 'short'
  target_loss_layers: number
  target_layer_count: number
  selection_share: string
  target_quantity: string
  projected_source_pnl_usdt: string
  projected_target_pnl_usdt: string
  projected_combined_pnl_usdt: string
  current_profit_rate: string
  peak_profit_rate: string
  trigger_profit_rate: string | null
  active_tier: number | null
  realized_combined_pnl_usdt: string | null
  realized_profit_rate: string | null
  status: string
  version: number
}
type EngineCandidateAudit = {
  candidate_id: string
  trigger_identity: string
  purpose: string
  side: string
  quantity: string
  reduce_only: boolean
  layer_no: number
  quote_sequence: number
  quote_received_at: string
  trigger_price: string | null
  bid: string | null
  ask: string | null
  interval_peak: string | null
  callback_price: string | null
  actual_layer: number | null
  share: string | null
  source_value: string | null
  target_reference_price: string | null
  quantity_before_rounding: string | null
  quantity_after_rounding: string | null
  batch_ids: string[]
  aggregate_kind: string | null
  aggregate_role: string | null
}
type EngineSideAudit = {
  side: 'long' | 'short'
  dynamic_layer: number | null
  replenishment_armed: boolean
  replenishment_peak: string | null
  replenishment_callback_price: string | null
  take_profit_tier: number | null
  take_profit_peak_rate: string
  take_profit_callback_price: string | null
}
type EngineAggregateAudit = {
  kind: 'same_symbol' | 'cross_symbol'
  aggregate_group_id: number
  source_contract: string
  source_side: 'long' | 'short'
  target_contract: string
  target_side: 'long' | 'short'
  current_rate: string | null
  dynamic_layer: number
  selection_share: string
  active_tier: number | null
  peak_rate: string
  trigger_rate: string | null
  callback_price: string | null
}
type EngineAudit = {
  mode: 'shadow' | 'rust'
  status: 'healthy' | 'shadow_mismatch' | 'failed' | 'stale' | 'not_ready'
  healthy: boolean
  promotion_eligible: boolean | null
  engine_generation: string
  observed_at: string
  ws_generation: number
  subscriptions: string[]
  evaluation_mode: 'micro_batch' | 'event_driven'
  market_event_count: number
  evaluation_count: number
  market_queue_depth: number
  market_queue_high_water: number
  market_queue_capacity: number
  queue_latency_us_p50: number
  queue_latency_us_p99: number
  queue_latency_us_max: number
  evaluation_duration_us_p50: number
  evaluation_duration_us_p99: number
  evaluation_duration_us_max: number
  last_evaluation_at: string | null
  last_evaluated_sequence: number | null
  execution_fence_open: boolean
  last_batch_at: string | null
  last_batch_events: number
  last_batch_duration_us: number
  batch_events: number
  batch_duration_us_p50: number
  batch_duration_us_p99: number
  batch_duration_us_max: number
  buffer_depth: number
  buffer_high_water: number
  bid: string | null
  ask: string | null
  quote_received_at: string | null
  dynamic_layer: number | null
  trigger_zone: string | null
  peak: string | null
  pullback_price: string | null
  side_audits: EngineSideAudit[]
  aggregate_audits: EngineAggregateAudit[]
  cross_target_contract: string | null
  cross_selection_share: string | null
  cross_current_pnl_rate: string | null
  faults: string[]
  latest_candidate: EngineCandidateAudit | null
}
type AggregationMode = 'same_direction' | 'same_contract_cross_side' | 'cross_contract'
type GroupTargetAudit = {
  contract: string
  side: 'long' | 'short'
  current_price_depth: number
  target_reference_quantity: string | null
  target_remaining_quantity: string | null
  refill_deficit: string | null
  refill_limit_price: string | null
  refill_order_status: string
}
type LayerRun = { strategy_id: number; strategy_name: string; run_id: number; contract: string; run_status: string; updated_at: string; strategy_group_id?: number | null; strategy_group_name?: string | null; cross_symbol_aggregates?: CrossSymbolAggregate[]; engine?: EngineAudit | null; engine_mode?: 'python' | 'shadow' | 'rust'; group_target?: GroupTargetAudit | null; sides: Array<{ side: 'long' | 'short'; total_remaining: string; aggregation_mode?: AggregationMode | null; layers: Layer[] }> }

function roundDecimalToTwo(value: string) {
  const match = /^(\d+)(?:\.(\d+))?$/.exec(value)
  if (!match) return null
  const fraction = (match[2] ?? '').padEnd(3, '0')
  let cents = BigInt(match[1]) * 100n + BigInt(fraction.slice(0, 2))
  if (fraction[2] >= '5') cents += 1n
  return `${cents / 100n}.${(cents % 100n).toString().padStart(2, '0')}`
}

function virtualAggregateText(layer: Layer) {
  if (layer.role === 'base' || layer.role === 'base_tail') return '—'
  if (!layer.virtual_aggregate_average_price || !layer.virtual_aggregate_base_quantity) return '不可计算'
  const averagePrice = roundDecimalToTwo(layer.virtual_aggregate_average_price)
  if (averagePrice === null) return '不可计算'
  return `${averagePrice}（聚合首单${layer.virtual_aggregate_base_quantity}张）`
}

function percentageText(value: string) {
  const percentage = Number(value) * 100
  if (!Number.isFinite(percentage) || percentage <= 0) return null
  return `${percentage.toFixed(2).replace(/\.00$/, '').replace(/(\.\d)0$/, '$1')}%`
}

function rateText(value: string) {
  const rate = Number(value)
  if (!Number.isFinite(rate)) return '不可计算'
  return `${rate.toFixed(2).replace(/\.00$/, '').replace(/(\.\d)0$/, '$1')}%`
}

function crossSymbolText(item: CrossSymbolAggregate) {
  const side = item.target_side === 'long' ? '多仓' : '空仓'
  const numericShare = Number(item.selection_share) * 100
  const share = Number.isFinite(numericShare) && numericShare > 0 ? `${numericShare.toFixed(2)}%` : '不可计算'
  return `目标 ${item.target_contract} ${side} · 参考${item.target_layer_count}层 · 比例${share} · 聚合${item.target_quantity}张`
}

function crossAggregateText(layer: Layer, side: 'long' | 'short') {
  const aggregate = layer.cross_first_order_aggregate
  if (!aggregate) return '—'
  if (aggregate.display_status === 'unavailable') return '不可计算'
  if (aggregate.display_status === 'disabled') return '已关闭'
  if (aggregate.display_status === 'not_applicable') return '聚合0张 · —'
  if (!aggregate.aggregate_quantity || !aggregate.virtual_price || !aggregate.selection_share || !aggregate.total_layer_count) {
    return aggregate.display_status === 'draining' ? '关闭收口中' : '不可计算'
  }
  const virtualPrice = roundDecimalToTwo(aggregate.virtual_price)
  const percentage = percentageText(aggregate.selection_share)
  if (virtualPrice === null || percentage === null) return '不可计算'
  const targetSide = layer.role === 'tail' ? aggregate.opposite_side : side
  const targetLabel = targetSide === 'long' ? '多仓' : '空仓'
  const value = `目标${targetLabel}首仓 · 参考${aggregate.total_layer_count}层 · 比例${percentage} · 聚合${aggregate.aggregate_quantity}张 · 虚拟聚合价 ${virtualPrice}`
  if (aggregate.display_status === 'draining') return `关闭收口中 · ${value}`
  return aggregate.display_status === 'waiting' ? `等待触发 · ${value}` : value
}

const statusPresentation: Record<Consistency, { label: string; tone: 'success' | 'warning' | 'danger' }> = {
  matched: { label: '一致', tone: 'success' },
  mismatch: { label: '不一致', tone: 'warning' },
  unavailable: { label: '无法读取', tone: 'danger' },
}

const reasonLabels: Record<string, string> = {
  startup_reconcile: '启动恢复核对',
  initial_fill: '首单成交入账',
  replenishment_fill: '补仓成交入账',
  take_profit_fill: '聚合止盈入账',
  order_reconciled: '订单状态对账',
  cycle_started: '单边循环开始',
  cycle_stopped: '单边循环停止',
  cycle_reset: '单边循环重置',
  position_mismatch: '仓位数量不一致',
  execution_error: '执行器异常前检查',
}

const displayTime = (value: string) => new Date(value).toLocaleString('zh-CN', { hour12: false })

const engineStatusPresentation: Record<EngineAudit['status'], { label: string; tone: 'success' | 'warning' | 'danger' | 'neutral' }> = {
  healthy: { label: '健康', tone: 'success' },
  shadow_mismatch: { label: '影子不匹配', tone: 'warning' },
  failed: { label: '失败', tone: 'danger' },
  stale: { label: '数据过期', tone: 'warning' },
  not_ready: { label: '未就绪', tone: 'neutral' },
}

const auditValue = (value: string | number | null) => value === null ? '—' : String(value)

const aggregationModeLabel: Record<AggregationMode, string> = {
  same_direction: '同向聚合',
  same_contract_cross_side: '同币种跨仓聚合',
  cross_contract: '跨币种聚合',
}

function GroupTargetBlock({ target }: { target: GroupTargetAudit }) {
  const targetSide = target.side === 'long' ? '多仓' : '空仓'
  return <div className="cross-symbol-audit" aria-label="策略组统一聚合目标">
    <div>
      <strong>策略组唯一聚合目标：{target.contract} {targetSide}</strong>
      <small>当前价格处于第 {target.current_price_depth} 层 · 冻结完整首仓 {auditValue(target.target_reference_quantity)} 张 · 当前剩余 {auditValue(target.target_remaining_quantity)} 张</small>
    </div>
    <div>
      <b>首仓补足缺口 {auditValue(target.refill_deficit)} 张</b>
      <small>普通 GTC 限价 {auditValue(target.refill_limit_price)} · 订单状态 {target.refill_order_status}</small>
    </div>
  </div>
}

function engineValue(value: string | number | null) {
  const text = auditValue(value)
  // Trim insignificant zeros as text: converting contract prices to Number can
  // lose precision or turn very small prices into scientific notation.
  return /^-?\d+\.\d+$/.test(text) ? text.replace(/0+$/, '').replace(/\.$/, '') : text
}

function EngineSideBlock({ side, audit }: { side: 'long' | 'short'; audit?: EngineSideAudit }) {
  const label = side === 'long' ? '多仓' : '空仓'
  return <section className={`engine-side engine-side--${side}`} aria-label={`${label}追踪`}>
    <header className="engine-side__heading">
      <h4>{label}</h4>
      {audit && <span>动态浮亏第 {auditValue(audit.dynamic_layer)} 层</span>}
    </header>
    {!audit ? <p className="engine-empty">暂无{label}追踪数据</p> : <div className="engine-side__tracking">
      <div>
        <div className="engine-track-heading"><h5>补仓追踪</h5><StatusBadge tone={audit.replenishment_armed ? 'success' : 'neutral'}>{audit.replenishment_armed ? '已进入' : '未进入'}</StatusBadge></div>
        <dl className="engine-metrics">
          <div><dt>峰值价格</dt><dd>{engineValue(audit.replenishment_peak)}</dd></div>
          <div><dt>回调下单价</dt><dd>{engineValue(audit.replenishment_callback_price)}</dd></div>
        </dl>
      </div>
      <div>
        <div className="engine-track-heading"><h5>止盈追踪</h5><StatusBadge tone={audit.take_profit_tier === null ? 'neutral' : 'success'}>{audit.take_profit_tier === null ? '未进入' : `第 ${audit.take_profit_tier} 档`}</StatusBadge></div>
        <dl className="engine-metrics">
          <div><dt>峰值收益率</dt><dd>{rateText(audit.take_profit_peak_rate)}</dd></div>
          <div><dt>回调下单价</dt><dd>{engineValue(audit.take_profit_callback_price)}</dd></div>
        </dl>
      </div>
    </div>}
  </section>
}

function EngineAuditBlock({ engine }: { engine: EngineAudit }) {
  const status = engineStatusPresentation[engine.status]
  const candidate = engine.latest_candidate
  const modeLabel = engine.mode === 'shadow' ? 'Rust 影子' : 'Rust 实盘'
  const promotion = engine.promotion_eligible === null ? '推广待定' : engine.promotion_eligible ? '可推广' : '不可推广'
  const subscriptions = engine.subscriptions.length > 0 ? engine.subscriptions.join(', ') : '—'
  const evaluationLabel = engine.evaluation_mode === 'event_driven' ? '即时求值' : '100ms 批次'
  const lastBatch = engine.last_batch_at === null
    ? `尚无${evaluationLabel}`
    : `最后${evaluationLabel} ${displayTime(engine.last_batch_at)} · 本次 ${engine.last_batch_events} 事件 / ${engine.last_batch_duration_us} μs · 累计 ${engine.batch_events} 事件 · P50 ${engine.batch_duration_us_p50} μs · P99 ${engine.batch_duration_us_p99} μs · Max ${engine.batch_duration_us_max} μs`
  const crossShare = engine.cross_selection_share === null ? '—' : percentageText(engine.cross_selection_share) ?? '不可计算'
  const crossPnl = engine.cross_current_pnl_rate === null ? '—' : rateText(engine.cross_current_pnl_rate)
  const aggregates = engine.aggregate_audits ?? []
  const compactTime = (value: string) => new Date(value).toLocaleTimeString('zh-CN', { hour12: false })

  return <section className="engine-audit" aria-label={`${modeLabel} 引擎审计`}>
    <header className="engine-audit__heading">
      <div className="engine-audit__title"><strong>{modeLabel}</strong><StatusBadge tone={status.tone}>{status.label}</StatusBadge></div>
      <span className="engine-audit__updated" title={displayTime(engine.observed_at)}>更新于 {compactTime(engine.observed_at)}</span>
    </header>
    <dl className="engine-metrics engine-audit__quotes">
      <div><dt>订阅币种</dt><dd>{subscriptions}</dd></div>
      <div><dt>买一</dt><dd>{engineValue(engine.bid)}</dd></div>
      <div><dt>卖一</dt><dd>{engineValue(engine.ask)}</dd></div>
      <div><dt>行情时间</dt><dd title={engine.quote_received_at === null ? undefined : displayTime(engine.quote_received_at)}>{engine.quote_received_at === null ? '—' : compactTime(engine.quote_received_at)}</dd></div>
    </dl>
    {!engine.execution_fence_open && <p className="engine-audit__warning">执行通道已暂停</p>}
    {engine.faults.length > 0 && <div className="engine-audit__fault" role="alert"><strong>引擎异常</strong><span>{engine.faults.join('；')}</span></div>}
    <div className="engine-audit__sides">
      {(['long', 'short'] as const).map((side) => <EngineSideBlock key={side} side={side} audit={(engine.side_audits ?? []).find((item) => item.side === side)} />)}
    </div>
    <section className="engine-aggregation" aria-label="聚合信息">
      <h4>聚合信息</h4>
      {aggregates.map((aggregate) => <div className="engine-aggregation__item" key={`${aggregate.kind}-${aggregate.aggregate_group_id}`}>
        <div className="engine-aggregation__heading">
          <strong>{aggregate.source_contract} {aggregate.source_side === 'long' ? '多仓' : '空仓'} → {aggregate.target_contract} {aggregate.target_side === 'long' ? '多仓' : '空仓'}</strong>
          <span>{aggregate.kind === 'cross_symbol' ? '跨币种聚合' : aggregate.source_side === aggregate.target_side ? '同向聚合' : '同币种跨仓聚合'} · #{aggregate.aggregate_group_id}</span>
        </div>
        <dl className="engine-metrics engine-aggregation__metrics">
          <div><dt>当前盈亏</dt><dd>{aggregate.current_rate === null ? '—' : rateText(aggregate.current_rate)}</dd></div>
          <div><dt>参考层级 / 比例</dt><dd>第 {aggregate.dynamic_layer} 层 / {percentageText(aggregate.selection_share) ?? '不可计算'}</dd></div>
          <div><dt>止盈追踪</dt><dd>{aggregate.active_tier === null ? '未进入' : `第 ${aggregate.active_tier} 档`}</dd></div>
          <div><dt>峰值收益率</dt><dd>{rateText(aggregate.peak_rate)}</dd></div>
          <div><dt>回调触发收益率</dt><dd>{aggregate.trigger_rate === null ? '—' : rateText(aggregate.trigger_rate)}</dd></div>
          <div><dt>回调下单价</dt><dd>{engineValue(aggregate.callback_price)}</dd></div>
        </dl>
      </div>)}
      {aggregates.length === 0 && (engine.cross_target_contract === null ? <p className="engine-empty">暂无聚合目标</p> : <dl className="engine-metrics engine-aggregation__metrics">
        <div><dt>跨币种目标</dt><dd>{engine.cross_target_contract}</dd></div>
        <div><dt>聚合比例</dt><dd>{crossShare}</dd></div>
        <div><dt>当前盈亏</dt><dd>{crossPnl}</dd></div>
      </dl>)}
    </section>
    <details className="engine-diagnostics">
      <summary>技术详情<span>性能、连接与历史候选</span></summary>
      <div className="engine-diagnostics__content">
        <small>代次 {engine.engine_generation} · 观测 {displayTime(engine.observed_at)} · 健康标记 {engine.healthy ? '是' : '否'}{engine.mode === 'shadow' ? ` · ${promotion}` : ''}</small>
        <small>{lastBatch}</small>
        <small>WS #{engine.ws_generation} · 订阅 {subscriptions} · 报价时间 {engine.quote_received_at === null ? '—' : displayTime(engine.quote_received_at)}</small>
        <small>缓冲 {engine.market_queue_depth}/{engine.market_queue_capacity} · 高水位 {engine.market_queue_high_water} · 排队 P99 {engine.queue_latency_us_p99} μs · 求值 P99 {engine.evaluation_duration_us_p99} μs · 栅栏 {engine.execution_fence_open ? '开放' : '关闭'}</small>
        <small>动态第 {auditValue(engine.dynamic_layer)} 层 · 触发区 {auditValue(engine.trigger_zone)} · 峰值 {engineValue(engine.peak)} · 回调下单 {engineValue(engine.pullback_price)}</small>
        <small>跨币种目标 {auditValue(engine.cross_target_contract)} · 比例 {crossShare} · 盈亏 {crossPnl}</small>
        {!candidate && <small>暂无候选</small>}
        {candidate && <div className="engine-diagnostics__candidate">
          <b>最近候选（历史证据） · {candidate.candidate_id} · {candidate.trigger_identity} · {candidate.purpose} · {candidate.side} {engineValue(candidate.quantity)} 张 · {candidate.reduce_only ? 'Reduce-only' : '可增仓'} · 第 {candidate.layer_no} 层</b>
          <small>报价 #{candidate.quote_sequence} · 触发 {engineValue(candidate.trigger_price)} · Bid {engineValue(candidate.bid)} · Ask {engineValue(candidate.ask)} · 区间峰值 {engineValue(candidate.interval_peak)} · 回调 {engineValue(candidate.callback_price)}</small>
          <small>报价时间 {displayTime(candidate.quote_received_at)} · 实际层级 {auditValue(candidate.actual_layer)} · 比例 {candidate.share === null ? '—' : percentageText(candidate.share) ?? '不可计算'} · 源价值 {engineValue(candidate.source_value)} · 目标参考价 {engineValue(candidate.target_reference_price)}</small>
          <small>舍入前 {engineValue(candidate.quantity_before_rounding)} · 舍入后 {engineValue(candidate.quantity_after_rounding)} · 批次 {candidate.batch_ids.length > 0 ? candidate.batch_ids.join(', ') : '—'} · {auditValue(candidate.aggregate_kind)} · {auditValue(candidate.aggregate_role)}</small>
        </div>}
      </div>
    </details>
  </section>
}

function EngineModeBlock({ mode }: { mode: 'python' | 'shadow' | 'rust' }) {
  const label = mode === 'python' ? 'Python' : mode === 'shadow' ? 'Rust Shadow' : 'Rust Active'
  return <div className="cross-symbol-audit" aria-label={`${label} 引擎模式`}><div><strong>{label}</strong><small>{mode === 'python' ? '当前由 Python 策略引擎计算' : 'Rust 审计数据尚未生成'}</small></div></div>
}

function GateRows({ item }: { item: PositionAudit }) {
  if (!item.gate) {
    return <div className="audit-unavailable"><ServerCog size={19} /><span>本次事件无法确认 Gate 仓位</span>{item.safe_error_code && <code>{item.safe_error_code}</code>}</div>
  }
  return <div className="audit-side-list">
    {(['long', 'short'] as const).map((side) => {
      const position = item.gate?.[side]
      return <div className="audit-side-row" key={side}>
        <strong>{side === 'long' ? '多仓' : '空仓'}</strong>
        <span>{position?.size ?? '—'} 张</span>
        <small>均价 {position?.entry_price ?? '—'} · 标记 {position?.mark_price ?? '—'}</small>
        <small>浮盈亏 {position?.unrealized_pnl ?? '—'} U · {position?.leverage ?? '—'}x</small>
      </div>
    })}
  </div>
}

function LocalRows({ item }: { item: PositionAudit }) {
  return <div className="audit-side-list">
    {(['long', 'short'] as const).map((side) => <div className="audit-side-row" key={side}>
      <strong>{side === 'long' ? '多仓' : '空仓'}</strong>
      <span>{item.local[side].size} 张</span>
      <small>批次加权均价 {item.local[side].average_price ?? '—'}</small>
      <small>普通委托 {item.open_ordinary_orders} · 条件委托 {item.open_condition_orders}</small>
    </div>)}
  </div>
}

function LatestCard({ item }: { item: PositionAudit }) {
  const status = statusPresentation[item.consistency_status]
  return <article className={`panel position-audit-card position-audit-card--${item.consistency_status}`}>
    <header className="position-audit-card__head">
      <div><span className="eyebrow">运行 #{item.run_id}</span><h2>{item.contract}</h2></div>
      <StatusBadge tone={status.tone}>{status.label}</StatusBadge>
    </header>
    <div className="position-audit-card__time"><span>最后仓位事件</span><time>{displayTime(item.observed_at)}</time><b>{reasonLabels[item.reason] ?? item.reason}</b></div>
    <div className="position-audit-compare">
      <section><h3><Database size={16} />交易所实际仓位</h3><GateRows item={item} /></section>
      <section><h3><Scale size={16} />本地批次账本</h3><LocalRows item={item} /></section>
    </div>
  </article>
}

export function PositionAuditPage({ groupId, groupName, archived = false, ungrouped = false }: { groupId?: number; groupName?: string; archived?: boolean; ungrouped?: boolean } = {}) {
  const [latest, setLatest] = useState<PositionAudit[]>([])
  const [layers, setLayers] = useState<LayerRun[]>([])
  const [history, setHistory] = useState<PositionAudit[]>([])
  const [nextCursor, setNextCursor] = useState<string | null>(null)
  const [contract, setContract] = useState('')
  const [consistency, setConsistency] = useState('')
  const [appliedContract, setAppliedContract] = useState('')
  const [appliedConsistency, setAppliedConsistency] = useState('')
  const [loading, setLoading] = useState(true)
  const [loadingMore, setLoadingMore] = useState(false)
  const [error, setError] = useState('')
  const scopedPath = (endpoint: string) => `/position-audit/${endpoint}${groupId ? `?group_id=${groupId}` : ungrouped ? '?ungrouped=true' : ''}`

  const historyPath = (cursor: string | null, contractFilter = appliedContract, statusFilter = appliedConsistency) => {
    const params = new URLSearchParams({ limit: '50' })
    if (groupId) params.set('group_id', String(groupId))
    if (ungrouped) params.set('ungrouped', 'true')
    if (contractFilter) params.set('contract', contractFilter)
    if (statusFilter) params.set('consistency_status', statusFilter)
    if (cursor) params.set('cursor', cursor)
    return `/position-audit/history?${params}`
  }

  async function refresh(contractFilter = appliedContract, statusFilter = appliedConsistency) {
    setLoading(true)
    setError('')
    try {
      const [latestRows, layerRows, timeline] = await Promise.all([
        apiRequest<PositionAudit[]>(scopedPath('latest')),
        apiRequest<LayerRun[]>(scopedPath('layers')),
        apiRequest<HistoryResponse>(historyPath(null, contractFilter, statusFilter)),
      ])
      setLatest(latestRows)
      setLayers(layerRows)
      setHistory(timeline.items)
      setNextCursor(timeline.next_cursor)
    } catch (caught) {
      setError(caught instanceof Error ? caught.message : '仓位审计读取失败')
    } finally {
      setLoading(false)
    }
  }

  useEffect(() => {
    void refresh('', '')
    let cancelled = false
    let inFlight = false
    const timer = window.setInterval(async () => {
      if (inFlight || archived) return
      inFlight = true
      try {
        const [latestRows, layerRows] = await Promise.all([
          apiRequest<PositionAudit[]>(scopedPath('latest')),
          apiRequest<LayerRun[]>(scopedPath('layers')),
        ])
        if (!cancelled) { setLatest(latestRows); setLayers(layerRows) }
      } catch { /* Preserve the last proven snapshot; manual refresh shows errors. */ }
      finally { inFlight = false }
    }, 1_000)
    return () => { cancelled = true; window.clearInterval(timer) }
  }, [])

  async function applyFilters(event: FormEvent) {
    event.preventDefault()
    const normalizedContract = contract.trim().toUpperCase()
    setContract(normalizedContract)
    setAppliedContract(normalizedContract)
    setAppliedConsistency(consistency)
    await refresh(normalizedContract, consistency)
  }

  async function loadMore() {
    if (!nextCursor) return
    setLoadingMore(true)
    setError('')
    try {
      const page = await apiRequest<HistoryResponse>(historyPath(nextCursor))
      setHistory((items) => [...items, ...page.items])
      setNextCursor(page.next_cursor)
    } catch (caught) {
      setError(caught instanceof Error ? caught.message : '更多仓位记录读取失败')
    } finally {
      setLoadingMore(false)
    }
  }

  return <main className="page position-audit-page">
    {(groupId || ungrouped) && <Link className="back-link" to="/position-audit">← 返回策略组列表</Link>}
    <div className="page-heading">
      <div><span className="eyebrow">POSITION AUDIT{groupId ? ` / 策略组 #${groupId}` : ''}</span><h1>仓位审计</h1><p>{ungrouped ? '未分组旧策略 · 不包含任何策略组的数据' : groupName ? `${groupName} · 仅展示本组数据${archived ? ' · 已删除，历史保留' : ''}` : '按业务事件保存 Gate 双向实际仓位与本地批次账本，方便复盘和核对。'}</p></div>
      <button className="button button--secondary" onClick={() => void refresh()} disabled={loading}><RefreshCw size={16} className={loading ? 'spin' : ''} />刷新记录</button>
    </div>
    <div className="security-banner position-audit-mode"><ListChecks size={19} /><div><strong>逐层仓位实时展示，事件历史继续永久留痕。</strong><p>上方逐层账本每 1 秒读取一次；下方时间线只记录成交、恢复、循环切换和异常等业务事件。</p></div></div>
    {error && <div className="form-error page-error" role="alert">{error}</div>}

    <section className="layer-audit-grid" aria-label="实时逐层仓位">
      {layers.map((run) => <article className="panel layer-audit-card" key={run.run_id}><div className="panel__heading"><div><span className="eyebrow">{run.strategy_group_id ? `策略组 #${run.strategy_group_id}` : `运行 #${run.run_id}`}</span><h2>{run.contract}</h2><p>{run.strategy_group_name ?? run.strategy_name} · 运行 #{run.run_id}</p></div><StatusBadge tone="success">实时账本</StatusBadge></div>{run.engine ? <EngineAuditBlock engine={run.engine} /> : run.engine_mode ? <EngineModeBlock mode={run.engine_mode} /> : null}{run.group_target ? <GroupTargetBlock target={run.group_target} /> : null}{(run.cross_symbol_aggregates ?? []).map((aggregate) => <div className="cross-symbol-audit" key={aggregate.group_id}><div><strong>{crossSymbolText(aggregate)}</strong><small>盈利源 {aggregate.source_contract} {aggregate.source_side === 'long' ? '多仓' : '空仓'} · 浮亏层 {aggregate.target_loss_layers} · 状态 {aggregate.status}</small></div><div><b>跨币种聚合盈亏 {rateText(aggregate.current_profit_rate)}</b><small>预计 {aggregate.projected_combined_pnl_usdt} U · 峰值 {rateText(aggregate.peak_profit_rate)}{aggregate.realized_profit_rate !== null ? ` · 实际 ${rateText(aggregate.realized_profit_rate)}` : ''}</small></div></div>)}{run.sides.map((side) => <section className="layer-side" key={side.side}><h3>{side.side === 'long' ? '多仓' : '空仓'} <small>剩余 {side.total_remaining} 张{side.aggregation_mode ? ` · ${aggregationModeLabel[side.aggregation_mode]}` : ''}</small></h3><div className="data-table-wrap"><table className="data-table layer-table"><thead><tr><th>批次</th><th>层级</th><th>角色</th><th>原始</th><th>剩余</th><th>均价</th><th>虚拟聚合均价</th><th>跨方向首仓聚合</th></tr></thead><tbody>{side.layers.map((layer) => <tr key={layer.batch_id}><td>#{layer.sequence_no}</td><td>{layer.layer_no === 0 ? '首单' : `第 ${layer.layer_no} 层`}</td><td>{({ base: '滚动首单', tail: '当前尾单', base_tail: '首尾同仓', middle: '中间层' } as const)[layer.role]}</td><td>{layer.original_quantity}</td><td>{layer.remaining_quantity}</td><td>{layer.average_price}</td><td>{virtualAggregateText(layer)}</td><td>{crossAggregateText(layer, side.side)}</td></tr>)}</tbody></table></div></section>)}</article>)}
      {layers.length === 0 && <div className="empty-state panel"><div className="empty-state__icon"><Database /></div><h3>当前没有运行中的策略仓位</h3><p>策略启动并完成多空首单后，这里会实时展示每一层。</p></div>}
    </section>

    <section className="position-audit-latest" aria-label="运行中合约最新仓位">
      {latest.map((item) => <LatestCard key={`${item.run_id}:${item.contract}`} item={item} />)}
    </section>

    <section className="panel position-audit-history">
      <div className="panel__heading"><div><span className="eyebrow">EVENT TIMELINE</span><h2>仓位事件时间线</h2></div><StatusBadge tone="neutral">{history.length} 条已加载</StatusBadge></div>
      <form className="position-audit-filters" onSubmit={applyFilters}>
        <label>合约筛选<input aria-label="合约筛选" value={contract} placeholder="例如 SOXL_USDT" onChange={(event) => setContract(event.target.value)} /></label>
        <label>一致性筛选<select aria-label="一致性筛选" value={consistency} onChange={(event) => setConsistency(event.target.value)}><option value="">全部状态</option><option value="matched">一致</option><option value="mismatch">不一致</option><option value="unavailable">无法读取</option></select></label>
        <button className="button button--primary" type="submit" disabled={loading}>应用筛选</button>
      </form>
      <div className="position-audit-timeline">
        {history.map((item) => {
          const status = statusPresentation[item.consistency_status]
          return <article className="position-audit-event" key={item.id}>
            <time>{displayTime(item.observed_at)}</time>
            <div><strong>{item.contract}</strong><small>运行 #{item.run_id} · {reasonLabels[item.reason] ?? item.reason}</small></div>
            <div className="position-audit-event__quantities"><span>Gate {item.gate ? `多 ${item.gate.long.size} / 空 ${item.gate.short.size}` : '未确认'}</span><span>本地 多 {item.local.long.size} / 空 {item.local.short.size}</span></div>
            <StatusBadge tone={status.tone}>{status.label}</StatusBadge>
            <code>{item.safe_error_code ?? '—'}</code>
          </article>
        })}
      </div>
      {loading && <div className="loading-row">正在读取仓位事件…</div>}
      {!loading && latest.length === 0 && history.length === 0 && <div className="empty-state"><div className="empty-state__icon"><ListChecks /></div><h3>还没有仓位事件</h3><p>开仓、成交、撤单、恢复或异常发生后，这里会追加记录。</p></div>}
      {nextCursor && <div className="position-audit-more"><button className="button button--secondary" onClick={() => void loadMore()} disabled={loadingMore}>{loadingMore ? '正在加载…' : '加载更多'}</button></div>}
    </section>
  </main>
}
