import { ArrowLeft, Check, Play, Save, ShieldAlert } from 'lucide-react'
import { FormEvent, useEffect, useState } from 'react'
import { Link, useNavigate, useParams } from 'react-router-dom'

import { apiRequest } from '../api/client'
import { useAuth } from '../auth/AuthProvider'
import { ReplenishmentTable } from '../components/ReplenishmentTable'
import { RiskPreview } from '../components/RiskPreview'
import { TakeProfitTiers } from '../components/TakeProfitTiers'
import { DEFAULT_TIERS, defaultRules, ReplenishmentRule, TakeProfitTier } from '../domain/strategyDefaults'

type Connection = { id: number; name: string; status: string }
type Contract = { symbol: string; status: string; leverage_max: string }
type StrategyDetail = {
  id: number
  name: string
  api_connection_id: number
  symbol: string
  cycle_mode: string
  leverage: string | number
  base_margin_usdt: string | number
  opening_double_enabled: boolean
  cross_first_order_aggregate_enabled: boolean
  max_layers: number
  risk_warning_layer: number
  status: string
  replenishment_rules: Array<Record<keyof ReplenishmentRule, string | number>>
  take_profit_tiers: Array<Record<keyof TakeProfitTier, string | number>>
}

export function StrategyEditorPage() {
  const { csrfToken } = useAuth()
  const navigate = useNavigate()
  const { strategyId } = useParams()
  const isEditing = Boolean(strategyId)
  const [connections, setConnections] = useState<Connection[]>([])
  const [contracts, setContracts] = useState<Contract[]>([])
  const [rules, setRules] = useState(defaultRules())
  const [tiers, setTiers] = useState(DEFAULT_TIERS)
  const [form, setForm] = useState({ name: '默认多空双开策略', api_connection_id: 0, symbol: '', cycle_mode: 'single', leverage: 20, base_margin_usdt: 2.5, opening_double_enabled: true, cross_first_order_aggregate_enabled: false, max_layers: 30, risk_warning_layer: 10 })
  const [saving, setSaving] = useState(false)
  const [crossToggleSaving, setCrossToggleSaving] = useState(false)
  const [crossRuntimeStatus, setCrossRuntimeStatus] = useState<string | null>(null)
  const [error, setError] = useState('')
  const [strategyStatus, setStrategyStatus] = useState<string | null>(null)
  const activeMode = strategyStatus === 'start_requested' || strategyStatus === 'running'

  useEffect(() => {
    apiRequest<Connection[]>('/connections').then((items) => {
      const valid = items.filter((item) => item.status === 'valid')
      setConnections(valid)
      if (valid[0]) setForm((current) => current.api_connection_id ? current : ({ ...current, api_connection_id: valid[0].id }))
    }).catch((caught) => setError(caught instanceof Error ? caught.message : '连接读取失败'))
  }, [])

  useEffect(() => {
    if (!strategyId) return
    apiRequest<StrategyDetail>(`/strategies/${strategyId}`).then((strategy) => {
      setForm({
        name: strategy.name,
        api_connection_id: strategy.api_connection_id,
        symbol: strategy.symbol,
        cycle_mode: strategy.cycle_mode,
        leverage: Number(strategy.leverage),
        base_margin_usdt: Number(strategy.base_margin_usdt),
        opening_double_enabled: strategy.opening_double_enabled,
        cross_first_order_aggregate_enabled: strategy.cross_first_order_aggregate_enabled,
        max_layers: strategy.max_layers,
        risk_warning_layer: strategy.risk_warning_layer,
      })
      setRules(strategy.replenishment_rules.map((rule) => ({
        layer_no: Number(rule.layer_no),
        quantity_multiple: Number(rule.quantity_multiple),
        price_gap_rate: Number(rule.price_gap_rate),
        callback_rate: Number(rule.callback_rate),
      })))
      setTiers(strategy.take_profit_tiers.map((tier) => ({
        tier_no: Number(tier.tier_no),
        activation_profit_rate: Number(tier.activation_profit_rate),
        peak_drawdown_rate: Number(tier.peak_drawdown_rate),
      })))
      setStrategyStatus(strategy.status)
    }).catch((caught) => setError(caught instanceof Error ? caught.message : '策略读取失败'))
  }, [strategyId])

  useEffect(() => {
    if (!form.api_connection_id) return
    apiRequest<{ items: Contract[] }>(`/gate/contracts?connection_id=${form.api_connection_id}`).then((data) => {
      const tradable = data.items.filter((item) => item.status === 'trading')
      setContracts(tradable)
      if (tradable[0]) setForm((current) => ({ ...current, symbol: current.symbol || tradable[0].symbol }))
    }).catch((caught) => setError(caught instanceof Error ? caught.message : '合约读取失败'))
  }, [form.api_connection_id])

  async function save(event: FormEvent) {
    event.preventDefault()
    const shouldRun = ((event.nativeEvent as SubmitEvent).submitter as HTMLButtonElement | null)?.value === 'run'
    if (!form.api_connection_id || !form.symbol) return setError('请先选择有效 API 连接并同步合约')
    setSaving(true)
    setError('')
    try {
      const path = activeMode ? `/strategies/${strategyId}/base-margin` : isEditing ? `/strategies/${strategyId}` : '/strategies'
      const body = activeMode
        ? { base_margin_usdt: form.base_margin_usdt }
        : { ...form, replenishment_rules: rules, take_profit_tiers: tiers }
      const saved = await apiRequest<{ id: number }>(path, {
        method: isEditing ? 'PATCH' : 'POST', csrfToken,
        body: JSON.stringify(body),
      })
      if (shouldRun) {
        await apiRequest(`/strategies/${saved.id}/start`, { method: 'POST', csrfToken })
      }
      navigate('/strategies')
    } catch (caught) {
      setError(caught instanceof Error ? caught.message : '策略保存失败')
    } finally { setSaving(false) }
  }

  async function updateCrossAggregate(enabled: boolean) {
    if (!activeMode) {
      setForm((current) => ({ ...current, cross_first_order_aggregate_enabled: enabled }))
      return
    }
    const previous = form.cross_first_order_aggregate_enabled
    setForm((current) => ({ ...current, cross_first_order_aggregate_enabled: enabled }))
    setCrossToggleSaving(true)
    setError('')
    try {
      const response = await apiRequest<{ runtime_status: string }>(`/strategies/${strategyId}/cross-first-order-aggregate`, {
        method: 'PATCH', csrfToken,
        body: JSON.stringify({ enabled }),
      })
      setCrossRuntimeStatus(response.runtime_status)
    } catch (caught) {
      setForm((current) => ({ ...current, cross_first_order_aggregate_enabled: previous }))
      setError(caught instanceof Error ? caught.message : '跨方向首仓聚合切换失败')
    } finally {
      setCrossToggleSaving(false)
    }
  }

  const crossRuntimeLabel = crossToggleSaving
    ? '正在切换…'
    : crossRuntimeStatus === 'enabled_waiting_cycle'
      ? '已打开，等待下一轮首仓'
      : crossRuntimeStatus === 'draining'
        ? '已关闭，正在安全收口已有聚合'
        : form.cross_first_order_aggregate_enabled
          ? (activeMode ? '已启用' : '保存后启用')
          : '默认关闭，不参与现有首仓与补仓聚合'

  return <main className="page editor-page"><div className="editor-heading"><div><Link to="/strategies" className="back-link"><ArrowLeft size={16} />返回策略列表</Link><h1>{isEditing ? '编辑量化策略' : '新建量化策略'}</h1><p>{activeMode ? '仅影响之后的新首单和补单，已有仓位不会改变。' : '保存只更新配置；“保存并运行”会校验参数并向执行器提交启动请求。'}</p></div><div><span className="draft-state"><span />{activeMode ? '运行中配置' : '策略配置'}</span><button type="submit" form="strategy-form" className={activeMode ? 'button button--primary' : 'button button--secondary'} disabled={saving}><Save size={16} />{saving ? '正在应用…' : activeMode ? '应用到未来仓位' : isEditing ? '保存修改' : '保存策略'}</button>{!activeMode && <button type="submit" value="run" form="strategy-form" className="button button--primary" disabled={saving}><Play size={16} />保存并运行</button>}</div></div>
    {error && <div className="form-error page-error">{error}</div>}
    <form id="strategy-form" onSubmit={save} className="editor-layout"><div className="editor-sections">
      <section className="config-section"><div className="config-section__heading"><div><span className="section-index">01</span><div><h2>基础配置</h2><p>一个策略绑定一个 Gate 连接和一个 USDT 永续合约。</p></div></div></div><div className="form-grid"><label>策略名称<input disabled={activeMode} value={form.name} onChange={(event) => setForm({ ...form, name: event.target.value })} /></label><label>API 连接<select disabled={activeMode} value={form.api_connection_id || ''} onChange={(event) => setForm({ ...form, api_connection_id: Number(event.target.value), symbol: '' })}><option value="">请选择</option>{connections.map((item) => <option value={item.id} key={item.id}>{item.name}</option>)}</select></label><label>永续合约<select disabled={activeMode} value={form.symbol} onChange={(event) => setForm({ ...form, symbol: event.target.value })}><option value="">请选择</option>{contracts.map((item) => <option key={item.symbol}>{item.symbol}</option>)}</select></label><label>策略周期<select disabled={activeMode} value={form.cycle_mode} onChange={(event) => setForm({ ...form, cycle_mode: event.target.value })}><option value="single">单次策略</option><option value="cycle">循环策略</option></select></label><label>杠杆倍数<div className="unit-input"><input aria-label="杠杆倍数" disabled={activeMode} type="number" min="1" value={form.leverage} onChange={(event) => setForm({ ...form, leverage: Number(event.target.value) })} /><span>x</span></div></label><label>单边首单保证金<div className="unit-input"><input aria-label="单边首单保证金" type="number" min="0.01" step="0.1" value={form.base_margin_usdt} onChange={(event) => setForm({ ...form, base_margin_usdt: Number(event.target.value) })} /><span>USDT</span></div></label></div><label className="toggle-row"><span><strong>开仓加倍</strong><small>多空两侧首单均由 1B 增加至 2B，后续补仓倍数不变</small></span><input disabled={activeMode} type="checkbox" checked={form.opening_double_enabled} onChange={(event) => setForm({ ...form, opening_double_enabled: event.target.checked })} /><i /></label><label className="toggle-row"><span><strong>跨方向首仓聚合</strong><small><b>{crossRuntimeLabel}</b>；只聚合多空中补仓层数更多一侧的滚动首仓；按该侧当前总层数计算 50% ÷ N（最低 1 张），层数变化后安全撤单重建</small></span><input aria-label="跨方向首仓聚合" disabled={crossToggleSaving} type="checkbox" checked={form.cross_first_order_aggregate_enabled} onChange={(event) => void updateCrossAggregate(event.target.checked)} /><i /></label><div className="fixed-direction"><Check />方向固定为多空双开（both），一期不提供单向模式。</div></section>
      <ReplenishmentTable rules={rules} onChange={setRules} disabled={activeMode} />
      <TakeProfitTiers tiers={tiers} onChange={setTiers} disabled={activeMode} />
      <section className="config-section"><div className="config-section__heading"><div><span className="section-index">04</span><div><h2>风险限制</h2><p>达到预警层只提示风险，不会自动执行止损。</p></div></div></div><div className="form-grid"><label>最大补仓层数<input disabled={activeMode} type="number" min="1" max="30" value={form.max_layers} onChange={(event) => setForm({ ...form, max_layers: Number(event.target.value) })} /></label><label>高风险提示层<input disabled={activeMode} type="number" min="1" max="30" value={form.risk_warning_layer} onChange={(event) => setForm({ ...form, risk_warning_layer: Number(event.target.value) })} /></label></div><div className="danger-box"><ShieldAlert /><div><strong>配置校验不是资金安全保证</strong><p>系统会检查合约最大杠杆和最小张数，但无法判断你的账户能否承受单边行情。</p></div></div></section>
    </div><RiskPreview rules={rules} baseMargin={form.base_margin_usdt} leverage={form.leverage} openingDouble={form.opening_double_enabled} maxLayers={form.max_layers} /></form>
  </main>
}
