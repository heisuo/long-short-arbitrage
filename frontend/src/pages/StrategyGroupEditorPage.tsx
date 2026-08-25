import { ArrowLeft, Check, Play, Save, ShieldAlert } from 'lucide-react'
import { FormEvent, useEffect, useMemo, useState } from 'react'
import { Link, useNavigate, useParams } from 'react-router-dom'

import { apiRequest } from '../api/client'
import { useAuth } from '../auth/AuthProvider'
import { ReplenishmentTable } from '../components/ReplenishmentTable'
import { TakeProfitTiers } from '../components/TakeProfitTiers'
import { DEFAULT_TIERS, defaultRules, ReplenishmentRule, TakeProfitTier } from '../domain/strategyDefaults'

type Connection = { id: number; name: string; status: string }
type Contract = { symbol: string; status: string; leverage_max: string }
type GroupSymbol = {
  id?: number
  strategy_id?: number
  contract: string
  leverage: number
  base_margin_usdt: number
  lifecycle_state?: string
  replenishment_enabled: boolean
  source_enabled: boolean
  target_enabled: boolean
}
type GroupDetail = {
  id: number
  name: string
  api_connection_id: number
  cross_symbol_aggregate_enabled: boolean
  status: string
  symbols: Array<Omit<GroupSymbol, 'leverage' | 'base_margin_usdt'> & { leverage: string; base_margin_usdt: string }>
  replenishment_rules: Array<Record<keyof ReplenishmentRule, string | number>>
  take_profit_tiers: Array<Record<keyof TakeProfitTier, string | number>>
}

const normalizedRules = (items: GroupDetail['replenishment_rules']) => items.map((item) => ({
  layer_no: Number(item.layer_no),
  quantity_multiple: Number(item.quantity_multiple),
  price_gap_rate: Number(item.price_gap_rate),
  callback_rate: Number(item.callback_rate),
}))

const normalizedTiers = (items: GroupDetail['take_profit_tiers']) => items.map((item) => ({
  tier_no: Number(item.tier_no),
  activation_profit_rate: Number(item.activation_profit_rate),
  peak_drawdown_rate: Number(item.peak_drawdown_rate),
}))

export function StrategyGroupEditorPage() {
  const { csrfToken } = useAuth()
  const navigate = useNavigate()
  const { groupId } = useParams()
  const editing = Boolean(groupId)
  const [connections, setConnections] = useState<Connection[]>([])
  const [contracts, setContracts] = useState<Contract[]>([])
  const [symbols, setSymbols] = useState<GroupSymbol[]>([])
  const [originalSymbolIds, setOriginalSymbolIds] = useState<Set<number>>(new Set())
  const [rules, setRules] = useState(defaultRules())
  const [tiers, setTiers] = useState(DEFAULT_TIERS)
  const [form, setForm] = useState({
    name: '多币种多空套利组',
    api_connection_id: 0,
    cross_symbol_aggregate_enabled: true,
  })
  const [status, setStatus] = useState('draft')
  const [saving, setSaving] = useState(false)
  const [error, setError] = useState('')

  useEffect(() => {
    apiRequest<Connection[]>('/connections').then((items) => {
      const valid = items.filter((item) => item.status === 'valid')
      setConnections(valid)
      if (valid[0]) setForm((current) => current.api_connection_id ? current : { ...current, api_connection_id: valid[0].id })
    }).catch((caught) => setError(caught instanceof Error ? caught.message : '连接读取失败'))
  }, [])

  useEffect(() => {
    if (!groupId) return
    apiRequest<GroupDetail>(`/strategy-groups/${groupId}`).then((group) => {
      setForm({
        name: group.name,
        api_connection_id: group.api_connection_id,
        cross_symbol_aggregate_enabled: group.cross_symbol_aggregate_enabled,
      })
      setStatus(group.status)
      setSymbols(group.symbols.map((item) => ({
        ...item,
        leverage: Number(item.leverage),
        base_margin_usdt: Number(item.base_margin_usdt),
      })))
      setOriginalSymbolIds(new Set(group.symbols.map((item) => item.id).filter((id): id is number => typeof id === 'number')))
      setRules(normalizedRules(group.replenishment_rules))
      setTiers(normalizedTiers(group.take_profit_tiers))
    }).catch((caught) => setError(caught instanceof Error ? caught.message : '策略组读取失败'))
  }, [groupId])

  useEffect(() => {
    if (!form.api_connection_id) return
    apiRequest<{ items: Contract[] }>(`/gate/contracts?connection_id=${form.api_connection_id}`).then((payload) => {
      setContracts(payload.items.filter((item) => item.status === 'trading'))
    }).catch((caught) => setError(caught instanceof Error ? caught.message : '合约读取失败'))
  }, [form.api_connection_id])

  const selected = useMemo(() => new Set(symbols.map((item) => item.contract)), [symbols])

  function toggleContract(contract: string, checked: boolean) {
    if (checked) {
      setSymbols((items) => [...items, {
        contract,
        leverage: 20,
        base_margin_usdt: 2.5,
        replenishment_enabled: true,
        source_enabled: true,
        target_enabled: true,
      }])
      return
    }
    const existing = symbols.find((item) => item.contract === contract)
    if (existing?.id) return setError('已保存币种请在列表中使用“仅退出”或“一键平仓”，不能直接删除账本归属')
    setSymbols((items) => items.filter((item) => item.contract !== contract))
  }

  function updateSymbol(contract: string, patch: Partial<GroupSymbol>) {
    setSymbols((items) => items.map((item) => item.contract === contract ? { ...item, ...patch } : item))
  }

  async function save(event: FormEvent) {
    event.preventDefault()
    const runAfterSave = ((event.nativeEvent as SubmitEvent).submitter as HTMLButtonElement | null)?.value === 'run'
    if (!form.api_connection_id || symbols.length === 0) return setError('请至少选择一个可交易合约')
    setSaving(true)
    setError('')
    try {
      let savedId: number
      if (!editing) {
        const saved = await apiRequest<{ id: number }>('/strategy-groups', {
          method: 'POST', csrfToken,
          body: JSON.stringify({
            ...form,
            symbols: symbols.map(({ contract, leverage, base_margin_usdt, replenishment_enabled, source_enabled, target_enabled }) => ({
              contract, leverage, base_margin_usdt, replenishment_enabled, source_enabled, target_enabled,
            })),
            replenishment_rules: rules,
            take_profit_tiers: tiers,
          }),
        })
        savedId = saved.id
      } else {
        savedId = Number(groupId)
        await apiRequest(`/strategy-groups/${savedId}`, {
          method: 'PATCH', csrfToken,
          body: JSON.stringify({
            name: form.name,
            cross_symbol_aggregate_enabled: form.cross_symbol_aggregate_enabled,
            replenishment_rules: rules,
            take_profit_tiers: tiers,
          }),
        })
        for (const item of symbols) {
          if (item.id && originalSymbolIds.has(item.id)) {
            await apiRequest(`/strategy-groups/${savedId}/symbols/${item.id}`, {
              method: 'PATCH', csrfToken,
              body: JSON.stringify({
                leverage: item.leverage,
                base_margin_usdt: item.base_margin_usdt,
                replenishment_enabled: item.replenishment_enabled,
                source_enabled: item.source_enabled,
                target_enabled: item.target_enabled,
              }),
            })
          } else {
            await apiRequest(`/strategy-groups/${savedId}/symbols`, {
              method: 'POST', csrfToken,
              body: JSON.stringify({
                contract: item.contract,
                leverage: item.leverage,
                base_margin_usdt: item.base_margin_usdt,
                replenishment_enabled: item.replenishment_enabled,
                source_enabled: item.source_enabled,
                target_enabled: item.target_enabled,
              }),
            })
          }
        }
      }
      if (runAfterSave) {
        const current = await apiRequest<GroupDetail>(`/strategy-groups/${savedId}`)
        for (const item of current.symbols.filter((row) => row.lifecycle_state === 'stopped' || row.lifecycle_state === 'error')) {
          await apiRequest(`/strategy-groups/${savedId}/symbols/${item.id}/start`, { method: 'POST', csrfToken })
        }
      }
      navigate('/strategies')
    } catch (caught) {
      setError(caught instanceof Error ? caught.message : '策略组保存失败')
    } finally { setSaving(false) }
  }

  return <main className="page editor-page">
    <div className="editor-heading"><div><Link to="/strategies" className="back-link"><ArrowLeft size={16} />返回策略列表</Link><h1>{editing ? '编辑多币种策略组' : '新建多币种策略组'}</h1><p>同一 Gate 账户统一接收 WS 行情；各币种独立执行，补仓和止盈参数由策略组共享。</p></div><div><span className="draft-state"><span />{status === 'running' ? '策略组运行中' : '策略组配置'}</span><button type="submit" form="strategy-group-form" className="button button--secondary" disabled={saving}><Save size={16} />{saving ? '保存中…' : '保存策略组'}</button><button type="submit" value="run" form="strategy-group-form" className="button button--primary" disabled={saving}><Play size={16} />保存并启动未运行币种</button></div></div>
    {error && <div className="form-error page-error" role="alert">{error}</div>}
    <form id="strategy-group-form" className="editor-layout" onSubmit={save}><div className="editor-sections">
      <section className="config-section"><div className="config-section__heading"><div><span className="section-index">01</span><div><h2>策略组与合约</h2><p>一个账户只能有一个活动策略组；运行期间可以继续加入新币种，新币种默认保持停止。</p></div></div></div><div className="form-grid"><label>策略组名称<input aria-label="策略组名称" value={form.name} onChange={(event) => setForm({ ...form, name: event.target.value })} /></label><label>Gate API 连接<select aria-label="Gate API 连接" disabled={editing} value={form.api_connection_id || ''} onChange={(event) => { setForm({ ...form, api_connection_id: Number(event.target.value) }); setSymbols([]) }}><option value="">请选择</option>{connections.map((item) => <option key={item.id} value={item.id}>{item.name}</option>)}</select></label></div><label className="toggle-row"><span><strong>跨币种首仓聚合</strong><small>目标只看全组浮亏层数最大的一侧；比例固定为目标活动层数的 50% ÷ N，最低 1 张。</small></span><input aria-label="跨币种首仓聚合" type="checkbox" checked={form.cross_symbol_aggregate_enabled} onChange={(event) => setForm({ ...form, cross_symbol_aggregate_enabled: event.target.checked })} /><i /></label><div className="contract-picker" aria-label="Gate 合约多选">{contracts.map((item) => <label key={item.symbol}><input type="checkbox" aria-label={`选择 ${item.symbol}`} checked={selected.has(item.symbol)} onChange={(event) => toggleContract(item.symbol, event.target.checked)} /><span>{item.symbol}</span><small>最高 {Number(item.leverage_max)}x</small></label>)}</div></section>

      <section className="config-section"><div className="config-section__heading"><div><span className="section-index">02</span><div><h2>币种独立参数</h2><p>杠杆和首单保证金按币种设置；补仓层级与止盈档位在下方共享。</p></div></div></div><div className="data-table-wrap"><table className="data-table"><thead><tr><th>合约</th><th>杠杆</th><th>单边首单保证金</th><th>允许补仓</th><th>可作盈利源</th><th>可作聚合目标</th><th>状态</th></tr></thead><tbody>{symbols.map((item) => <tr key={item.contract}><td><strong>{item.contract}</strong></td><td><input aria-label={`${item.contract} 杠杆`} type="number" min="1" value={item.leverage} disabled={Boolean(item.id && item.lifecycle_state && !['stopped', 'error'].includes(item.lifecycle_state))} onChange={(event) => updateSymbol(item.contract, { leverage: Number(event.target.value) })} /></td><td><input aria-label={`${item.contract} 首单保证金`} type="number" min="0.01" step="0.1" value={item.base_margin_usdt} onChange={(event) => updateSymbol(item.contract, { base_margin_usdt: Number(event.target.value) })} /></td><td><input aria-label={`${item.contract} 允许补仓`} type="checkbox" checked={item.replenishment_enabled} onChange={(event) => updateSymbol(item.contract, { replenishment_enabled: event.target.checked })} /></td><td><input aria-label={`${item.contract} 可作盈利源`} type="checkbox" checked={item.source_enabled} onChange={(event) => updateSymbol(item.contract, { source_enabled: event.target.checked })} /></td><td><input aria-label={`${item.contract} 可作聚合目标`} type="checkbox" checked={item.target_enabled} onChange={(event) => updateSymbol(item.contract, { target_enabled: event.target.checked })} /></td><td>{item.lifecycle_state ?? '待保存'}</td></tr>)}</tbody></table></div>{symbols.length === 0 && <div className="empty-state"><h3>尚未选择合约</h3><p>从上方 Gate 合约列表勾选一个或多个币种。</p></div>}</section>

      <ReplenishmentTable rules={rules} onChange={setRules} />
      <TakeProfitTiers tiers={tiers} onChange={setTiers} />
      <section className="config-section"><div className="danger-box"><ShieldAlert /><div><strong>本地 WS 触发不等于交易所原子成交</strong><p>两条跨币种平仓腿会持久化并锁定数量，按源腿后目标腿提交；未知或部分成交会冻结恢复，不会盲目重发。</p></div></div><div className="fixed-direction"><Check />所有平仓均为 reduce-only 市价 IOC；正常运行不再创建 Gate 条件止盈单。</div></section>
    </div></form>
  </main>
}
