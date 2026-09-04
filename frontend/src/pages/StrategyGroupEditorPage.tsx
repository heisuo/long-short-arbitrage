import { ArrowLeft, Check, Play, Save, ShieldAlert, Search, RefreshCw, Trash2 } from 'lucide-react'
import { FormEvent, useEffect, useMemo, useRef, useState } from 'react'
import { Link, useNavigate, useParams } from 'react-router-dom'

import { apiRequest } from '../api/client'
import { useAuth } from '../auth/AuthProvider'
import { ReplenishmentTable } from '../components/ReplenishmentTable'
import { TakeProfitTiers } from '../components/TakeProfitTiers'
import { DeleteStrategyGroupButton } from '../components/DeleteStrategyGroupButton'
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
  removed_at?: string | null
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
  removed_at?: string | null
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
  const original = useRef<GroupDetail | null>(null)
  const catalogRequest = useRef(0)
  const [search, setSearch] = useState('')
  const [catalogLoading, setCatalogLoading] = useState(false)
  const [catalogError, setCatalogError] = useState('')
  const [catalogTime, setCatalogTime] = useState<string | null>(null)
  const [notice, setNotice] = useState('')
  const [busySymbol, setBusySymbol] = useState<string | null>(null)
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
      original.current = group
      setForm({
        name: group.name,
        api_connection_id: group.api_connection_id,
        cross_symbol_aggregate_enabled: group.cross_symbol_aggregate_enabled,
      })
      setStatus(group.status)
      setSymbols(group.symbols.filter((item) => !item.removed_at).map((item) => ({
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
    void loadCatalog(false)
    return () => { catalogRequest.current += 1 }
  }, [form.api_connection_id])

  useEffect(() => {
    if (!groupId || saving || busySymbol) return
    let cancelled = false
    const timer = window.setInterval(() => {
      void apiRequest<GroupDetail>(`/strategy-groups/${groupId}`).then((latest) => {
        if (cancelled) return
        setStatus(latest.status)
        setSymbols((items) => items.map((item) => {
          const remote = latest.symbols.find((row) => row.id === item.id)
          return remote ? { ...item, lifecycle_state: remote.lifecycle_state } : item
        }))
      }).catch(() => { /* Keep unsaved edits during a temporary status-read failure. */ })
    }, 3000)
    return () => { cancelled = true; window.clearInterval(timer) }
  }, [groupId, saving, busySymbol])

  async function loadCatalog(force: boolean) {
    const requestId = ++catalogRequest.current
    const url = `/gate/contracts?connection_id=${form.api_connection_id}`
    setCatalogLoading(true); setCatalogError('')
    try {
      let payload = await apiRequest<{ items: Contract[]; is_stale: boolean; synced_at: string | null }>(url)
      if (requestId !== catalogRequest.current) return
      setContracts(payload.items)
      setCatalogTime(payload.synced_at)
      if (force || payload.is_stale) {
        await apiRequest(`/gate/contracts/refresh?connection_id=${form.api_connection_id}`, { method: 'POST', csrfToken })
        payload = await apiRequest(url)
        if (requestId !== catalogRequest.current) return
        setContracts(payload.items); setCatalogTime(payload.synced_at)
      }
    } catch (caught) {
      if (requestId === catalogRequest.current) setCatalogError(caught instanceof Error ? caught.message : '合约目录刷新失败，请重试')
    } finally {
      if (requestId === catalogRequest.current) setCatalogLoading(false)
    }
  }

  const selected = useMemo(() => new Set(symbols.map((item) => item.contract)), [symbols])
  const matches = useMemo(() => {
    const query = search.trim().toUpperCase().replace(/[\s/\-]/g, '')
    return contracts.filter((item) => item.symbol.replace(/_/g, '').includes(query.replace(/_/g, '')))
  }, [contracts, search])
  const running = symbols.some((item) => item.id && item.lifecycle_state !== 'stopped' && item.lifecycle_state !== 'error')
  const archived = Boolean(original.current?.removed_at)

  function toggleContract(contract: string, checked: boolean) {
    if (checked) {
      if (selected.has(contract)) return
      if (symbols.length >= 30) return setError('一个策略组最多包含 30 个币种')
      const rule = contracts.find((item) => item.symbol === contract)
      if (!rule || rule.status !== 'trading') return setError('该合约当前不可添加')
      setSymbols((items) => [...items, {
        contract,
        leverage: Math.min(20, Number(rule.leverage_max)),
        base_margin_usdt: 2.5,
        replenishment_enabled: true,
        source_enabled: true,
        target_enabled: true,
      }])
      return
    }
    const existing = symbols.find((item) => item.contract === contract)
    if (existing?.id) return setError('请在下方币种列表中使用“移除”；有仓位或挂单时不能移除')
    setSymbols((items) => items.filter((item) => item.contract !== contract))
  }

  function updateSymbol(contract: string, patch: Partial<GroupSymbol>) {
    setSymbols((items) => items.map((item) => item.contract === contract ? { ...item, ...patch } : item))
  }

  async function removeSymbol(item: GroupSymbol) {
    if (!item.id) { setSymbols((items) => items.filter((row) => row.contract !== item.contract)); return }
    if (!window.confirm(`从策略组移除 ${item.contract}？仅在已停止、无仓位和挂单时允许；保留历史记录，不会自动平仓。`)) return
    setBusySymbol(item.contract); setError(''); setNotice('')
    try {
      await apiRequest(`/strategy-groups/${groupId}/symbols/${item.id}`, { method: 'DELETE', csrfToken })
      setSymbols((items) => items.filter((row) => row.id !== item.id))
      setNotice(`${item.contract} 已移除，历史成交和审计记录已保留`)
    } catch (caught) { setError(caught instanceof Error ? caught.message : '移除失败') }
    finally { setBusySymbol(null) }
  }

  async function commandSymbol(item: GroupSymbol, action: 'start' | 'exit-only' | 'close') {
    if (!item.id) return setError('请先保存币种配置')
    const saved = original.current?.symbols.find((row) => row.id === item.id)
    const previous = original.current
    const unsavedSymbol = !saved || Number(saved.leverage) !== item.leverage || Number(saved.base_margin_usdt) !== item.base_margin_usdt ||
      (['replenishment_enabled', 'source_enabled', 'target_enabled'] as const).some((key) => saved[key] !== item[key])
    const unsavedGroup = !previous || previous.name !== form.name || previous.cross_symbol_aggregate_enabled !== form.cross_symbol_aggregate_enabled ||
      JSON.stringify(normalizedRules(previous.replenishment_rules)) !== JSON.stringify(rules) || JSON.stringify(normalizedTiers(previous.take_profit_tiers)) !== JSON.stringify(tiers)
    if (action === 'start' && (unsavedSymbol || unsavedGroup)) return setError('请先保存币种与策略组配置，再启动')
    if (action === 'close' && !window.confirm(`确认市价平掉 ${item.contract} 的多空仓位并退出？这会实际下单。`)) return
    setBusySymbol(item.contract); setError(''); setNotice('')
    try {
      const updated = await apiRequest<GroupDetail['symbols'][number]>(`/strategy-groups/${groupId}/symbols/${item.id}/${action}`, { method: 'POST', csrfToken })
      setSymbols((items) => items.map((row) => row.id === item.id ? { ...row, lifecycle_state: updated.lifecycle_state } : row))
      setNotice(`${item.contract} 操作已提交`)
    } catch (caught) { setError(caught instanceof Error ? caught.message : '操作失败') }
    finally { setBusySymbol(null) }
  }

  async function save(event: FormEvent) {
    event.preventDefault()
    const runAfterSave = ((event.nativeEvent as SubmitEvent).submitter as HTMLButtonElement | null)?.value === 'run'
    if (!form.api_connection_id || (!editing && symbols.length === 0)) return setError('请至少选择一个可交易合约')
    setSaving(true)
    setError(''); setNotice('')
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
        const previous = original.current!
        const patch: Record<string, unknown> = {}
        if (form.name !== previous.name) patch.name = form.name
        if (form.cross_symbol_aggregate_enabled !== previous.cross_symbol_aggregate_enabled) patch.cross_symbol_aggregate_enabled = form.cross_symbol_aggregate_enabled
        if (JSON.stringify(rules) !== JSON.stringify(normalizedRules(previous.replenishment_rules))) patch.replenishment_rules = rules
        if (JSON.stringify(tiers) !== JSON.stringify(normalizedTiers(previous.take_profit_tiers))) patch.take_profit_tiers = tiers
        if (Object.keys(patch).length) {
          await apiRequest(`/strategy-groups/${savedId}`, { method: 'PATCH', csrfToken, body: JSON.stringify(patch) })
          Object.assign(previous, patch)
        }
        for (const item of symbols) {
          if (item.id && originalSymbolIds.has(item.id)) {
            const before = previous.symbols.find((row) => row.id === item.id)!
            const symbolPatch: Record<string, unknown> = {}
            for (const key of ['leverage', 'base_margin_usdt', 'replenishment_enabled', 'source_enabled', 'target_enabled'] as const) {
              const oldValue = key === 'leverage' || key === 'base_margin_usdt' ? Number(before[key]) : before[key]
              if (item[key] !== oldValue) symbolPatch[key] = item[key]
            }
            if (!Object.keys(symbolPatch).length) continue
            await apiRequest(`/strategy-groups/${savedId}/symbols/${item.id}`, {
              method: 'PATCH', csrfToken,
              body: JSON.stringify(symbolPatch),
            })
            Object.assign(before, symbolPatch)
          } else {
            const added = await apiRequest<GroupDetail['symbols'][number]>(`/strategy-groups/${savedId}/symbols`, {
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
            previous.symbols = [...previous.symbols.filter((row) => row.id !== added.id), added]
            setOriginalSymbolIds((ids) => new Set([...ids, added.id!]))
            setSymbols((items) => items.map((row) => row.contract === item.contract ? { ...row, id: added.id, lifecycle_state: added.lifecycle_state, removed_at: null } : row))
          }
        }
      }
      if (runAfterSave) {
        const current = await apiRequest<GroupDetail>(`/strategy-groups/${savedId}`)
        for (const item of current.symbols.filter((row) => !row.removed_at && (row.lifecycle_state === 'stopped' || row.lifecycle_state === 'error'))) {
          await apiRequest(`/strategy-groups/${savedId}/symbols/${item.id}/start`, { method: 'POST', csrfToken })
        }
      }
      if (!editing) navigate(`/strategy-groups/${savedId}`)
      else setNotice('保存成功；新增币种保持停止，请按需单独启动')
    } catch (caught) {
      setError(caught instanceof Error ? caught.message : '策略组保存失败')
    } finally { setSaving(false) }
  }

  return <main className="page editor-page group-management-page">
    <div className="editor-heading">
      <div><Link to="/strategies" className="back-link"><ArrowLeft size={16} />返回策略组列表</Link>
        <h1>{editing ? '编辑多币种策略组' : '新建多币种策略组'}</h1>
        <p>一个策略组管理多个币种；补仓和止盈共用，杠杆、首仓与启停独立。</p>
      </div>
      <div><span className="draft-state"><span />{status === 'running' ? '策略组运行中' : '策略组配置'}</span>
        {editing && <Link className="button button--secondary" to={`/position-audit/groups/${groupId}`}>仓位审计</Link>}
        {editing && !archived && <DeleteStrategyGroupButton id={Number(groupId)} name={form.name} disabled={saving || busySymbol !== null || !original.current || ['running', 'start_requested', 'paused'].includes(status) || symbols.some(item => item.id && item.lifecycle_state !== 'stopped')} onDeleted={() => navigate('/strategies')} onError={setError} />}
        <button type="submit" form="strategy-group-form" className="button button--primary" disabled={archived || saving || busySymbol !== null || (editing && !original.current)}>
          <Save size={16} />{saving ? '保存中…' : '保存策略组'}
        </button>
      </div>
    </div>
    {error && <div className="form-error page-error" role="alert">{error}</div>}
    {archived && <div className="group-notice">策略组已删除，配置只读；历史数据可在仓位审计中查看。</div>}
    {notice && <div className="group-notice" role="status"><Check size={17} />{notice}</div>}
    <form id="strategy-group-form" className="editor-layout" onSubmit={save}>
      <fieldset className="group-form-fields" disabled={archived || saving || busySymbol !== null || (editing && !original.current)}>
        <section className="config-section">
          <div className="config-section__heading"><div><span className="section-index">01</span><div><h2>策略组设置</h2><p>组内使用同一 Gate 账户，统一选择聚合目标。</p></div></div></div>
          <div className="form-grid">
            <label>策略组名称<input aria-label="策略组名称" value={form.name} onChange={(event) => setForm({ ...form, name: event.target.value })} /></label>
            <label>Gate API 连接<select aria-label="Gate API 连接" disabled={editing} value={form.api_connection_id || ''} onChange={(event) => { setForm({ ...form, api_connection_id: Number(event.target.value) }); setSymbols([]); setContracts([]); setSearch('') }}>
              <option value="">请选择</option>{connections.map((item) => <option key={item.id} value={item.id}>{item.name}</option>)}
            </select></label>
          </div>
          <label className="toggle-row"><span><strong>跨币种首仓聚合</strong><small>按全组当前价格所在的浮亏层级选择目标，不按已成交补仓次数判断。</small></span><input aria-label="跨币种首仓聚合" type="checkbox" checked={form.cross_symbol_aggregate_enabled} onChange={(event) => setForm({ ...form, cross_symbol_aggregate_enabled: event.target.checked })} /><i /></label>
        </section>

        <section className="config-section">
          <div className="config-section__heading"><div><span className="section-index">02</span><div><h2>搜索添加币种</h2><p>搜索 Gate 全部 USDT 永续合约（含股票类合约）；添加不等于启动。</p></div></div></div>
          <div className="group-search-toolbar">
            <label className="group-search"><Search size={18} /><input type="search" aria-label="搜索 Gate 合约" placeholder="输入币种代码，如 BTC、SOXL、BNB…" value={search} onChange={(event) => setSearch(event.target.value)} /></label>
            <button className="button button--secondary" type="button" disabled={catalogLoading || !form.api_connection_id} onClick={() => void loadCatalog(true)}><RefreshCw size={16} />{catalogLoading ? '同步中…' : '刷新 Gate 目录'}</button>
          </div>
          <p className="group-catalog-meta">目录 {contracts.length} 个 · 匹配 {matches.length} 个 · 已选 {symbols.length}/30{catalogTime ? ` · 更新于 ${new Date(catalogTime).toLocaleString('zh-CN', { hour12: false })}` : ''}</p>
          {catalogError && <div className="form-error" role="alert">{catalogError}；目录可能不是最新，添加前请重试刷新。</div>}
          <div className="contract-picker group-search-results" aria-label="Gate 合约多选">
            {matches.slice(0, 50).map((item) => <label key={item.symbol}>
              <input type="checkbox" aria-label={`选择 ${item.symbol}`} checked={selected.has(item.symbol)} disabled={item.status !== 'trading' || Boolean(symbols.find((row) => row.contract === item.symbol)?.id)} onChange={(event) => toggleContract(item.symbol, event.target.checked)} />
              <span>{item.symbol}</span><small>{selected.has(item.symbol) ? '已在组内' : item.status === 'trading' ? `最高 ${Number(item.leverage_max)}x` : '暂停交易 / 不可添加'}</small>
            </label>)}
          </div>
          {matches.length > 50 && <p className="group-catalog-meta">展示前 50 个结果；输入更完整的代码可搜索整个目录。</p>}
          {!catalogLoading && matches.length === 0 && <p className="group-catalog-meta">没有匹配合约。可刷新目录后重试；仅支持 USDT 永续合约。</p>}
        </section>

        <section className="config-section">
          <div className="config-section__heading"><div><span className="section-index">03</span><div><h2>组内币种</h2><p>运行中的币种锁定杠杆与首仓。仅退出会继续管理存量；平仓退出会实际下单。</p></div></div></div>
          <div className="data-table-wrap"><table className="data-table group-symbol-editor"><thead><tr><th>合约 / 状态</th><th>杠杆</th><th>单边首单保证金</th><th>补仓</th><th>盈利源</th><th>聚合目标</th><th>操作</th></tr></thead><tbody>
            {symbols.map((item) => {
              const riskLocked = Boolean(item.id && !['stopped', 'error'].includes(item.lifecycle_state || ''))
              const canStart = Boolean(item.id && ['stopped', 'error'].includes(item.lifecycle_state || ''))
              const active = Boolean(item.id && ['running', 'start_requested', 'exit_only', 'exit_only_requested'].includes(item.lifecycle_state || ''))
              const labels: Record<string, string> = { stopped: '已停止', running: '运行中', error: '异常', isolated: '已隔离', start_requested: '启动中', exit_only_requested: '切换仅退出', exit_only: '仅管理存量', close_requested: '平仓退出中' }
              return <tr key={item.contract}>
                <td><strong>{item.contract}</strong><small>{item.id ? labels[item.lifecycle_state || ''] || item.lifecycle_state : '待保存 · 不会自动启动'}</small></td>
                <td><input aria-label={`${item.contract} 杠杆`} type="number" min="1" max={contracts.find((row) => row.symbol === item.contract)?.leverage_max} value={item.leverage} disabled={riskLocked} onChange={(event) => updateSymbol(item.contract, { leverage: Number(event.target.value) })} /></td>
                <td><input aria-label={`${item.contract} 首单保证金`} type="number" min="0.01" step="any" value={item.base_margin_usdt} disabled={riskLocked} onChange={(event) => updateSymbol(item.contract, { base_margin_usdt: Number(event.target.value) })} /></td>
                <td><input aria-label={`${item.contract} 允许补仓`} type="checkbox" checked={item.replenishment_enabled} onChange={(event) => updateSymbol(item.contract, { replenishment_enabled: event.target.checked })} /></td>
                <td><input aria-label={`${item.contract} 可作盈利源`} type="checkbox" checked={item.source_enabled} onChange={(event) => updateSymbol(item.contract, { source_enabled: event.target.checked })} /></td>
                <td><input aria-label={`${item.contract} 可作聚合目标`} type="checkbox" checked={item.target_enabled} onChange={(event) => updateSymbol(item.contract, { target_enabled: event.target.checked })} /></td>
                <td><div className="strategy-actions">
                  {canStart && <button type="button" className="button button--primary button--small" onClick={() => void commandSymbol(item, 'start')}><Play size={14} />启动</button>}
                  {active && item.lifecycle_state !== 'exit_only' && <button type="button" className="button button--secondary button--small" onClick={() => void commandSymbol(item, 'exit-only')}>仅退出</button>}
                  {active && <button type="button" className="button button--danger button--small" onClick={() => void commandSymbol(item, 'close')}>平仓退出</button>}
                  <button type="button" className="button button--secondary button--small" aria-label={`移除 ${item.contract}`} disabled={Boolean(item.id && item.lifecycle_state !== 'stopped')} title="仅在已停止、无仓位、无挂单和待确认交易时允许移除；历史保留" onClick={() => void removeSymbol(item)}><Trash2 size={14} />移除</button>
                </div></td>
              </tr>
            })}
          </tbody></table></div>
          {symbols.length === 0 && <div className="empty-state"><h3>组内暂无币种</h3><p>在上方搜索合约并添加，再保存配置。</p></div>}
        </section>

        <fieldset className="group-shared-fields" disabled={running}>
          {running && <p className="group-catalog-meta">组内有运行或退出中的币种，共享补仓和止盈参数暂时锁定；仍可搜索添加其他币种。</p>}
          <ReplenishmentTable rules={rules} onChange={setRules} />
          <TakeProfitTiers tiers={tiers} onChange={setTiers} />
        </fieldset>
        <section className="config-section"><div className="danger-box"><ShieldAlert /><div><strong>移除配置不会自动平仓</strong><p>移除前核对本地账本与 Gate 实际仓位、普通单和条件单。无法确认清空时拒绝操作；历史成交和审计永久保留。</p></div></div></section>
      </fieldset>
    </form>
  </main>
}
