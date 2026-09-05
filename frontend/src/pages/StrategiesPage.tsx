import { Copy, FilePlus2, Pencil, Play, ShieldOff, Square } from 'lucide-react'
import { useCallback, useEffect, useState } from 'react'
import { Link } from 'react-router-dom'

import { apiRequest } from '../api/client'
import { useAuth } from '../auth/AuthProvider'
import { StatusBadge } from '../components/StatusBadge'
import { DeleteStrategyGroupButton } from '../components/DeleteStrategyGroupButton'

type LegacyStrategy = { id: number; name: string; symbol: string; cycle_mode: string; leverage: string; base_margin_usdt: string; max_layers: number; status: string; opening_double_enabled: boolean }
type GroupSymbol = { id: number; strategy_id: number; contract: string; leverage: string; base_margin_usdt: string; lifecycle_state: string; replenishment_enabled: boolean; source_enabled: boolean; target_enabled: boolean; removed_at?: string | null }
type StrategyGroup = { id: number; name: string; api_connection_id: number; cross_symbol_aggregate_enabled: boolean; config_version: number; status: string; version: number; symbols: GroupSymbol[]; removed_at?: string | null }

const symbolStatusLabel: Record<string, string> = {
  stopped: '已停止', start_requested: '启动中', running: '运行中',
  exit_only_requested: '切换仅退出', exit_only: '仅管理存量',
  close_requested: '平仓退出中', isolated: '已隔离', error: '执行异常',
}

const tone = (status: string): 'success' | 'warning' | 'danger' | 'neutral' => status === 'running'
  ? 'success'
  : status === 'error' || status === 'isolated'
    ? 'danger'
    : status.includes('requested') || status === 'exit_only'
      ? 'warning'
      : 'neutral'

export function StrategiesPage() {
  const { csrfToken } = useAuth()
  const [groups, setGroups] = useState<StrategyGroup[]>([])
  const [legacy, setLegacy] = useState<LegacyStrategy[]>([])
  const [loading, setLoading] = useState(true)
  const [busy, setBusy] = useState<string | null>(null)
  const [error, setError] = useState('')
  const [loadError, setLoadError] = useState('')

  const load = useCallback(async () => {
    const [groupResult, legacyResult] = await Promise.allSettled([
      apiRequest<StrategyGroup[]>('/strategy-groups?include_removed=true'),
      apiRequest<LegacyStrategy[]>('/strategies'),
    ])
    if (groupResult.status === 'fulfilled' && Array.isArray(groupResult.value)) {
      const owned = new Set(groupResult.value.flatMap((group) => group.symbols.map((symbol) => symbol.strategy_id)))
      setGroups(groupResult.value.filter((group) => !group.removed_at).map((group) => ({ ...group, symbols: group.symbols.filter((symbol) => !symbol.removed_at) })))
      if (legacyResult.status === 'fulfilled' && Array.isArray(legacyResult.value)) setLegacy(legacyResult.value.filter((item) => !owned.has(item.id)))
    }
    if (groupResult.status === 'rejected' && legacyResult.status === 'rejected') {
      setLoadError(groupResult.reason instanceof Error ? groupResult.reason.message : '策略读取失败')
    } else setLoadError('')
    setLoading(false)
  }, [])

  useEffect(() => { void load(); const timer = window.setInterval(() => void load(), 2_000); return () => window.clearInterval(timer) }, [load])

  async function command(group: StrategyGroup, symbol: GroupSymbol, action: 'start' | 'exit-only' | 'close') {
    if (action === 'close' && !window.confirm(`确认 reduce-only 市价平掉 ${symbol.contract} 的多空仓位并退出？`)) return
    const key = `${group.id}:${symbol.id}:${action}`
    setBusy(key); setError('')
    try {
      await apiRequest(`/strategy-groups/${group.id}/symbols/${symbol.id}/${action}`, { method: 'POST', csrfToken })
      await load()
    } catch (caught) { setError(caught instanceof Error ? caught.message : '操作失败') }
    finally { setBusy(null) }
  }

  return <main className="page strategy-groups-page">
    <div className="page-heading"><div><span className="eyebrow">MULTI-SYMBOL STRATEGY GROUPS</span><h1>量化策略组</h1><p>同一 Gate 账户统一收集 WS 行情；每个币种可独立启动、仅退出或一键平仓。</p></div><div className="heading-actions"><Link className="button button--secondary" to="/strategies/new"><FilePlus2 size={17} />旧版单币种</Link><Link className="button button--primary" to="/strategy-groups/new"><FilePlus2 size={17} />新建策略组</Link></div></div>
    {(error || loadError) && <div className="form-error" role="alert">{error || loadError}</div>}
    <section className="strategy-group-list">
      {groups.map((group) => <article className="panel strategy-group-card" key={group.id}>
        <div className="panel__heading"><div><span className="eyebrow">策略组 #{group.id} · 配置 v{group.config_version}</span><h2>{group.name}</h2><p>{group.cross_symbol_aggregate_enabled ? '跨币种首仓聚合已启用' : '仅执行各币种独立策略'}</p></div><div className="strategy-group-card__status"><StatusBadge tone={tone(group.status)}>{group.status}</StatusBadge><Link className="icon-button" aria-label={`编辑 ${group.name}`} to={`/strategy-groups/${group.id}`}><Pencil size={16} /></Link><Link className="button button--secondary button--small" to={`/position-audit/groups/${group.id}`}>仓位审计</Link><DeleteStrategyGroupButton id={group.id} name={group.name} disabled={busy !== null || ['running', 'start_requested', 'paused'].includes(group.status) || group.symbols.some(symbol => symbol.lifecycle_state !== 'stopped')} onDeleted={() => void load()} onError={setError} /></div></div>
        <div className="data-table-wrap"><table className="data-table strategy-group-table"><thead><tr><th>合约</th><th>杠杆 / 首单</th><th>跨币种角色</th><th>状态</th><th>独立操作</th></tr></thead><tbody>{group.symbols.map((symbol) => {
          const canStart = ['stopped', 'error'].includes(symbol.lifecycle_state)
          const active = ['start_requested', 'running', 'exit_only_requested', 'exit_only'].includes(symbol.lifecycle_state)
          return <tr key={symbol.id}><td><strong>{symbol.contract}</strong><small>策略 #{symbol.strategy_id}</small></td><td>{Number(symbol.leverage)}x · {Number(symbol.base_margin_usdt)} U<small>{symbol.replenishment_enabled ? '允许补仓' : '补仓已关闭'}</small></td><td><span>{symbol.source_enabled ? '盈利源' : '非盈利源'}</span> · <span>{symbol.target_enabled ? '聚合目标' : '非目标'}</span></td><td><StatusBadge tone={tone(symbol.lifecycle_state)}>{symbolStatusLabel[symbol.lifecycle_state] ?? symbol.lifecycle_state}</StatusBadge></td><td><div className="strategy-actions">{canStart && <button className="button button--primary button--small" disabled={busy !== null} onClick={() => void command(group, symbol, 'start')}><Play size={14} />启动</button>}{active && symbol.lifecycle_state !== 'exit_only' && <button className="button button--secondary button--small" disabled={busy !== null} onClick={() => void command(group, symbol, 'exit-only')}><ShieldOff size={14} />仅退出</button>}{active && <button className="button button--danger button--small" disabled={busy !== null} onClick={() => void command(group, symbol, 'close')}><Square size={14} />一键平仓</button>}</div></td></tr>
        })}</tbody></table></div>
      </article>)}
      {!loading && groups.length === 0 && <div className="empty-state panel"><div className="empty-state__icon"><Copy /></div><h3>还没有多币种策略组</h3><p>创建后可从当前 Gate 连接支持的全部 USDT 合约中多选，并分别设置杠杆与首单保证金。</p><Link className="button button--primary" to="/strategy-groups/new">创建第一个策略组</Link></div>}
    </section>
    {legacy.length > 0 && <section className="panel legacy-strategy-list"><div className="panel__heading"><div><span className="eyebrow">COMPATIBILITY</span><h2>旧版单币种配置</h2><p>保留用于回滚和迁移核对，新建策略请优先使用上方策略组。</p></div><StatusBadge tone="neutral">{legacy.length} 个</StatusBadge></div><div className="data-table-wrap"><table className="data-table"><thead><tr><th>名称</th><th>合约</th><th>杠杆</th><th>状态</th><th>配置</th></tr></thead><tbody>{legacy.map((item) => <tr key={item.id}><td>{item.name}</td><td>{item.symbol}</td><td>{Number(item.leverage)}x</td><td>{item.status}</td><td><Link className="icon-button" aria-label={`编辑 ${item.name}`} to={`/strategies/${item.id}`}><Pencil size={16} /></Link></td></tr>)}</tbody></table></div></section>}
    {loading && <div className="loading-row">正在读取策略组…</div>}
  </main>
}
