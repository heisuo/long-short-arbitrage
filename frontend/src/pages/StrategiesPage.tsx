import { Copy, FilePlus2, Pencil, Play, Square } from 'lucide-react'
import { useCallback, useEffect, useState } from 'react'
import { Link } from 'react-router-dom'

import { apiRequest } from '../api/client'
import { useAuth } from '../auth/AuthProvider'
import { StatusBadge } from '../components/StatusBadge'

type Strategy = { id: number; name: string; symbol: string; cycle_mode: string; leverage: string; base_margin_usdt: string; max_layers: number; status: string; opening_double_enabled: boolean }

const statusLabel: Record<string, string> = {
  draft: '草稿', validated: '待运行', start_requested: '启动中', running: '运行中',
  close_requested: '平仓中', error: '执行异常', disabled: '已禁用',
}

export function StrategiesPage() {
  const { csrfToken } = useAuth()
  const [items, setItems] = useState<Strategy[]>([])
  const [loading, setLoading] = useState(true)
  const [busy, setBusy] = useState<number | null>(null)
  const [error, setError] = useState('')
  const load = useCallback(async () => {
    try { setItems(await apiRequest<Strategy[]>('/strategies')); setError('') }
    catch (caught) { setError(caught instanceof Error ? caught.message : '读取失败') }
    finally { setLoading(false) }
  }, [])
  useEffect(() => { void load(); const timer = window.setInterval(() => void load(), 2_000); return () => window.clearInterval(timer) }, [load])

  async function command(item: Strategy, action: 'start' | 'close') {
    if (action === 'close' && !window.confirm(`确认一键平掉 ${item.symbol} 策略管理的多空仓位？`)) return
    setBusy(item.id); setError('')
    try {
      await apiRequest(`/strategies/${item.id}/${action}`, { method: 'POST', csrfToken })
      await load()
    } catch (caught) { setError(caught instanceof Error ? caught.message : '操作失败') }
    finally { setBusy(null) }
  }

  return <main className="page"><div className="page-heading"><div><span className="eyebrow">LIVE STRATEGIES</span><h1>量化策略</h1><p>保存参数后可直接启动；所有下单和平仓仍由单实例执行器完成并持久化审计。</p></div><Link className="button button--primary" to="/strategies/new"><FilePlus2 size={17} />新建策略</Link></div>{error && <div className="form-error">{error}</div>}<section className="panel table-panel"><div className="table-toolbar"><strong>策略配置与运行</strong><span>{items.length} 个策略</span></div><div className="data-table-wrap"><table className="data-table strategy-table"><thead><tr><th>名称</th><th>合约</th><th>周期</th><th>杠杆</th><th>首单保证金</th><th>最大层数</th><th>状态</th><th>操作</th></tr></thead><tbody>{items.map((item) => { const active = ['start_requested', 'running', 'close_requested'].includes(item.status); const tone = item.status === 'running' ? 'success' : item.status === 'error' ? 'danger' : ['start_requested', 'close_requested'].includes(item.status) ? 'warning' : 'neutral'; return <tr key={item.id}><td><strong>{item.name}</strong><small>{item.opening_double_enabled ? '开仓加倍开启' : '不开仓加倍'}</small></td><td>{item.symbol}</td><td>{item.cycle_mode === 'single' ? '单次' : '循环'}</td><td>{Number(item.leverage)}x</td><td>{Number(item.base_margin_usdt)} U</td><td>{item.max_layers}</td><td><StatusBadge tone={tone}>{statusLabel[item.status] ?? item.status}</StatusBadge></td><td><div className="strategy-actions"><Link className="icon-button" aria-label={`编辑 ${item.name}`} to={`/strategies/${item.id}`}><Pencil size={16} /></Link>{active ? <button className="button button--danger button--small" disabled={busy === item.id || item.status === 'close_requested'} onClick={() => void command(item, 'close')}><Square size={14} />{item.status === 'close_requested' ? '平仓中' : '一键平仓'}</button> : <button className="button button--primary button--small" disabled={busy === item.id || item.status === 'disabled'} onClick={() => void command(item, 'start')}><Play size={14} />启动</button>}</div></td></tr> })}</tbody></table></div>{loading && <div className="loading-row">正在读取策略…</div>}{!loading && items.length === 0 && <div className="empty-state"><div className="empty-state__icon"><Copy /></div><h3>还没有策略配置</h3><p>从默认30层回调补仓与四档聚合移动止盈模板开始。</p><Link className="button button--secondary" to="/strategies/new">创建第一份策略</Link></div>}</section></main>
}
