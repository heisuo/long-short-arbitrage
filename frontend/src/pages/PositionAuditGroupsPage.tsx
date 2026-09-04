import { ArrowLeft, ArrowRight, ListChecks, RefreshCw } from 'lucide-react'
import { useEffect, useState } from 'react'
import { Link, useParams } from 'react-router-dom'
import { apiRequest } from '../api/client'
import { StatusBadge } from '../components/StatusBadge'
import { PositionAuditPage } from './PositionAuditPage'

type AuditGroup = { id: number; name: string; status: string; removed_at?: string | null; symbols: Array<{ id: number; contract: string; lifecycle_state: string; removed_at?: string | null }> }

export function PositionAuditGroupsPage() {
  const [groups, setGroups] = useState<AuditGroup[]>([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  async function load() {
    setLoading(true); setError('')
    try { setGroups(await apiRequest<AuditGroup[]>('/strategy-groups?include_removed=true')) }
    catch (caught) { setError(caught instanceof Error ? caught.message : '策略组读取失败') }
    finally { setLoading(false) }
  }
  useEffect(() => { void load() }, [])
  return <main className="page audit-groups-page">
    <div className="page-heading"><div><span className="eyebrow">POSITION AUDIT / STRATEGY GROUPS</span><h1>仓位审计</h1><p>选择策略组，单独查看组内仓位、追踪状态和历史事件。</p></div><button className="button button--secondary" disabled={loading} onClick={() => void load()}><RefreshCw size={16} />刷新列表</button></div>
    {error && <div className="form-error" role="alert">{error}</div>}
    <section className="audit-group-directory">
      {groups.map(group => <article className="panel audit-group-card" key={group.id}>
        <div className="panel__heading"><div><span className="eyebrow">策略组 #{group.id}</span><h2>{group.name}</h2></div><StatusBadge tone={group.removed_at ? 'neutral' : group.status === 'running' ? 'success' : 'neutral'}>{group.removed_at ? '已删除 · 历史保留' : group.status === 'running' ? '运行中' : '未运行'}</StatusBadge></div>
        <div className="audit-group-symbols">{group.symbols.map(symbol => <span key={symbol.id}>{symbol.contract}{symbol.removed_at && !group.removed_at ? ' · 已移除' : ''}</span>)}</div>
        <Link className="button button--primary" aria-label={`查看审计 ${group.name}`} to={`/position-audit/groups/${group.id}`}><ListChecks size={16} />查看审计<ArrowRight size={16} /></Link>
      </article>)}
    </section>
    {loading && <div className="loading-row">正在读取策略组…</div>}
    {!loading && !error && groups.length === 0 && <div className="empty-state panel"><h3>暂无策略组</h3><Link to="/strategies">前往量化策略</Link></div>}
    <p className="group-catalog-meta"><Link to="/position-audit/legacy">未分组旧策略审计</Link> · 单独保留旧版策略的仓位与历史，不与策略组混合。</p>
  </main>
}

export function PositionAuditGroupPage() {
  const { groupId } = useParams()
  const [group, setGroup] = useState<AuditGroup | null>(null)
  const [error, setError] = useState('')
  useEffect(() => {
    let cancelled = false
    setGroup(null); setError('')
    if (!groupId || !/^[1-9]\d*$/.test(groupId)) { setError('策略组编号无效'); return }
    apiRequest<AuditGroup>(`/strategy-groups/${groupId}`).then(value => {
      if (value.id !== Number(groupId)) throw new Error('策略组信息不匹配')
      if (!cancelled) setGroup(value)
    }).catch(caught => { if (!cancelled) setError(caught instanceof Error ? caught.message : '策略组读取失败') })
    return () => { cancelled = true }
  }, [groupId])
  if (!group || group.id !== Number(groupId)) return <main className="page"><Link className="back-link" to="/position-audit"><ArrowLeft size={16} />返回策略组列表</Link>{error ? <div className="form-error" role="alert">{error}</div> : <div className="loading-row">正在读取策略组…</div>}</main>
  return <PositionAuditPage key={group.id} groupId={group.id} groupName={group.name} archived={Boolean(group.removed_at)} />
}
