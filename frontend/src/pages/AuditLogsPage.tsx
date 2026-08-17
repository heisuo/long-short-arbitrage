import { FileClock, ShieldCheck } from 'lucide-react'
import { useEffect, useState } from 'react'

import { apiRequest } from '../api/client'
import { StatusBadge } from '../components/StatusBadge'

type AuditLog = { id: number; event_type: string; result: string; resource_type: string | null; resource_id: string | null; detail: Record<string, unknown>; created_at: string }
const eventNames: Record<string, string> = { 'connection.create': '连接已创建', 'connection.update': '连接已更新', 'connection.delete': '连接已删除', 'contracts.refresh': '合约已同步', 'strategy.create': '策略已创建', 'strategy.update': '策略已更新', 'strategy.validate': '策略校验', 'strategy.clone': '策略已复制', 'strategy.disable': '策略已禁用', 'strategy.delete': '策略已删除' }

export function AuditLogsPage() {
  const [items, setItems] = useState<AuditLog[]>([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  useEffect(() => { apiRequest<AuditLog[]>('/audit-logs').then(setItems).catch((caught) => setError(caught instanceof Error ? caught.message : '日志读取失败')).finally(() => setLoading(false)) }, [])
  return <main className="page"><div className="page-heading"><div><span className="eyebrow">AUDIT TRAIL</span><h1>系统日志</h1><p>记录登录以外的连接、同步和策略配置事件，所有详情均经过脱敏。</p></div><StatusBadge tone="success"><ShieldCheck size={14} />敏感字段已过滤</StatusBadge></div>{error && <div className="form-error">{error}</div>}<section className="panel log-panel"><div className="log-head"><span>时间</span><span>事件</span><span>资源</span><span>结果</span><span>脱敏详情</span></div>{items.map((item) => <article className="log-row" key={item.id}><time>{new Date(item.created_at).toLocaleString('zh-CN')}</time><strong>{eventNames[item.event_type] ?? item.event_type}</strong><span>{item.resource_type ? `${item.resource_type} #${item.resource_id ?? '—'}` : '系统'}</span><StatusBadge tone={item.result === 'success' ? 'success' : 'danger'}>{item.result === 'success' ? '成功' : '失败'}</StatusBadge><code>{Object.values(item.detail).map(String).join(' · ') || '—'}</code></article>)}{loading && <div className="loading-row">正在读取审计日志…</div>}{!loading && items.length === 0 && <div className="empty-state"><div className="empty-state__icon"><FileClock /></div><h3>还没有配置事件</h3><p>连接测试、合约同步和策略修改后，脱敏记录会显示在这里。</p></div>}</section></main>
}

