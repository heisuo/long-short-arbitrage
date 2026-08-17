import { CheckCircle2, KeyRound, Plus, Server, ShieldCheck, X } from 'lucide-react'
import { FormEvent, useEffect, useState } from 'react'

import { apiRequest } from '../api/client'
import { useAuth } from '../auth/AuthProvider'
import { StatusBadge } from '../components/StatusBadge'

type Connection = {
  id: number
  name: string
  environment: 'live' | 'testnet'
  api_key_masked: string
  status: string
  permission_summary: string | null
  last_tested_at: string | null
}

export function ConnectionsPage() {
  const { csrfToken } = useAuth()
  const [connections, setConnections] = useState<Connection[]>([])
  const [showForm, setShowForm] = useState(false)
  const [loading, setLoading] = useState(true)
  const [saving, setSaving] = useState(false)
  const [error, setError] = useState('')
  const [form, setForm] = useState({ name: '', environment: 'testnet', api_key: '', api_secret: '' })

  useEffect(() => {
    apiRequest<Connection[]>('/connections')
      .then(setConnections)
      .catch((caught) => setError(caught instanceof Error ? caught.message : '无法读取连接'))
      .finally(() => setLoading(false))
  }, [])

  async function submit(event: FormEvent) {
    event.preventDefault()
    setSaving(true)
    setError('')
    try {
      const created = await apiRequest<Connection>('/connections', {
        method: 'POST',
        csrfToken,
        body: JSON.stringify(form),
      })
      setConnections((current) => [created, ...current])
      setForm({ name: '', environment: 'testnet', api_key: '', api_secret: '' })
      setShowForm(false)
    } catch (caught) {
      setError(caught instanceof Error ? caught.message : '连接测试失败')
    } finally {
      setSaving(false)
    }
  }

  return (
    <main className="page">
      <div className="page-heading">
        <div><span className="eyebrow">SECURE CONNECTIONS</span><h1>API 连接</h1><p>凭据在后端加密保存，Secret 写入后不会再次返回浏览器。</p></div>
        <button className="button button--primary" onClick={() => setShowForm(true)}><Plus size={17} />添加 API 连接</button>
      </div>
      <div className="security-banner"><ShieldCheck /><div><strong>只接受 Gate 永续合约只读 Key</strong><p>检测到交易写权限时会拒绝保存。建议同时配置固定 IP 白名单，并关闭提现权限。</p></div></div>
      {error && <div className="form-error page-error" role="alert">{error}</div>}
      <section className="connection-grid">
        {loading ? <div className="panel loading-panel">正在读取加密连接…</div> : connections.map((connection) => (
          <article className="connection-card" key={connection.id}>
            <div className="connection-card__top"><div className="connection-icon"><Server /></div><StatusBadge tone={connection.status === 'valid' ? 'success' : 'danger'}>{connection.status === 'valid' ? '连接有效' : '需要检查'}</StatusBadge></div>
            <h2>{connection.name}</h2>
            <p>{connection.environment === 'live' ? 'Gate 正式环境' : 'Gate TestNet'}</p>
            <div className="credential-row"><KeyRound size={15} /><code>{connection.api_key_masked}</code></div>
            <div className="permission-row"><CheckCircle2 size={15} /><span>{connection.permission_summary || '权限未确认'}</span></div>
            <footer><span>最近测试</span><b>{connection.last_tested_at ? new Date(connection.last_tested_at).toLocaleString('zh-CN') : '尚未测试'}</b></footer>
          </article>
        ))}
        {!loading && connections.length === 0 && <article className="panel empty-connection"><div className="empty-state__icon"><KeyRound /></div><h2>还没有 API 连接</h2><p>先添加 Gate 正式环境或 TestNet 的永续合约只读 API。</p><button className="button button--secondary" onClick={() => setShowForm(true)}>添加第一个连接</button></article>}
      </section>
      {showForm && <div className="dialog-backdrop" role="presentation"><section className="dialog" role="dialog" aria-modal="true" aria-labelledby="connection-dialog-title">
        <div className="dialog__heading"><div><span className="eyebrow">GATE API V4</span><h2 id="connection-dialog-title">添加只读连接</h2></div><button className="icon-button" aria-label="关闭" onClick={() => setShowForm(false)}><X /></button></div>
        <form onSubmit={submit}>
          <label>连接名称<input value={form.name} onChange={(event) => setForm({ ...form, name: event.target.value })} placeholder="例如：Gate 主账户" required /></label>
          <label>API 环境<select value={form.environment} onChange={(event) => setForm({ ...form, environment: event.target.value })}><option value="testnet">TestNet 测试环境</option><option value="live">正式环境</option></select></label>
          <label>API Key<input value={form.api_key} onChange={(event) => setForm({ ...form, api_key: event.target.value })} autoComplete="off" required /></label>
          <label>API Secret<input type="password" value={form.api_secret} onChange={(event) => setForm({ ...form, api_secret: event.target.value })} autoComplete="new-password" required /></label>
          <div className="dialog-note"><ShieldCheck size={16} />保存前会签名读取主账户 API Key 列表，确认当前 Key 的全部已启用权限均为只读，且已开启永续合约。</div>
          <div className="dialog__actions"><button type="button" className="button button--secondary" onClick={() => setShowForm(false)}>取消</button><button className="button button--primary" disabled={saving}>{saving ? '正在检查权限…' : '测试并保存'}</button></div>
        </form>
      </section></div>}
    </main>
  )
}
