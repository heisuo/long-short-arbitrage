import { BellRing, CheckCircle2, KeyRound, Send, ShieldCheck } from 'lucide-react'
import { FormEvent, useEffect, useState } from 'react'

import {
  getNotificationSettings,
  queueNotificationTest,
  saveNotificationSettings,
} from '../api/client'
import type { NotificationSettings } from '../api/client'
import { useAuth } from '../auth/AuthProvider'
import { StatusBadge } from '../components/StatusBadge'


const emptySettings: NotificationSettings = {
  configured: false,
  enabled: false,
  token_masked: null,
  transaction_enabled: true,
  network_enabled: true,
  risk_enabled: true,
  service_enabled: true,
  quiet_minutes: 5,
  version: 1,
  last_request_at: null,
  last_request_status: null,
  last_message_id: null,
}

const categoryFields = [
  ['transaction_enabled', '仓位变动推送', '首单、补仓、聚合止盈和一键平仓实际成交后推送'],
  ['network_enabled', '网络与恢复', '行情断线、连续 API 失败和恢复结果'],
  ['risk_enabled', '风险告警', 'MMR、预算限制和仓位一致性'],
  ['service_enabled', '服务故障', 'worker、数据库和后台任务异常'],
] as const

export function NotificationSettingsPage() {
  const { csrfToken } = useAuth()
  const [settings, setSettings] = useState<NotificationSettings>(emptySettings)
  const [token, setToken] = useState('')
  const [loading, setLoading] = useState(true)
  const [saving, setSaving] = useState(false)
  const [testing, setTesting] = useState(false)
  const [error, setError] = useState('')
  const [notice, setNotice] = useState('')

  useEffect(() => {
    getNotificationSettings()
      .then(setSettings)
      .catch((caught) => setError(caught instanceof Error ? caught.message : '无法读取推送配置'))
      .finally(() => setLoading(false))
  }, [])

  async function persist() {
    const saved = await saveNotificationSettings({
      token,
      enabled: settings.enabled,
      transaction_enabled: settings.transaction_enabled,
      network_enabled: settings.network_enabled,
      risk_enabled: settings.risk_enabled,
      service_enabled: settings.service_enabled,
      quiet_minutes: settings.quiet_minutes,
    }, csrfToken)
    setSettings(saved)
    setToken('')
    return saved
  }

  async function submit(event: FormEvent) {
    event.preventDefault()
    setSaving(true)
    setError('')
    setNotice('')
    try {
      await persist()
      setNotice('配置已安全保存')
    } catch {
      setError('保存推送配置失败，请检查输入后重试')
    } finally {
      setSaving(false)
    }
  }

  async function sendTest() {
    setTesting(true)
    setError('')
    setNotice('')
    try {
      if (token || !settings.configured) await persist()
      await queueNotificationTest(csrfToken)
      setNotice('测试消息已入队，等待后台发送')
    } catch {
      setError('测试消息入队失败，请检查配置后重试')
    } finally {
      setTesting(false)
    }
  }

  function updateBoolean(field: typeof categoryFields[number][0], value: boolean) {
    setSettings((current) => ({ ...current, [field]: value }))
  }

  return (
    <main className="page notification-page">
      <div className="page-heading">
        <div><span className="eyebrow">APP NOTIFICATIONS</span><h1>PushPlus 推送</h1><p>全局 Token 加密保存；浏览器只读取配置状态和末四位掩码。</p></div>
        <StatusBadge tone={settings.enabled ? 'success' : 'warning'}>{settings.enabled ? '推送已启用' : '推送已关闭'}</StatusBadge>
      </div>
      <div className="security-banner"><ShieldCheck /><div><strong>推送服务与交易执行完全隔离</strong><p>消息只包含脱敏摘要；发送失败会在后台重试，不会阻塞下单、撤单或改变策略状态。</p></div></div>
      {error && <div className="form-error page-error" role="alert">{error}</div>}
      {notice && <div className="notification-success" role="status"><CheckCircle2 size={17} />{notice}</div>}
      {loading ? <div className="panel loading-panel">正在读取推送配置…</div> : (
        <form className="notification-layout" onSubmit={submit}>
          <section className="panel notification-main">
            <div className="panel__heading"><div><span className="eyebrow">SECURE TOKEN</span><h2>连接设置</h2></div><KeyRound /></div>
            <label>PushPlus Token
              <input type="password" value={token} onChange={(event) => setToken(event.target.value)} autoComplete="new-password" placeholder={settings.configured ? '留空表示保留现有 Token' : '输入 PushPlus Token'} />
            </label>
            <div className="notification-token-state"><span>当前配置</span><code>{settings.token_masked || '尚未配置'}</code></div>
            <label className="toggle-row notification-master-toggle"><span><b>启用 PushPlus</b><small>关闭后待发普通消息会跳过</small></span><input type="checkbox" aria-label="启用 PushPlus" checked={settings.enabled} onChange={(event) => setSettings({ ...settings, enabled: event.target.checked })} /><i /></label>
            <label>重复告警静默时间
              <div className="unit-input"><input aria-label="重复告警静默时间" type="number" min="1" max="60" value={settings.quiet_minutes} onChange={(event) => setSettings({ ...settings, quiet_minutes: Number(event.target.value) })} required /><span>分钟</span></div>
            </label>
            <div className="notification-actions"><button type="button" className="button button--secondary" onClick={() => void sendTest()} disabled={testing || saving}><Send size={16} />{testing ? '正在入队…' : '发送测试消息'}</button><button className="button button--primary" disabled={saving || testing}>{saving ? '正在保存…' : '保存推送配置'}</button></div>
          </section>
          <section className="panel notification-categories">
            <div className="panel__heading"><div><span className="eyebrow">EVENT FILTERS</span><h2>告警分类</h2></div><BellRing /></div>
            <p className="notification-required-note">执行异常始终推送，不受下方分类开关影响。</p>
            <div className="notification-switches">
              {categoryFields.map(([field, label, description]) => (
                <label className="toggle-row" key={field}><span><b>{label}</b><small>{description}</small></span><input type="checkbox" aria-label={label} checked={settings[field]} onChange={(event) => updateBoolean(field, event.target.checked)} /><i /></label>
              ))}
            </div>
            <div className="notification-last"><span>最近请求</span><b>{settings.last_request_at ? new Date(settings.last_request_at).toLocaleString('zh-CN') : '尚无记录'}</b><span>请求状态</span><b>{settings.last_request_status === 'accepted' ? 'PushPlus 已受理' : settings.last_request_status || '—'}</b><span>消息流水号</span><code>{settings.last_message_id || '—'}</code></div>
            <p className="notification-disclaimer">“已受理”仅表示 PushPlus 服务端接受了异步请求，不代表 APP 已实际送达。</p>
          </section>
        </form>
      )}
    </main>
  )
}
