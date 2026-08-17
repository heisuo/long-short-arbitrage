import { KeyRound, ShieldCheck } from 'lucide-react'
import { FormEvent, useState } from 'react'

import { useAuth } from '../auth/AuthProvider'


export function SecuritySettingsPage() {
  const { changePassword } = useAuth()
  const [currentPassword, setCurrentPassword] = useState('')
  const [newPassword, setNewPassword] = useState('')
  const [confirmation, setConfirmation] = useState('')
  const [saving, setSaving] = useState(false)
  const [error, setError] = useState('')

  async function submit(event: FormEvent) {
    event.preventDefault()
    setError('')
    if (newPassword.length < 12) {
      setError('新密码至少需要 12 位')
      return
    }
    if (newPassword !== confirmation) {
      setError('两次输入的新密码不一致')
      return
    }

    setSaving(true)
    try {
      await changePassword(currentPassword, newPassword)
    } catch (caught) {
      setError(caught instanceof Error ? caught.message : '修改密码失败，请稍后重试')
    } finally {
      setSaving(false)
    }
  }

  return (
    <main className="page security-settings-page">
      <div className="page-heading">
        <div><span className="eyebrow">ACCOUNT SECURITY</span><h1>安全设置</h1><p>更新控制台管理员密码，并撤销所有设备上的现有登录会话。</p></div>
      </div>
      <div className="security-settings-layout">
        <div className="security-banner"><ShieldCheck /><div><strong>修改密码不会影响量化运行</strong><p>策略 Worker、交易所持仓和订单保持运行；修改成功后，仅所有网页端需要使用新密码重新登录。</p></div></div>
        <form className="panel security-password-form" onSubmit={submit}>
          <div className="panel__heading"><div><span className="eyebrow">ADMIN PASSWORD</span><h2>修改管理员密码</h2></div><KeyRound /></div>
          {error && <div className="form-error" role="alert">{error}</div>}
          <label htmlFor="current-password">当前密码</label>
          <input id="current-password" type="password" autoComplete="current-password" value={currentPassword} onChange={(event) => setCurrentPassword(event.target.value)} required />
          <label htmlFor="new-password">新密码</label>
          <input id="new-password" type="password" autoComplete="new-password" minLength={12} value={newPassword} onChange={(event) => setNewPassword(event.target.value)} required />
          <small className="field-hint">至少 12 位，建议使用大小写字母、数字和符号组合。</small>
          <label htmlFor="new-password-confirmation">确认新密码</label>
          <input id="new-password-confirmation" type="password" autoComplete="new-password" minLength={12} value={confirmation} onChange={(event) => setConfirmation(event.target.value)} required />
          <div className="security-password-form__actions">
            <button className="button button--primary" disabled={saving}>{saving ? '正在修改…' : '修改管理员密码'}</button>
          </div>
        </form>
      </div>
    </main>
  )
}
