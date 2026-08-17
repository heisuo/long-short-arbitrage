import { ArrowRight, LockKeyhole, ShieldCheck } from 'lucide-react'
import { FormEvent, useState } from 'react'

import { useAuth } from '../auth/AuthProvider'

export function LoginPage() {
  const { login } = useAuth()
  const [password, setPassword] = useState('')
  const [error, setError] = useState('')
  const [submitting, setSubmitting] = useState(false)

  async function submit(event: FormEvent) {
    event.preventDefault()
    setSubmitting(true)
    setError('')
    try {
      await login(password)
    } catch (caught) {
      setError(caught instanceof Error ? caught.message : '登录失败')
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <main className="login-page">
      <form className="auth-card login-card" onSubmit={submit}>
        <div className="login-icon"><LockKeyhole /></div>
        <span className="eyebrow">HEDGEGRID</span>
        <h1>欢迎回来</h1>
        <p>登录本机多空双开策略控制台</p>
        <label>管理员密码<input aria-label="管理员密码" type="password" autoFocus autoComplete="current-password" value={password} onChange={(event) => setPassword(event.target.value)} /></label>
        {error && <div className="form-error" role="alert">{error}</div>}
        <button className="button button--primary button--wide" disabled={submitting}>{submitting ? '正在登录…' : '登录控制台'}<ArrowRight size={18} /></button>
        <div className="readonly-note"><ShieldCheck size={16} />Gate API 保持只读权限</div>
      </form>
    </main>
  )
}

