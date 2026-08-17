import { ArrowRight, Database, KeyRound, ShieldCheck } from 'lucide-react'
import { FormEvent, useState } from 'react'

import { useAuth } from '../auth/AuthProvider'

export function InitializePage() {
  const { initialize } = useAuth()
  const [password, setPassword] = useState('')
  const [confirm, setConfirm] = useState('')
  const [error, setError] = useState('')
  const [submitting, setSubmitting] = useState(false)

  async function submit(event: FormEvent) {
    event.preventDefault()
    if (password !== confirm) return setError('两次输入的密码不一致')
    if (password.length < 12) return setError('管理员密码至少需要 12 位')
    setSubmitting(true)
    setError('')
    try {
      await initialize(password)
    } catch (caught) {
      setError(caught instanceof Error ? caught.message : '初始化失败')
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <main className="auth-page">
      <section className="auth-intro">
        <div className="auth-logo"><KeyRound size={24} /></div>
        <span className="eyebrow">HEDGEGRID · LOCAL CONSOLE</span>
        <h1>把策略参数和<br />交易凭据留在自己手里</h1>
        <p>这是一个本地优先的 Gate 永续合约只读控制台。第一阶段只负责读取和配置，不会触碰交易执行。</p>
        <div className="auth-points">
          <div><ShieldCheck /><span><strong>只读边界</strong><small>代码中没有下单、撤单接口</small></span></div>
          <div><Database /><span><strong>加密存储</strong><small>凭据密文保存在本机数据库</small></span></div>
        </div>
      </section>
      <section className="auth-card-wrap">
        <form className="auth-card" onSubmit={submit}>
          <span className="step-label">首次使用 · 1 / 1</span>
          <h2>初始化管理账户</h2>
          <p>先为本机控制台创建管理员密码</p>
          <label>管理员密码<input type="password" autoComplete="new-password" value={password} onChange={(event) => setPassword(event.target.value)} placeholder="至少 12 位" /></label>
          <label>确认密码<input type="password" autoComplete="new-password" value={confirm} onChange={(event) => setConfirm(event.target.value)} placeholder="再次输入密码" /></label>
          {error && <div className="form-error" role="alert">{error}</div>}
          <button className="button button--primary button--wide" disabled={submitting}>{submitting ? '正在初始化…' : '创建并进入控制台'}<ArrowRight size={18} /></button>
          <p className="auth-note">系统没有默认密码，忘记密码需要本机恢复数据库。</p>
        </form>
      </section>
    </main>
  )
}

