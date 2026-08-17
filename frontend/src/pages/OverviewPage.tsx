import { Activity, ArrowUpRight, CircleDollarSign, KeyRound, Layers3, RadioTower, ShieldCheck, WalletCards } from 'lucide-react'
import { useEffect, useState } from 'react'
import { Link } from 'react-router-dom'

import { apiRequest, getWorkerStatus, type WorkerStatus } from '../api/client'
import { StatusBadge } from '../components/StatusBadge'

type Connection = { id: number; name: string; status: string }
type Summary = { total: string; available: string; unrealized_pnl: string; position_margin: string; order_margin: string; in_dual_mode: boolean }
type Position = { symbol: string; side: 'long' | 'short'; size: string; entry_price: string; mark_price: string; leverage: string; unrealized_pnl: string; liquidation_price: string | null }
type Strategy = { status: string }

const emptySummary: Summary = { total: '0', available: '0', unrealized_pnl: '0', position_margin: '0', order_margin: '0', in_dual_mode: false }
const emptyWorker: WorkerStatus = { enabled: false, phase: 'stopped', online: false, environment: 'testnet', observer_only: true, active_runs: 0, active_contracts: 0, consecutive_rest_failures: 0, last_heartbeat_at: null, last_ws_message_at: null, last_rest_success_at: null, last_error_code: null }

type WorkerPresentation = { label: string; tone: 'success' | 'warning' | 'neutral' | 'danger' }

export function workerPresentation(status: Pick<WorkerStatus, 'enabled' | 'online' | 'phase'> & Partial<Pick<WorkerStatus, 'observer_only'>>): WorkerPresentation {
  const observerOnly = status.observer_only ?? true
  if (!status.enabled) return { label: observerOnly ? '观察 Worker 未启用' : '实盘 Worker 未启用', tone: 'neutral' }
  if (!status.online) return { label: observerOnly ? '观察 Worker 离线' : '实盘 Worker 离线', tone: 'danger' }
  const states: Record<WorkerStatus['phase'], WorkerPresentation> = {
    stopped: { label: '已停止', tone: 'neutral' },
    starting: { label: '正在启动', tone: 'warning' },
    reconciling: { label: '正在恢复核对', tone: 'warning' },
    observing: { label: observerOnly ? '模拟盘观察中' : '实盘策略运行中', tone: 'success' },
    paused: { label: observerOnly ? '观察已暂停' : '实盘执行已暂停', tone: 'warning' },
    error: { label: observerOnly ? '观察进程异常' : '实盘执行异常', tone: 'danger' },
  }
  return states[status.phase]
}

export function OverviewPage() {
  const [connection, setConnection] = useState<Connection | null>(null)
  const [summary, setSummary] = useState(emptySummary)
  const [positions, setPositions] = useState<Position[]>([])
  const [strategies, setStrategies] = useState<Strategy[]>([])
  const [worker, setWorker] = useState<WorkerStatus>(emptyWorker)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')

  useEffect(() => {
    async function load() {
      try {
        const [connections, strategyItems, workerStatus] = await Promise.all([
          apiRequest<Connection[]>('/connections'), apiRequest<Strategy[]>('/strategies'), getWorkerStatus(),
        ])
        const safeStrategies = Array.isArray(strategyItems) ? strategyItems : []
        const safeConnections = Array.isArray(connections) ? connections : []
        setStrategies(safeStrategies)
        setWorker(workerStatus)
        const active = safeConnections.find((item) => item.status === 'valid') ?? null
        setConnection(active)
        if (active) {
          const [account, positionItems] = await Promise.all([
            apiRequest<Summary>(`/gate/account/summary?connection_id=${active.id}`),
            apiRequest<Position[]>(`/gate/account/positions?connection_id=${active.id}`),
          ])
          setSummary(account); setPositions(positionItems)
        }
      } catch (caught) {
        setError(caught instanceof Error ? caught.message : '总览数据读取失败')
      } finally { setLoading(false) }
    }
    void load()
  }, [])

  useEffect(() => {
    let cancelled = false
    const timer = window.setInterval(() => {
      void getWorkerStatus().then((status) => {
        if (!cancelled) setWorker(status)
      }).catch(() => {
        // Keep the last safe status; the server derives offline from lease + heartbeat.
      })
    }, 5_000)
    return () => {
      cancelled = true
      window.clearInterval(timer)
    }
  }, [])

  const unrealized = Number(summary.unrealized_pnl)
  const workerView = workerPresentation(worker)
  const isLiveExecution = worker.environment === 'live' && !worker.observer_only
  return <main className="page">
    <div className="page-heading"><div><span className="eyebrow">CONTROL CENTER</span><h1>总览</h1><p>账户只读数据、策略草稿和风险预算集中在这里。</p></div><div className="heading-actions"><StatusBadge tone="success"><ShieldCheck size={14} /> 只读连接</StatusBadge><Link className="button button--primary" to="/strategies/new">新建策略 <ArrowUpRight size={17} /></Link></div></div>
    {error && <div className="form-error page-error">{error}</div>}
    <section className="metrics-grid">
      <article className="metric-card"><div className="metric-card__top"><span>期货总余额</span><WalletCards /></div><strong>{connection ? summary.total : '—'} USDT</strong><small>{connection ? connection.name : '添加 API 连接后同步'}</small></article>
      <article className="metric-card"><div className="metric-card__top"><span>可用余额</span><CircleDollarSign /></div><strong>{connection ? summary.available : '—'} USDT</strong><small>仅作仓位预算参考</small></article>
      <article className="metric-card"><div className="metric-card__top"><span>未实现盈亏</span><Layers3 /></div><strong className={unrealized >= 0 ? 'positive' : 'negative'}>{connection ? `${unrealized >= 0 ? '+' : ''}${summary.unrealized_pnl}` : '—'} USDT</strong><small>{strategies.filter((item) => item.status === 'validated').length} 个已校验策略</small></article>
      <article className="metric-card metric-card--accent"><div className="metric-card__top"><span>API 状态</span><KeyRound /></div><strong>{connection ? '只读连接正常' : '等待接入'}</strong><Link to="/connections">{connection ? '管理 API 连接' : '配置 Gate API'} →</Link></article>
    </section>
    <section className="worker-status-panel" aria-label={isLiveExecution ? '实盘量化 Worker 状态' : '模拟盘观察 Worker 状态'}>
      <div className="worker-status-panel__icon"><RadioTower size={20} /></div>
      <div className="worker-status-panel__copy"><span className="eyebrow">{isLiveExecution ? 'LIVE EXECUTION' : 'TESTNET OBSERVER'}</span><strong>{workerView.label}</strong><small>{isLiveExecution ? '按已校验策略自动管理真实委托' : '仅观察，不会自动下单'}</small></div>
      <div className="worker-status-panel__counts"><Activity size={16} /><span>{worker.active_runs} 个运行 · {worker.active_contracts} 个合约</span></div>
      <StatusBadge tone={workerView.tone}>{worker.online ? '在线' : '离线'}{worker.last_error_code ? ` · ${worker.last_error_code}` : ''}</StatusBadge>
    </section>
    <section className="content-grid">
      <article className="panel panel--large"><div className="panel__heading"><div><span className="eyebrow">POSITIONS</span><h2>当前持仓</h2></div><StatusBadge tone={positions.length ? 'success' : 'neutral'}>{loading ? '同步中' : `${positions.length} 个仓位`}</StatusBadge></div>
        {positions.length > 0 ? <div className="data-table-wrap position-table-wrap"><table className="data-table"><thead><tr><th>合约</th><th>方向</th><th>数量</th><th>开仓价</th><th>标记价</th><th>杠杆</th><th>未实现盈亏</th></tr></thead><tbody>{positions.map((item, index) => <tr key={`${item.symbol}-${item.side}-${index}`}><td><strong>{item.symbol}</strong></td><td><StatusBadge tone={item.side === 'long' ? 'success' : 'warning'}>{item.side === 'long' ? '多仓' : '空仓'}</StatusBadge></td><td>{item.size}</td><td>{item.entry_price}</td><td>{item.mark_price}</td><td>{Number(item.leverage)}x</td><td className={Number(item.unrealized_pnl) >= 0 ? 'positive' : 'negative'}>{Number(item.unrealized_pnl) >= 0 ? '+' : ''}{item.unrealized_pnl}</td></tr>)}</tbody></table></div> : <div className="empty-state"><div className="empty-state__icon"><WalletCards /></div><h3>{connection ? '当前没有持仓' : '还没有账户数据'}</h3><p>{connection ? 'Gate 返回的永续合约仓位为空。' : '添加 Gate 永续合约只读 API 后，这里会显示多空持仓、开仓价和未实现盈亏。'}</p>{!connection && <Link className="button button--secondary" to="/connections">添加 API 连接</Link>}</div>}
      </article>
      <article className="panel risk-card"><span className="eyebrow">DEFAULT RISK MAP</span><h2>默认单边仓位上限</h2><div className="risk-number"><strong>32</strong><span>× B</span></div><p>30 层固定补仓 30B + 加倍后的单边首单 2B</p><div className="risk-bar"><span style={{ width: '31%' }} /><i style={{ left: '31%' }} /></div><div className="risk-labels"><span>1–10层<br /><b>常规观察</b></span><span>11–30层<br /><b>高风险区</b></span></div></article>
    </section>
  </main>
}
