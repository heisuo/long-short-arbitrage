import { BadgeDollarSign, ChartNoAxesCombined } from 'lucide-react'
import { useEffect, useState } from 'react'

import { apiRequest } from '../api/client'
import { StatusBadge } from '../components/StatusBadge'

type StatRow = { strategy_id: number; strategy_name: string; symbol: string; gross_realized_pnl: string; fees: string; net_arbitrage_pnl: string; aggregate_exit_count: number; calculation_complete: boolean }
type Stats = { period: Period; rows: StatRow[] }
type Period = 'current_cycle' | 'today' | 'all_time'

const labels: Record<Period, string> = { current_cycle: '本轮', today: '今日', all_time: '累计' }
const signed = (value: string) => `${Number(value) >= 0 ? '+' : ''}${value}`

export function ArbitrageStatisticsPage() {
  const [period, setPeriod] = useState<Period>('current_cycle')
  const [stats, setStats] = useState<Stats>({ period: 'current_cycle', rows: [] })
  const [error, setError] = useState('')
  useEffect(() => {
    let cancelled = false
    async function load() {
      try { const result = await apiRequest<Stats>(`/statistics/arbitrage?period=${period}`); if (!cancelled) { setStats(result); setError('') } }
      catch (caught) { if (!cancelled) setError(caught instanceof Error ? caught.message : '统计数据读取失败') }
    }
    void load(); const timer = window.setInterval(load, 5_000)
    return () => { cancelled = true; window.clearInterval(timer) }
  }, [period])

  return <main className="page">
    <div className="page-heading"><div><span className="eyebrow">REALIZED ARBITRAGE</span><h1>套利统计</h1><p>只统计已有策略按“完整尾单＋四舍五入后的计划首仓张数”实际成交产生的聚合止盈利润，多空合并展示。</p></div><StatusBadge tone="success">不含浮盈浮亏</StatusBadge></div>
    {error && <div className="form-error page-error">{error}</div>}
    <div className="period-tabs" role="tablist">{(Object.keys(labels) as Period[]).map((item) => <button className={period === item ? 'button button--primary' : 'button button--secondary'} key={item} onClick={() => setPeriod(item)}>{labels[item]}</button>)}</div>
    <section className="statistics-grid">
      {stats.rows.map((row) => <article className="panel statistics-card" key={row.strategy_id}>
        <div className="panel__heading"><div><span className="eyebrow">{row.symbol}</span><h2>{row.strategy_name}</h2></div><StatusBadge tone={row.calculation_complete ? 'success' : 'warning'}>{labels[period]}</StatusBadge></div>
        <div className="realized-stat-grid"><div><BadgeDollarSign /><span>已核算套利净利润</span><strong className={Number(row.net_arbitrage_pnl) >= 0 ? 'positive' : 'negative'}>{signed(row.net_arbitrage_pnl)} U</strong></div><dl><div><dt>聚合止盈次数</dt><dd>{row.aggregate_exit_count}</dd></div><div><dt>已实现价差</dt><dd>{signed(row.gross_realized_pnl)} U</dd></div><div><dt>本次止盈手续费合计</dt><dd>{signed(row.fees)} U</dd></div><div><dt>统计范围</dt><dd>多空合并</dd></div></dl></div>
        {!row.calculation_complete && <p className="statistics-warning">存在缺少合约乘数或分配凭证的历史成交，当前结果未标记为完整。</p>}
      </article>)}
      {stats.rows.length === 0 && <div className="empty-state panel"><div className="empty-state__icon"><ChartNoAxesCombined /></div><h3>还没有策略</h3><p>这里只展示已保存策略的聚合止盈利润，不展示账户里的手动币种和浮动盈亏。</p></div>}
    </section>
  </main>
}
