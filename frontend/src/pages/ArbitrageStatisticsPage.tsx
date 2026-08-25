import { BadgeDollarSign, ChartNoAxesCombined } from 'lucide-react'
import { useEffect, useState } from 'react'

import { apiRequest } from '../api/client'
import { ProfitLineChart } from '../components/ProfitLineChart'
import { StatusBadge } from '../components/StatusBadge'

type StatRow = { strategy_id: number; strategy_name: string; strategy_group_id: number | null; strategy_group_name: string | null; symbol: string; gross_realized_pnl: string; fees: string; net_arbitrage_pnl: string; aggregate_exit_count: number; cross_symbol_source_exit_count: number; cross_symbol_target_exit_count: number; calculation_complete: boolean }
type Stats = { period: Period; rows: StatRow[] }
type Period = 'current_cycle' | 'today' | 'all_time'
type TrendRange = '7d' | '1m' | '6m' | '1y'
type TrendPoint = { date: string; daily_net_arbitrage_pnl: string; cumulative_net_arbitrage_pnl: string; aggregate_exit_count: number }
type TrendStats = { range: TrendRange; timezone: 'Asia/Shanghai'; calculation_complete: boolean; points: TrendPoint[] }

const labels: Record<Period, string> = { current_cycle: '本轮', today: '今日', all_time: '累计' }
const trendLabels: Record<TrendRange, string> = { '7d': '近 7 天', '1m': '近 1 个月', '6m': '近半年', '1y': '近 1 年' }
const signed = (value: string) => `${Number(value) >= 0 ? '+' : ''}${value}`

export function ArbitrageStatisticsPage() {
  const [period, setPeriod] = useState<Period>('current_cycle')
  const [stats, setStats] = useState<Stats>({ period: 'current_cycle', rows: [] })
  const [trendRange, setTrendRange] = useState<TrendRange>('7d')
  const [trend, setTrend] = useState<TrendStats>({ range: '7d', timezone: 'Asia/Shanghai', calculation_complete: true, points: [] })
  const [statsError, setStatsError] = useState('')
  const [trendError, setTrendError] = useState('')
  useEffect(() => {
    let cancelled = false
    async function load() {
      try { const result = await apiRequest<Stats>(`/statistics/arbitrage?period=${period}`); if (!cancelled) { setStats(result); setStatsError('') } }
      catch (caught) { if (!cancelled) setStatsError(caught instanceof Error ? caught.message : '统计数据读取失败') }
    }
    void load(); const timer = window.setInterval(load, 5_000)
    return () => { cancelled = true; window.clearInterval(timer) }
  }, [period])
  useEffect(() => {
    let cancelled = false
    async function load() {
      try { const result = await apiRequest<TrendStats>(`/statistics/arbitrage/daily?range=${trendRange}`); if (!cancelled) { setTrend(result); setTrendError('') } }
      catch (caught) { if (!cancelled) setTrendError(caught instanceof Error ? caught.message : '套利趋势读取失败') }
    }
    void load(); const timer = window.setInterval(load, 30_000)
    return () => { cancelled = true; window.clearInterval(timer) }
  }, [trendRange])

  const dailyPoints = trend.points.map((point) => ({ date: point.date, value: Number(point.daily_net_arbitrage_pnl), displayValue: point.daily_net_arbitrage_pnl }))
  const cumulativePoints = trend.points.map((point) => ({ date: point.date, value: Number(point.cumulative_net_arbitrage_pnl), displayValue: point.cumulative_net_arbitrage_pnl }))
  const selectTrendRange = (next: TrendRange) => {
    setTrendRange(next)
    setTrend({ range: next, timezone: 'Asia/Shanghai', calculation_complete: true, points: [] })
    setTrendError('')
  }

  return <main className="page">
    <div className="page-heading"><div><span className="eyebrow">REALIZED ARBITRAGE</span><h1>套利统计</h1><p>只统计已有策略按“完整尾单＋四舍五入后的计划首仓张数”实际成交产生的聚合止盈利润，多空合并展示。</p></div><StatusBadge tone="success">不含浮盈浮亏</StatusBadge></div>
    {(statsError || trendError) && <div className="form-error page-error">{statsError || trendError}</div>}
    <section className="profit-trend-section">
      <div className="profit-trend-toolbar"><div><h2>套利利润趋势</h2><p>按北京时间归集；累计曲线保留窗口之前的历史套利基线。</p></div><div className="trend-range-tabs" role="group" aria-label="套利趋势时间范围">{(Object.keys(trendLabels) as TrendRange[]).map((item) => <button className={trendRange === item ? 'button button--primary button--small' : 'button button--secondary button--small'} key={item} onClick={() => selectTrendRange(item)}>{trendLabels[item]}</button>)}</div></div>
      <div className="profit-chart-grid">
        <ProfitLineChart title="每日套利金额" accessibleLabel="每日套利金额折线图" latestLabel="最新每日套利" points={dailyPoints} color="#079888" />
        <ProfitLineChart title="累计套利金额" accessibleLabel="累计套利金额折线图" latestLabel="最新累计套利" points={cumulativePoints} color="#e7773c" includeZero={false} />
      </div>
      {!trend.calculation_complete && <p className="statistics-warning">部分历史成交缺少完整核算依据，趋势图仅展示已可靠核算的数据。</p>}
    </section>
    <div className="period-tabs" role="tablist">{(Object.keys(labels) as Period[]).map((item) => <button className={period === item ? 'button button--primary' : 'button button--secondary'} key={item} onClick={() => setPeriod(item)}>{labels[item]}</button>)}</div>
    <section className="statistics-grid">
      {stats.rows.map((row) => <article className="panel statistics-card" key={row.strategy_id}>
        <div className="panel__heading"><div><span className="eyebrow">{row.strategy_group_id ? `策略组 #${row.strategy_group_id} · ${row.symbol}` : row.symbol}</span><h2>{row.strategy_group_name ?? row.strategy_name}</h2></div><StatusBadge tone={row.calculation_complete ? 'success' : 'warning'}>{labels[period]}</StatusBadge></div>
        <div className="realized-stat-grid"><div><BadgeDollarSign /><span>已核算套利净利润</span><strong className={Number(row.net_arbitrage_pnl) >= 0 ? 'positive' : 'negative'}>{signed(row.net_arbitrage_pnl)} U</strong></div><dl><div><dt>聚合止盈次数</dt><dd>{row.aggregate_exit_count}</dd></div><div><dt>跨币种角色</dt><dd>源腿 {row.cross_symbol_source_exit_count} / 目标腿 {row.cross_symbol_target_exit_count}</dd></div><div><dt>已实现价差</dt><dd>{signed(row.gross_realized_pnl)} U</dd></div><div><dt>本次止盈手续费合计</dt><dd>{signed(row.fees)} U</dd></div><div><dt>统计范围</dt><dd>多空合并</dd></div></dl></div>
        {!row.calculation_complete && <p className="statistics-warning">存在缺少合约乘数或分配凭证的历史成交，当前结果未标记为完整。</p>}
      </article>)}
      {stats.rows.length === 0 && <div className="empty-state panel"><div className="empty-state__icon"><ChartNoAxesCombined /></div><h3>还没有策略</h3><p>这里只展示已保存策略的聚合止盈利润，不展示账户里的手动币种和浮动盈亏。</p></div>}
    </section>
  </main>
}
