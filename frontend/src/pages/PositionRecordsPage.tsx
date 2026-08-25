import { ArrowDownToLine, ArrowUpFromLine, ReceiptText } from 'lucide-react'
import { useEffect, useState } from 'react'

import { apiRequest } from '../api/client'
import { StatusBadge } from '../components/StatusBadge'

type RecordItem = { id: number; strategy_id: number; strategy_name: string; strategy_group_id: number | null; strategy_group_name: string | null; run_id: number; symbol: string; side: 'long' | 'short'; action: 'open' | 'close'; purpose: string; quantity: string; price: string; fee: string; occurred_at: string; cross_symbol_aggregate_group_id: number | null; cross_symbol_role: 'source' | 'target' | null; cross_symbol_peer_contract: string | null }
const purposeLabel: Record<string, string> = { initial: '首单开仓', replenishment: '补仓', take_profit: '聚合止盈', cross_take_profit: '跨币种聚合止盈', emergency_close: '一键平仓' }

export function PositionRecordsPage() {
  const [items, setItems] = useState<RecordItem[]>([])
  const [error, setError] = useState('')
  useEffect(() => { let cancelled = false; const load = async () => { try { const result = await apiRequest<{ items: RecordItem[] }>('/statistics/position-records'); if (!cancelled) { setItems(result.items); setError('') } } catch (caught) { if (!cancelled) setError(caught instanceof Error ? caught.message : '仓位记录读取失败') } }; void load(); const timer = window.setInterval(load, 3_000); return () => { cancelled = true; window.clearInterval(timer) } }, [])
  return <main className="page"><div className="page-heading"><div><span className="eyebrow">POSITION FILLS</span><h1>仓位记录</h1><p>只记录真实成交的开仓、补仓、聚合止盈和一键平仓；挂单、撤单与状态检查不记入。</p></div><StatusBadge tone="neutral">成交记录</StatusBadge></div>{error && <div className="form-error page-error">{error}</div>}<section className="panel table-panel"><div className="data-table-wrap"><table className="data-table"><thead><tr><th>时间</th><th>策略组 / 合约</th><th>交易</th><th>用途</th><th>数量</th><th>成交价</th><th>手续费</th><th>运行</th></tr></thead><tbody>{items.map((item) => <tr key={item.id}><td>{new Date(item.occurred_at).toLocaleString('zh-CN', { hour12: false })}</td><td><strong>{item.strategy_group_name ?? item.strategy_name}</strong><small>{item.symbol}{item.cross_symbol_peer_contract ? ` ↔ ${item.cross_symbol_peer_contract}` : ''}</small></td><td><span className={item.action === 'open' ? 'positive' : 'negative'}>{item.action === 'open' ? <ArrowDownToLine size={14} /> : <ArrowUpFromLine size={14} />}{item.side === 'long' ? '多仓' : '空仓'} · {item.action === 'open' ? '开仓' : '平仓'}</span></td><td>{item.cross_symbol_aggregate_group_id ? `跨币种聚合${item.cross_symbol_role === 'source' ? '源腿' : '目标腿'} #${item.cross_symbol_aggregate_group_id}` : (purposeLabel[item.purpose] ?? item.purpose)}</td><td>{item.quantity} 张</td><td>{item.price}</td><td>{item.fee} U</td><td>#{item.run_id}</td></tr>)}</tbody></table></div>{items.length === 0 && <div className="empty-state"><div className="empty-state__icon"><ReceiptText /></div><h3>还没有成交记录</h3><p>策略产生真实买卖成交后会自动出现。</p></div>}</section></main>
}
