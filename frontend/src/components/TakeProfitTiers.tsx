import { GitMerge, TrendingDown } from 'lucide-react'

import { TakeProfitTier } from '../domain/strategyDefaults'

export function TakeProfitTiers({ tiers, onChange, disabled = false }: { tiers: TakeProfitTier[]; onChange: (tiers: TakeProfitTier[]) => void; disabled?: boolean }) {
  function update(tierNo: number, field: keyof TakeProfitTier, value: number) {
    onChange(tiers.map((tier) => tier.tier_no === tierNo ? { ...tier, [field]: value } : tier))
  }
  return <section className="config-section">
    <div className="config-section__heading"><div><span className="section-index">03</span><div><h2>聚合移动止盈</h2><p>系统仅追踪当前尾单组合，并按虚拟组合总盈亏跟踪峰值。</p></div></div></div>
    <div className="formula-card"><div className="formula-icon"><GitMerge /></div><div><span>唯一组合仓位</span><strong>完整尾单 + 计划首仓张数</strong><code>50% ÷ N，四舍五入，最低 1 张</code></div></div>
    <div className="tier-grid">{tiers.map((tier) => <article className="tier-card" key={tier.tier_no}><header><span>档位 {tier.tier_no}</span><TrendingDown size={16} /></header><strong>{tier.activation_profit_rate}% / 回撤 {tier.peak_drawdown_rate}%</strong><div className="tier-inputs"><label>激活收益率<div className="unit-input"><input disabled={disabled} type="number" value={tier.activation_profit_rate} step="0.1" onChange={(event) => update(tier.tier_no, 'activation_profit_rate', Number(event.target.value))} /><span>%</span></div></label><label>峰值回撤<div className="unit-input"><input disabled={disabled} type="number" value={tier.peak_drawdown_rate} step="1" onChange={(event) => update(tier.tier_no, 'peak_drawdown_rate', Number(event.target.value))} /><span>%</span></div></label></div></article>)}</div>
    <div className="warning-note">虚拟组合只用于计算移动止盈；真实平仓会完整平掉尾单，并从最老仓开始扣减可用的计划张数。跳空、滑点、手续费和资金费可能使最终结果低于触发线。</div>
  </section>
}
