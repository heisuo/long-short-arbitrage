import { AlertTriangle, Layers3 } from 'lucide-react'

import { cumulativeUnits, ReplenishmentRule } from '../domain/strategyDefaults'

export function RiskPreview({ rules, baseMargin, leverage, openingDouble, maxLayers }: { rules: ReplenishmentRule[]; baseMargin: number; leverage: number; openingDouble: boolean; maxLayers: number }) {
  const replenishment = cumulativeUnits(rules, maxLayers)
  const normal = replenishment + 1
  const doubled = replenishment + (openingDouble ? 2 : 1)
  const margin = baseMargin * doubled
  const notional = margin * leverage
  const formatter = new Intl.NumberFormat('zh-CN', { maximumFractionDigits: 4 })
  return <aside className="preview-card">
    <header><div><span className="eyebrow">MAX POSITION PREVIEW</span><h2>单边最大仓位</h2></div><Layers3 /></header>
    <div className="preview-units"><div><span>补仓累计</span><strong>{replenishment}B</strong></div><i>+</i><div><span>含初始首单</span><strong>{normal}B</strong></div><i>→</i><div className="preview-units__final"><span>{openingDouble ? '开仓加倍后' : '不开仓加倍'}</span><strong>{doubled}B</strong></div></div>
    <dl><div><dt>单边预计保证金</dt><dd>{formatter.format(margin)} USDT</dd></div><div><dt>杠杆后名义价值</dt><dd>{formatter.format(notional)} USDT</dd></div><div><dt>首单保证金</dt><dd>{formatter.format(baseMargin)} USDT</dd></div><div><dt>配置杠杆</dt><dd>{leverage}x</dd></div></dl>
    <div className="preview-alert"><AlertTriangle /><p><strong>高风险参数</strong>{maxLayers} 层预算不代表资金能够承受连续单边行情。</p></div>
    <small>静态估算不包含手续费、资金费、滑点和强平价格变化。</small>
  </aside>
}
