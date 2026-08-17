import { RotateCcw } from 'lucide-react'

import { defaultRules, formatAggregateBaseShare, ReplenishmentRule } from '../domain/strategyDefaults'

export function ReplenishmentTable({ rules, onChange, disabled = false }: { rules: ReplenishmentRule[]; onChange: (rules: ReplenishmentRule[]) => void; disabled?: boolean }) {
  function update(layer: number, field: keyof ReplenishmentRule, value: number) {
    onChange(rules.map((rule) => rule.layer_no === layer ? { ...rule, [field]: value } : rule))
  }

  return <section className="config-section">
    <div className="config-section__heading"><div><span className="section-index">02</span><div><h2>回调补仓</h2><p>到达差价位置后继续记录极值，反向回调 0.5% 才确认该层。</p></div></div><button type="button" className="button button--secondary" disabled={disabled} onClick={() => onChange(defaultRules())}><RotateCcw size={15} />恢复默认</button></div>
    <div className="rule-summary"><span><b>30</b> 层上限</span><span><b>30B</b> 补仓总量</span><span><b>1B</b> 每层固定</span><span><b>50% ÷ N</b> 四舍五入 / 最低 1 张</span></div>
    <div className="layer-table-wrap"><table className="layer-table"><thead><tr><th>订单</th><th>补仓仓位</th><th>首单聚合比例</th><th>层间差价</th><th>极值回调</th><th>风险区</th></tr></thead><tbody>{rules.map((rule) => <tr key={rule.layer_no} className={rule.layer_no > 10 ? 'high-risk-row' : ''}><td><strong>第 {rule.layer_no} 单</strong></td><td><div className="callback-value">1×</div></td><td><div className="callback-value">{formatAggregateBaseShare(rule.layer_no)}</div></td><td><div className="unit-input"><input aria-label={`第 ${rule.layer_no} 单差价`} disabled={disabled} type="number" min="0.01" step="0.1" value={rule.price_gap_rate} onChange={(event) => update(rule.layer_no, 'price_gap_rate', Number(event.target.value))} /><span>%</span></div></td><td><div className="callback-value">{rule.callback_rate}%</div></td><td><span className={`risk-dot ${rule.layer_no > 10 ? 'risk-dot--high' : ''}`} />{rule.layer_no > 10 ? '高风险' : '常规'}</td></tr>)}</tbody></table></div>
  </section>
}
