export type ReplenishmentRule = {
  layer_no: number
  quantity_multiple: number
  price_gap_rate: number
  callback_rate: number
}

export type TakeProfitTier = {
  tier_no: number
  activation_profit_rate: number
  peak_drawdown_rate: number
}

export function defaultRules(): ReplenishmentRule[] {
  return Array.from({ length: 30 }, (_, index) => {
    const layer = index + 1
    const gap = layer <= 3 ? 2 : layer <= 11 ? 3 : layer <= 18 ? 4 : layer <= 24 ? 5 : 6
    return { layer_no: layer, quantity_multiple: 1, price_gap_rate: gap, callback_rate: 0.5 }
  })
}

export function aggregateBaseSharePercent(layer: number) {
  if (!Number.isInteger(layer) || layer < 1 || layer > 30) throw new Error('layer must be an integer from 1 to 30')
  return 50 / layer
}

export function formatAggregateBaseShare(layer: number) {
  return `${aggregateBaseSharePercent(layer).toFixed(2).replace(/\.00$/, '').replace(/(\.\d)0$/, '$1')}%`
}

export const DEFAULT_TIERS: TakeProfitTier[] = [
  { tier_no: 1, activation_profit_rate: 1.5, peak_drawdown_rate: 15 },
  { tier_no: 2, activation_profit_rate: 2.2, peak_drawdown_rate: 10 },
  { tier_no: 3, activation_profit_rate: 3.5, peak_drawdown_rate: 10 },
  { tier_no: 4, activation_profit_rate: 4, peak_drawdown_rate: 10 },
]

export function cumulativeUnits(rules: ReplenishmentRule[], maxLayers = 30) {
  return rules.slice(0, maxLayers).reduce((sum, rule) => sum + Number(rule.quantity_multiple), 0)
}
