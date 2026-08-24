type ChartPoint = { date: string; value: number; displayValue?: string }

type Props = {
  title: string
  accessibleLabel: string
  latestLabel: string
  points: ChartPoint[]
  color?: string
  includeZero?: boolean
}

const WIDTH = 800
const HEIGHT = 300
const MARGIN = { top: 18, right: 18, bottom: 38, left: 62 }

function signed(value: number) {
  const normalized = Object.is(value, -0) ? 0 : value
  const rendered = normalized.toFixed(6).replace(/\.?0+$/, '') || '0'
  return `${normalized >= 0 ? '+' : ''}${rendered}`
}

function signedDecimal(value: string) {
  return `${value.startsWith('-') || value === '0' ? '' : '+'}${value}`
}

function axisValue(value: number) {
  const magnitude = Math.abs(value)
  const decimals = magnitude >= 100 ? 1 : magnitude >= 10 ? 2 : 3
  return value.toFixed(decimals).replace(/\.?0+$/, '')
}

function shortDate(value: string) {
  const [, month, day] = value.split('-')
  return `${month}/${day}`
}

export function ProfitLineChart({ title, accessibleLabel, latestLabel, points, color = '#079888', includeZero = true }: Props) {
  const values = points.map((point) => Number.isFinite(point.value) ? point.value : 0)
  const domainValues = values.length === 0 ? [0] : includeZero ? [0, ...values] : values
  const rawMin = Math.min(...domainValues)
  const rawMax = Math.max(...domainValues)
  const rawSpan = rawMax - rawMin
  const padding = rawSpan === 0 ? Math.max(Math.abs(rawMax) * 0.02, 1) : rawSpan * 0.1
  const min = rawMin - padding
  const max = rawMax + padding
  const span = max - min
  const chartWidth = WIDTH - MARGIN.left - MARGIN.right
  const chartHeight = HEIGHT - MARGIN.top - MARGIN.bottom
  const x = (index: number) => MARGIN.left + (points.length <= 1 ? chartWidth / 2 : index * chartWidth / (points.length - 1))
  const y = (value: number) => MARGIN.top + (max - value) * chartHeight / (max - min)
  const line = points.map((point, index) => `${x(index)},${y(Number.isFinite(point.value) ? point.value : 0)}`).join(' ')
  const yTicks = Array.from({ length: 5 }, (_, index) => max - index * (max - min) / 4)
  const tickIndexes = points.length === 0
    ? []
    : Array.from(new Set([0, 1, 2, 3, 4].map((index) => Math.round(index * (points.length - 1) / 4))))
  const latest = values.at(-1) ?? 0
  const latestDisplay = points.at(-1)?.displayValue ?? String(latest)

  return <article className="panel profit-chart-card">
    <div className="profit-chart-card__heading">
      <div><span className="eyebrow">REALIZED PNL TREND</span><h2>{title}</h2></div>
      <div className="profit-chart-latest"><span>{latestLabel}</span><strong className={latest >= 0 ? 'positive' : 'negative'}>{signedDecimal(latestDisplay)} U</strong></div>
    </div>
    {points.length === 0 ? <div className="profit-chart-empty">暂无可展示的套利数据</div> : <div className="profit-chart-wrap">
      <svg viewBox={`0 0 ${WIDTH} ${HEIGHT}`} role="img" aria-label={accessibleLabel} data-zero-baseline={String(includeZero)} preserveAspectRatio="xMidYMid meet">
        <title>{accessibleLabel}</title>
        {yTicks.map((tick) => <g key={tick}>
          <line className={includeZero && Math.abs(tick) < span / 1000 ? 'profit-chart-zero' : 'profit-chart-guide'} x1={MARGIN.left} x2={WIDTH - MARGIN.right} y1={y(tick)} y2={y(tick)} />
          <text className="profit-chart-axis" x={MARGIN.left - 10} y={y(tick) + 4} textAnchor="end">{axisValue(tick)}</text>
        </g>)}
        {includeZero && min <= 0 && max >= 0 && <line className="profit-chart-zero" x1={MARGIN.left} x2={WIDTH - MARGIN.right} y1={y(0)} y2={y(0)} />}
        <polyline className="profit-chart-line" style={{ stroke: color }} points={line} />
        {points.length <= 30 && points.map((point, index) => <circle key={point.date} cx={x(index)} cy={y(point.value)} r="3.5" fill={color}><title>{point.date}：{signed(point.value)} U</title></circle>)}
        {tickIndexes.map((index) => <text className="profit-chart-axis profit-chart-axis--date" key={points[index].date} x={x(index)} y={HEIGHT - 12} textAnchor={index === 0 ? 'start' : index === points.length - 1 ? 'end' : 'middle'}>{shortDate(points[index].date)}</text>)}
      </svg>
    </div>}
  </article>
}
