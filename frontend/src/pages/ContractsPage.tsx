import { AlertTriangle, RefreshCw, Search, SlidersHorizontal } from 'lucide-react'
import { useEffect, useMemo, useState } from 'react'

import { apiRequest } from '../api/client'
import { useAuth } from '../auth/AuthProvider'
import { StatusBadge } from '../components/StatusBadge'

type Connection = { id: number; name: string; environment: string; status: string }
type Contract = {
  symbol: string; status: string; mark_price: string | null; funding_rate: string | null
  quanto_multiplier: string; order_size_min: string; order_size_step: string
  price_precision: number; leverage_max: string; synced_at: string
}
type ContractList = { items: Contract[]; is_stale: boolean; synced_at: string | null }

export function ContractsPage() {
  const { csrfToken } = useAuth()
  const [connections, setConnections] = useState<Connection[]>([])
  const [connectionId, setConnectionId] = useState<number | null>(null)
  const [data, setData] = useState<ContractList>({ items: [], is_stale: false, synced_at: null })
  const [search, setSearch] = useState('')
  const [loading, setLoading] = useState(true)
  const [refreshing, setRefreshing] = useState(false)
  const [error, setError] = useState('')

  useEffect(() => {
    apiRequest<Connection[]>('/connections').then((items) => {
      const valid = items.filter((item) => item.status === 'valid')
      setConnections(valid)
      setConnectionId(valid[0]?.id ?? null)
      if (!valid.length) setLoading(false)
    }).catch((caught) => { setError(caught instanceof Error ? caught.message : '连接读取失败'); setLoading(false) })
  }, [])

  useEffect(() => {
    if (!connectionId) return
    setLoading(true)
    apiRequest<ContractList>(`/gate/contracts?connection_id=${connectionId}`)
      .then(setData)
      .catch((caught) => setError(caught instanceof Error ? caught.message : '合约读取失败'))
      .finally(() => setLoading(false))
  }, [connectionId])

  async function refresh() {
    if (!connectionId) return
    setRefreshing(true)
    setError('')
    try {
      await apiRequest(`/gate/contracts/refresh?connection_id=${connectionId}`, { method: 'POST', csrfToken })
      setData(await apiRequest<ContractList>(`/gate/contracts?connection_id=${connectionId}`))
    } catch (caught) {
      setError(caught instanceof Error ? caught.message : '同步失败')
    } finally {
      setRefreshing(false)
    }
  }

  const filtered = useMemo(() => data.items.filter((item) => item.symbol.toLowerCase().includes(search.toLowerCase())), [data.items, search])

  return <main className="page">
    <div className="page-heading"><div><span className="eyebrow">USDT PERPETUALS</span><h1>合约市场</h1><p>从 Gate 读取合约乘数、最小张数、价格精度和最大杠杆。</p></div><div className="heading-actions"><select aria-label="API 连接" value={connectionId ?? ''} onChange={(event) => setConnectionId(Number(event.target.value))}>{connections.map((item) => <option value={item.id} key={item.id}>{item.name}</option>)}</select><button className="button button--secondary" disabled={!connectionId || refreshing} onClick={() => void refresh()}><RefreshCw size={16} className={refreshing ? 'spin' : ''} />同步合约</button></div></div>
    {data.is_stale && <div className="stale-banner"><AlertTriangle /><div><strong>缓存数据已过期</strong><p>当前展示上次成功同步结果，请在创建或校验策略前重新同步。</p></div></div>}
    {error && <div className="form-error page-error">{error}</div>}
    <section className="panel table-panel">
      <div className="table-toolbar"><div className="search-box"><Search size={16} /><input aria-label="搜索合约" value={search} onChange={(event) => setSearch(event.target.value)} placeholder="搜索 BTC、ETH、SUI…" /></div><span><SlidersHorizontal size={15} />{filtered.length} 个合约</span></div>
      <div className="data-table-wrap"><table className="data-table"><thead><tr><th>合约</th><th>状态</th><th>标记价格</th><th>资金费率</th><th>合约乘数</th><th>最小张数</th><th>最大杠杆</th><th>价格精度</th></tr></thead><tbody>{filtered.map((item) => <tr key={item.symbol}><td><strong>{item.symbol}</strong><small>USDT 永续</small></td><td><StatusBadge tone={item.status === 'trading' ? 'success' : 'danger'}>{item.status === 'trading' ? '交易中' : item.status}</StatusBadge></td><td>{item.mark_price ?? '—'}</td><td>{item.funding_rate ?? '—'}</td><td>{item.quanto_multiplier}</td><td>{item.order_size_min}</td><td><b>{Number(item.leverage_max)}x</b></td><td>{item.price_precision} 位</td></tr>)}</tbody></table></div>
      {!loading && !connectionId && <div className="empty-state"><h3>请先添加有效 API 连接</h3><p>合约公共数据会按连接环境区分正式环境与 TestNet。</p></div>}
      {loading && <div className="loading-row">正在读取合约缓存…</div>}
      {!loading && connectionId && filtered.length === 0 && <div className="loading-row">没有匹配的合约</div>}
    </section>
  </main>
}

