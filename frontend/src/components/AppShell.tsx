import {
  Activity,
  BookOpenCheck,
  BellRing,
  Boxes,
  ChevronsUpDown,
  FileClock,
  Gauge,
  KeyRound,
  LockKeyhole,
  ListChecks,
  LogOut,
  Menu,
  ShieldCheck,
  ChartNoAxesCombined,
  ReceiptText,
  X,
} from 'lucide-react'
import { useEffect, useState } from 'react'
import { NavLink, Outlet } from 'react-router-dom'

import { useAuth } from '../auth/AuthProvider'
import { getWorkerStatus } from '../api/client'
import { StatusBadge } from './StatusBadge'

const navItems = [
  { to: '/', label: '总览', icon: Gauge },
  { to: '/connections', label: 'API 连接', icon: KeyRound },
  { to: '/contracts', label: '合约市场', icon: Boxes },
  { to: '/strategies', label: '量化策略', icon: BookOpenCheck },
  { to: '/statistics', label: '套利统计', icon: ChartNoAxesCombined },
  { to: '/position-records', label: '仓位记录', icon: ReceiptText },
  { to: '/position-audit', label: '仓位审计', icon: ListChecks },
  { to: '/notifications', label: '推送设置', icon: BellRing },
  { to: '/security', label: '安全设置', icon: LockKeyhole },
  { to: '/logs', label: '系统日志', icon: FileClock },
]

export function AppShell() {
  const [menuOpen, setMenuOpen] = useState(false)
  const [liveExecution, setLiveExecution] = useState(false)
  const { logout } = useAuth()

  useEffect(() => {
    let cancelled = false
    const refresh = () => {
      void getWorkerStatus().then((status) => {
        if (!cancelled) setLiveExecution(status.environment === 'live' && !status.observer_only)
      }).catch(() => {
        // Keep the last verified presentation when runtime status is unavailable.
      })
    }
    refresh()
    const timer = window.setInterval(refresh, 5_000)
    return () => {
      cancelled = true
      window.clearInterval(timer)
    }
  }, [])

  return (
    <div className="app-layout">
      <aside className={`sidebar ${menuOpen ? 'sidebar--open' : ''}`}>
        <div className="brand">
          <div className="brand__mark"><ChevronsUpDown size={22} /></div>
          <div><strong>HedgeGrid</strong><span>双向策略控制台</span></div>
          <button className="icon-button sidebar__close" aria-label="关闭菜单" onClick={() => setMenuOpen(false)}><X /></button>
        </div>
        <div className="mode-panel">
          <div className="mode-panel__icon"><ShieldCheck size={18} /></div>
          <div><StatusBadge tone={liveExecution ? 'warning' : 'success'}>{liveExecution ? 'Gate 实盘执行' : 'Gate 只读模式'}</StatusBadge><p>{liveExecution ? '真实资金 · 自动提交和撤销委托' : '不会提交、撤销或修改订单'}</p></div>
        </div>
        <nav className="nav-list" aria-label="主导航">
          {navItems.map(({ to, label, icon: Icon }) => (
            <NavLink key={to} to={to} end={to === '/'} onClick={() => setMenuOpen(false)}>
              <Icon size={19} />
              <span>{label}</span>
            </NavLink>
          ))}
        </nav>
        <div className="sidebar__footer">
          <div className="service-state"><Activity size={16} /><span><strong>{liveExecution ? '实盘服务已授权' : '配置服务正常'}</strong><small>{liveExecution ? '按持久化账本管理订单' : '仅保存草稿与读取数据'}</small></span></div>
          <button className="nav-action" onClick={() => void logout()}><LogOut size={18} />退出登录</button>
        </div>
      </aside>
      {menuOpen && <button className="sidebar-backdrop" aria-label="关闭菜单" onClick={() => setMenuOpen(false)} />}
      <div className="app-main">
        <header className="mobile-header">
          <button className="icon-button" aria-label="打开菜单" onClick={() => setMenuOpen(true)}><Menu /></button>
          <strong>HedgeGrid</strong>
          <StatusBadge tone={liveExecution ? 'warning' : 'success'}>{liveExecution ? '实盘' : '只读'}</StatusBadge>
        </header>
        <Outlet />
      </div>
    </div>
  )
}
