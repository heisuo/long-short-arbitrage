import { BrowserRouter, Navigate, Route, Routes } from 'react-router-dom'

import { AuthProvider, useAuth } from './auth/AuthProvider'
import { AppShell } from './components/AppShell'
import { InitializePage } from './pages/InitializePage'
import { LoginPage } from './pages/LoginPage'
import { OverviewPage } from './pages/OverviewPage'
import { ConnectionsPage } from './pages/ConnectionsPage'
import { ContractsPage } from './pages/ContractsPage'
import { StrategiesPage } from './pages/StrategiesPage'
import { StrategyEditorPage } from './pages/StrategyEditorPage'
import { StrategyGroupEditorPage } from './pages/StrategyGroupEditorPage'
import { AuditLogsPage } from './pages/AuditLogsPage'
import { NotificationSettingsPage } from './pages/NotificationSettingsPage'
import { ArbitrageStatisticsPage } from './pages/ArbitrageStatisticsPage'
import { SecuritySettingsPage } from './pages/SecuritySettingsPage'
import { PositionAuditGroupsPage, PositionAuditGroupPage } from './pages/PositionAuditGroupsPage'
import { PositionAuditPage } from './pages/PositionAuditPage'
import { PositionRecordsPage } from './pages/PositionRecordsPage'

function AppContent() {
  const { initialized, authenticated, loading } = useAuth()
  if (loading) return <div className="boot-screen"><div className="boot-mark">HG</div><p>正在加载安全配置…</p></div>
  if (!initialized) return <InitializePage />
  if (!authenticated) return <LoginPage />
  return (
    <Routes>
      <Route element={<AppShell />}>
        <Route index element={<OverviewPage />} />
        <Route path="connections" element={<ConnectionsPage />} />
        <Route path="contracts" element={<ContractsPage />} />
        <Route path="strategies" element={<StrategiesPage />} />
        <Route path="statistics" element={<ArbitrageStatisticsPage />} />
        <Route path="position-audit" element={<PositionAuditGroupsPage />} />
        <Route path="position-audit/groups/:groupId" element={<PositionAuditGroupPage />} />
        <Route path="position-audit/legacy" element={<PositionAuditPage ungrouped />} />
        <Route path="position-records" element={<PositionRecordsPage />} />
        <Route path="strategies/new" element={<StrategyEditorPage />} />
        <Route path="strategies/:strategyId" element={<StrategyEditorPage />} />
        <Route path="strategy-groups/new" element={<StrategyGroupEditorPage />} />
        <Route path="strategy-groups/:groupId" element={<StrategyGroupEditorPage />} />
        <Route path="logs" element={<AuditLogsPage />} />
        <Route path="notifications" element={<NotificationSettingsPage />} />
        <Route path="security" element={<SecuritySettingsPage />} />
        <Route path="*" element={<Navigate to="/" replace />} />
      </Route>
    </Routes>
  )
}

export default function App() {
  return <BrowserRouter><AuthProvider><AppContent /></AuthProvider></BrowserRouter>
}
