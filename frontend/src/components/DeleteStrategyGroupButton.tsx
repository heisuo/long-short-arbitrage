import { Trash2 } from 'lucide-react'
import { useState } from 'react'
import { apiRequest } from '../api/client'
import { useAuth } from '../auth/AuthProvider'

export function DeleteStrategyGroupButton({ id, name, disabled, onDeleted, onError }: {
  id: number; name: string; disabled: boolean; onDeleted: () => void; onError: (message: string) => void
}) {
  const { csrfToken } = useAuth()
  const [busy, setBusy] = useState(false)
  async function remove() {
    if (!window.confirm(`删除策略组“${name}”？所有币种须已停止且无仓位、挂单和待确认交易。历史成交与审计保留，不会自动平仓。`)) return
    setBusy(true); onError('')
    try {
      await apiRequest(`/strategy-groups/${id}`, { method: 'DELETE', csrfToken })
      onDeleted()
    } catch (caught) { onError(caught instanceof Error ? caught.message : '策略组删除失败') }
    finally { setBusy(false) }
  }
  return <button type="button" className="button button--danger button--small" aria-label={`删除策略组 ${name}`} disabled={disabled || busy}
    title="全部停止且无仓位、挂单和待确认交易后可删除；历史保留" onClick={() => void remove()}><Trash2 size={15} />{busy ? '检查中…' : '删除策略组'}</button>
}
