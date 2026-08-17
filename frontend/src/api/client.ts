export class ApiError extends Error {
  status: number
  detail: unknown

  constructor(status: number, message: string, detail?: unknown) {
    super(message)
    this.status = status
    this.detail = detail
  }
}

type RequestOptions = RequestInit & { csrfToken?: string | null }

export async function apiRequest<T>(path: string, options: RequestOptions = {}): Promise<T> {
  const headers = new Headers(options.headers)
  if (options.body && !headers.has('Content-Type')) {
    headers.set('Content-Type', 'application/json')
  }
  if (options.csrfToken) {
    headers.set('X-CSRF-Token', options.csrfToken)
  }
  const response = await fetch(`/api${path}`, {
    ...options,
    credentials: 'include',
    headers,
  })
  if (!response.ok) {
    let detail: unknown = null
    try {
      detail = await response.json()
    } catch {
      detail = null
    }
    const message =
      typeof detail === 'object' && detail && 'detail' in detail
        ? typeof detail.detail === 'string'
          ? detail.detail
          : JSON.stringify(detail.detail)
        : `请求失败（${response.status}）`
    throw new ApiError(response.status, message, detail)
  }
  if (response.status === 204) return undefined as T
  return response.json() as Promise<T>
}

export type NotificationSettings = {
  configured: boolean
  enabled: boolean
  token_masked: string | null
  transaction_enabled: boolean
  network_enabled: boolean
  risk_enabled: boolean
  service_enabled: boolean
  quiet_minutes: number
  version: number
  last_request_at: string | null
  last_request_status: string | null
  last_message_id: string | null
}

export type NotificationSettingsUpdate = {
  token: string
  enabled: boolean
  transaction_enabled: boolean
  network_enabled: boolean
  risk_enabled: boolean
  service_enabled: boolean
  quiet_minutes: number
}

export const getNotificationSettings = () =>
  apiRequest<NotificationSettings>('/notifications/settings')

export const saveNotificationSettings = (
  payload: NotificationSettingsUpdate,
  csrfToken: string | null,
) => apiRequest<NotificationSettings>('/notifications/settings', {
  method: 'PATCH',
  csrfToken,
  body: JSON.stringify(payload),
})

export const queueNotificationTest = (csrfToken: string | null) =>
  apiRequest<{ status: 'queued'; accepted: false }>('/notifications/test', {
    method: 'POST',
    csrfToken,
  })

export type WorkerStatus = {
  enabled: boolean
  phase: 'stopped' | 'starting' | 'reconciling' | 'observing' | 'paused' | 'error'
  online: boolean
  environment: 'testnet' | 'live'
  observer_only: boolean
  active_runs: number
  active_contracts: number
  consecutive_rest_failures: number
  last_heartbeat_at: string | null
  last_ws_message_at: string | null
  last_rest_success_at: string | null
  last_error_code: string | null
}

export const getWorkerStatus = () => apiRequest<WorkerStatus>('/worker/status')
