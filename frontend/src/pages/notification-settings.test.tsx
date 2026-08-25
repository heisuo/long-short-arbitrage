import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, expect, test, vi } from 'vitest'

import App from '../App'


const FIXTURE_TOKEN = 'fixture_pushplus_token_1234567890'

function json(body: unknown, status = 200) {
  return Promise.resolve(new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  }))
}

const settings = {
  configured: true,
  enabled: true,
  token_masked: '••••7890',
  transaction_enabled: true,
  network_enabled: true,
  risk_enabled: true,
  service_enabled: true,
  quiet_minutes: 5,
  version: 2,
  last_request_at: null,
  last_request_status: null,
  last_message_id: null,
}

afterEach(() => {
  window.history.pushState({}, '', '/')
  vi.restoreAllMocks()
})

function authenticated(path: string) {
  if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
  if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf-notify' })
  return null
}

test('notification settings never render token and blank save preserves it', async () => {
  window.history.pushState({}, '', '/notifications')
  const calls: Array<{ path: string; init?: RequestInit }> = []
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
    const path = String(input)
    const auth = authenticated(path); if (auth) return auth
    calls.push({ path, init })
    if (path.endsWith('/api/notifications/settings') && init?.method === 'PATCH') return json({ ...settings, quiet_minutes: 10, version: 3 })
    if (path.endsWith('/api/notifications/settings')) return json(settings)
    return json({})
  }))
  const user = userEvent.setup()

  render(<App />)

  expect(await screen.findByRole('heading', { name: 'PushPlus 推送' })).toBeInTheDocument()
  expect(await screen.findByText('••••7890')).toBeInTheDocument()
  expect(screen.getByRole('checkbox', { name: '仓位变动推送' })).toBeChecked()
  expect(screen.getByText('执行异常始终推送，不受下方分类开关影响。')).toBeInTheDocument()
  const tokenInput = screen.getByLabelText('PushPlus Token')
  expect(tokenInput).toHaveAttribute('type', 'password')
  expect(tokenInput).toHaveValue('')
  expect(screen.queryByText(FIXTURE_TOKEN)).not.toBeInTheDocument()
  await user.clear(screen.getByLabelText('重复告警静默时间'))
  await user.type(screen.getByLabelText('重复告警静默时间'), '10')
  await user.click(screen.getByRole('button', { name: '保存推送配置' }))

  await screen.findByText('配置已安全保存')
  const patch = calls.find((call) => call.init?.method === 'PATCH')
  expect(JSON.parse(String(patch?.init?.body))).toMatchObject({ token: '', quiet_minutes: 10 })
  expect((patch?.init?.headers as Headers).get('X-CSRF-Token')).toBe('csrf-notify')
})

test('test button saves a newly typed token before queueing and never claims delivery', async () => {
  window.history.pushState({}, '', '/notifications')
  const order: string[] = []
  const bodies: unknown[] = []
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
    const path = String(input)
    const auth = authenticated(path); if (auth) return auth
    if (path.endsWith('/api/notifications/settings') && init?.method === 'PATCH') {
      order.push('save')
      bodies.push(JSON.parse(String(init.body)))
      return json({ ...settings, version: 3 })
    }
    if (path.endsWith('/api/notifications/test') && init?.method === 'POST') {
      order.push('queue')
      return json({ status: 'queued', accepted: false }, 202)
    }
    if (path.endsWith('/api/notifications/settings')) return json({ ...settings, configured: false, enabled: false, token_masked: null })
    return json({})
  }))
  const user = userEvent.setup()

  render(<App />)

  await user.type(await screen.findByLabelText('PushPlus Token'), FIXTURE_TOKEN)
  await user.click(screen.getByRole('checkbox', { name: '启用 PushPlus' }))
  await user.click(screen.getByRole('button', { name: '发送测试消息' }))

  expect(await screen.findByText('测试消息已入队，等待后台发送')).toBeInTheDocument()
  expect(order).toEqual(['save', 'queue'])
  expect(bodies[0]).toMatchObject({ token: FIXTURE_TOKEN, enabled: true })
  expect(screen.queryByText('已送达')).not.toBeInTheDocument()
  await waitFor(() => expect(screen.getByLabelText('PushPlus Token')).toHaveValue(''))
})

test('save failure never renders a rejected token from the API response', async () => {
  window.history.pushState({}, '', '/notifications')
  const rejectedToken = 'sensitive_invalid_token_' + 'x'.repeat(300)
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
    const path = String(input)
    const auth = authenticated(path); if (auth) return auth
    if (path.endsWith('/api/notifications/settings') && init?.method === 'PATCH') {
      return json({ detail: [{ loc: ['body', 'token'], input: rejectedToken }] }, 422)
    }
    if (path.endsWith('/api/notifications/settings')) return json(settings)
    return json({})
  }))
  const user = userEvent.setup()

  render(<App />)

  fireEvent.change(await screen.findByLabelText('PushPlus Token'), {
    target: { value: rejectedToken },
  })
  await user.click(screen.getByRole('button', { name: '保存推送配置' }))

  expect(await screen.findByRole('alert')).toHaveTextContent('保存推送配置失败')
  expect(document.body.textContent).not.toContain(rejectedToken)
})
