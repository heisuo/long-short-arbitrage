import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, expect, test, vi } from 'vitest'

import App from '../App'


function json(body: unknown, status = 200) {
  return Promise.resolve(new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } }))
}

function authResponse(path: string) {
  if (path.endsWith('/api/auth/status')) return json({ initialized: true, authenticated: true })
  if (path.endsWith('/api/auth/session')) return json({ authenticated: true, csrf_token: 'csrf' })
  return null
}

afterEach(() => {
  window.history.pushState({}, '', '/')
  vi.restoreAllMocks()
})


test('connection form clears the secret and only shows a masked key after save', async () => {
  window.history.pushState({}, '', '/connections')
  let saved = false
  const connection = {
    id: 1,
    name: 'Gate TestNet',
    environment: 'testnet',
    api_key_masked: 'PUBL••••6789',
    status: 'valid',
    permission_summary: '永续合约只读',
    last_tested_at: '2026-08-06T08:00:00Z',
    last_error_code: null,
    created_at: '2026-08-06T08:00:00Z',
    updated_at: '2026-08-06T08:00:00Z',
  }
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
    const path = String(input)
    const auth = authResponse(path)
    if (auth) return auth
    if (path.endsWith('/api/connections') && init?.method === 'POST') {
      saved = true
      return json(connection, 201)
    }
    if (path.endsWith('/api/connections')) return json(saved ? [connection] : [])
    return json({})
  }))
  const user = userEvent.setup()

  render(<App />)
  await user.click(await screen.findByRole('button', { name: '添加 API 连接' }))
  await user.type(screen.getByLabelText('连接名称'), 'Gate TestNet')
  await user.type(screen.getByLabelText('API Key'), 'PUBLICKEY123456789')
  await user.type(screen.getByLabelText('API Secret'), 'never-render-this-secret')
  await user.click(screen.getByRole('button', { name: '测试并保存' }))

  expect(await screen.findByText('PUBL••••6789')).toBeInTheDocument()
  await waitFor(() => expect(screen.queryByDisplayValue('never-render-this-secret')).not.toBeInTheDocument())
  expect(screen.queryByText('never-render-this-secret')).not.toBeInTheDocument()
})


test('contract market exposes stale state and contract trading rules', async () => {
  window.history.pushState({}, '', '/contracts')
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    const auth = authResponse(path)
    if (auth) return auth
    if (path.endsWith('/api/connections')) return json([{ id: 1, name: 'Gate Live', environment: 'live', status: 'valid' }])
    if (path.includes('/api/gate/contracts')) return json({
      is_stale: true,
      synced_at: '2026-08-06T08:00:00Z',
      items: [{
        symbol: 'BTC_USDT', status: 'trading', mark_price: '62500.1', funding_rate: '0.0001',
        quanto_multiplier: '0.0001', order_size_min: '1', order_size_max: '1000000',
        order_size_step: '1', price_precision: 1, leverage_max: '100', synced_at: '2026-08-06T08:00:00Z',
      }],
    })
    return json({})
  }))

  render(<App />)

  expect(await screen.findByText('BTC_USDT')).toBeInTheDocument()
  expect(screen.getByText('缓存数据已过期')).toBeInTheDocument()
  expect(screen.getByText('100x')).toBeInTheDocument()
  expect(screen.getAllByText('0.0001')).toHaveLength(2)
})
