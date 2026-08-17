import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, test, vi } from 'vitest'

import App from './App'


function jsonResponse(body: unknown, status = 200) {
  return Promise.resolve(
    new Response(JSON.stringify(body), {
      status,
      headers: { 'Content-Type': 'application/json' },
    }),
  )
}


afterEach(() => {
  vi.restoreAllMocks()
})


describe('authentication entry states', () => {
  test('shows first-run initialization before any console page', async () => {
    vi.stubGlobal('fetch', vi.fn(() => jsonResponse({ initialized: false, authenticated: false })))

    render(<App />)

    expect(await screen.findByRole('heading', { name: '初始化管理账户' })).toBeInTheDocument()
    expect(screen.getByText('先为本机控制台创建管理员密码')).toBeInTheDocument()
  })

  test('submits initialization and enters the read-only console', async () => {
    const fetchMock = vi.fn((input: RequestInfo | URL) => {
      const path = String(input)
      if (path.endsWith('/api/auth/status')) {
        return jsonResponse({ initialized: false, authenticated: false })
      }
      if (path.endsWith('/api/auth/initialize')) {
        return jsonResponse({ authenticated: true, csrf_token: 'csrf-test' }, 201)
      }
      return jsonResponse({ total: '0', available: '0', unrealized_pnl: '0' })
    })
    vi.stubGlobal('fetch', fetchMock)
    const user = userEvent.setup()
    render(<App />)

    await user.type(await screen.findByLabelText('管理员密码'), 'local-admin-password-2026')
    await user.type(screen.getByLabelText('确认密码'), 'local-admin-password-2026')
    await user.click(screen.getByRole('button', { name: '创建并进入控制台' }))

    expect(await screen.findByText('Gate 只读模式')).toBeInTheDocument()
  })

  test('shows login when initialized but unauthenticated', async () => {
    vi.stubGlobal('fetch', vi.fn(() => jsonResponse({ initialized: true, authenticated: false })))

    render(<App />)

    expect(await screen.findByRole('heading', { name: '欢迎回来' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: '登录控制台' })).toBeInTheDocument()
  })

  test('restores authenticated session and keeps read-only badge visible', async () => {
    const fetchMock = vi.fn((input: RequestInfo | URL) => {
      const path = String(input)
      if (path.endsWith('/api/auth/status')) {
        return jsonResponse({ initialized: true, authenticated: true })
      }
      if (path.endsWith('/api/auth/session')) {
        return jsonResponse({ authenticated: true, csrf_token: 'csrf-restored' })
      }
      if (path.includes('/api/connections')) {
        return jsonResponse([])
      }
      return jsonResponse({})
    })
    vi.stubGlobal('fetch', fetchMock)

    render(<App />)

    expect(await screen.findByText('Gate 只读模式')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: /总览/ })).toBeInTheDocument()
    expect(screen.queryByText('运行中')).not.toBeInTheDocument()
  })
})
