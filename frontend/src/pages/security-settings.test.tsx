import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, expect, test, vi } from 'vitest'

import App from '../App'


function json(body: unknown, status = 200) {
  return Promise.resolve(new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  }))
}

function authenticated(path: string) {
  if (path.endsWith('/api/auth/status')) {
    return json({ initialized: true, authenticated: true })
  }
  if (path.endsWith('/api/auth/session')) {
    return json({ authenticated: true, csrf_token: 'csrf-security' })
  }
  if (path.endsWith('/api/worker/status')) {
    return json({ environment: 'live', observer_only: false })
  }
  return null
}

afterEach(() => {
  window.history.pushState({}, '', '/')
  vi.restoreAllMocks()
})

test('security settings exposes protected password fields and navigation', async () => {
  window.history.pushState({}, '', '/security')
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const response = authenticated(String(input))
    return response ?? json({})
  }))

  render(<App />)

  expect(await screen.findByRole('heading', { name: '安全设置' })).toBeInTheDocument()
  expect(screen.getByRole('link', { name: /安全设置/ })).toHaveAttribute('href', '/security')
  expect(screen.getByLabelText('当前密码')).toHaveAttribute('type', 'password')
  expect(screen.getByLabelText('当前密码')).toHaveAttribute('autocomplete', 'current-password')
  expect(screen.getByLabelText('新密码')).toHaveAttribute('type', 'password')
  expect(screen.getByLabelText('新密码')).toHaveAttribute('autocomplete', 'new-password')
  expect(screen.getByLabelText('确认新密码')).toHaveAttribute('type', 'password')
  expect(screen.getByLabelText('确认新密码')).toHaveAttribute('autocomplete', 'new-password')
})

test('mismatched confirmation is rejected without sending passwords', async () => {
  window.history.pushState({}, '', '/security')
  const calls: string[] = []
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
    const path = String(input)
    const response = authenticated(path)
    if (response) return response
    if (init?.method === 'POST') calls.push(path)
    return json({})
  }))
  const user = userEvent.setup()

  render(<App />)

  await user.type(await screen.findByLabelText('当前密码'), 'current-admin-password')
  await user.type(screen.getByLabelText('新密码'), 'replacement-admin-password')
  await user.type(screen.getByLabelText('确认新密码'), 'different-admin-password')
  await user.click(screen.getByRole('button', { name: '修改管理员密码' }))

  expect(await screen.findByRole('alert')).toHaveTextContent('两次输入的新密码不一致')
  expect(calls).toEqual([])
})

test('short new password is explained without calling the API', async () => {
  window.history.pushState({}, '', '/security')
  const calls: string[] = []
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
    const path = String(input)
    const response = authenticated(path)
    if (response) return response
    if (init?.method === 'POST') calls.push(path)
    return json({})
  }))
  const user = userEvent.setup()

  render(<App />)

  await user.type(await screen.findByLabelText('当前密码'), 'current-admin-password')
  await user.type(screen.getByLabelText('新密码'), 'too-short')
  await user.type(screen.getByLabelText('确认新密码'), 'too-short')
  await user.click(screen.getByRole('button', { name: '修改管理员密码' }))

  expect(await screen.findByRole('alert')).toHaveTextContent('新密码至少需要 12 位')
  expect(calls).toEqual([])
})

test('successful password change sends csrf and returns to login', async () => {
  window.history.pushState({}, '', '/security')
  const calls: Array<{ path: string; init?: RequestInit }> = []
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
    const path = String(input)
    const response = authenticated(path)
    if (response) return response
    if (path.endsWith('/api/auth/change-password')) {
      calls.push({ path, init })
      return Promise.resolve(new Response(null, { status: 204 }))
    }
    return json({})
  }))
  const user = userEvent.setup()

  render(<App />)

  await user.type(await screen.findByLabelText('当前密码'), 'current-admin-password')
  await user.type(screen.getByLabelText('新密码'), 'replacement-admin-password')
  await user.type(screen.getByLabelText('确认新密码'), 'replacement-admin-password')
  await user.click(screen.getByRole('button', { name: '修改管理员密码' }))

  expect(await screen.findByRole('heading', { name: '欢迎回来' })).toBeInTheDocument()
  expect(calls).toHaveLength(1)
  expect(calls[0].path).toMatch(/\/api\/auth\/change-password$/)
  expect(calls[0].init?.method).toBe('POST')
  expect((calls[0].init?.headers as Headers).get('X-CSRF-Token')).toBe('csrf-security')
  expect(JSON.parse(String(calls[0].init?.body))).toEqual({
    current_password: 'current-admin-password',
    new_password: 'replacement-admin-password',
  })
})

test('server rejection stays on security page and shows safe detail', async () => {
  window.history.pushState({}, '', '/security')
  vi.stubGlobal('fetch', vi.fn((input: RequestInfo | URL) => {
    const path = String(input)
    const response = authenticated(path)
    if (response) return response
    if (path.endsWith('/api/auth/change-password')) {
      return json({ detail: '当前密码错误' }, 401)
    }
    return json({})
  }))
  const user = userEvent.setup()

  render(<App />)

  await user.type(await screen.findByLabelText('当前密码'), 'wrong-current-password')
  await user.type(screen.getByLabelText('新密码'), 'replacement-admin-password')
  await user.type(screen.getByLabelText('确认新密码'), 'replacement-admin-password')
  await user.click(screen.getByRole('button', { name: '修改管理员密码' }))

  expect(await screen.findByRole('alert')).toHaveTextContent('当前密码错误')
  expect(screen.getByRole('heading', { name: '安全设置' })).toBeInTheDocument()
})
