import { createContext, useContext, useEffect, useMemo, useState } from 'react'

import { apiRequest } from '../api/client'

type AuthStatus = { initialized: boolean; authenticated: boolean }
type SessionResponse = { authenticated: boolean; csrf_token: string }

type AuthContextValue = {
  initialized: boolean
  authenticated: boolean
  loading: boolean
  csrfToken: string | null
  initialize: (password: string) => Promise<void>
  login: (password: string) => Promise<void>
  changePassword: (currentPassword: string, newPassword: string) => Promise<void>
  logout: () => Promise<void>
}

const AuthContext = createContext<AuthContextValue | null>(null)

export function AuthProvider({ children }: { children: React.ReactNode }) {
  const [initialized, setInitialized] = useState(false)
  const [authenticated, setAuthenticated] = useState(false)
  const [csrfToken, setCsrfToken] = useState<string | null>(null)
  const [loading, setLoading] = useState(true)

  useEffect(() => {
    let active = true
    async function restore() {
      try {
        const status = await apiRequest<AuthStatus>('/auth/status')
        if (!active) return
        setInitialized(status.initialized)
        setAuthenticated(status.authenticated)
        if (status.authenticated) {
          const session = await apiRequest<SessionResponse>('/auth/session')
          if (active) setCsrfToken(session.csrf_token)
        }
      } catch {
        if (active) setAuthenticated(false)
      } finally {
        if (active) setLoading(false)
      }
    }
    void restore()
    return () => {
      active = false
    }
  }, [])

  async function submitAuth(path: '/auth/initialize' | '/auth/login', password: string) {
    const session = await apiRequest<SessionResponse>(path, {
      method: 'POST',
      body: JSON.stringify({ password }),
    })
    setInitialized(true)
    setAuthenticated(true)
    setCsrfToken(session.csrf_token)
  }

  async function logout() {
    await apiRequest<void>('/auth/logout', { method: 'POST', csrfToken })
    setAuthenticated(false)
    setCsrfToken(null)
  }

  async function changePassword(currentPassword: string, newPassword: string) {
    await apiRequest<void>('/auth/change-password', {
      method: 'POST',
      csrfToken,
      body: JSON.stringify({
        current_password: currentPassword,
        new_password: newPassword,
      }),
    })
    setAuthenticated(false)
    setCsrfToken(null)
  }

  const value = useMemo<AuthContextValue>(
    () => ({
      initialized,
      authenticated,
      loading,
      csrfToken,
      initialize: (password) => submitAuth('/auth/initialize', password),
      login: (password) => submitAuth('/auth/login', password),
      changePassword,
      logout,
    }),
    [initialized, authenticated, loading, csrfToken],
  )

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>
}

export function useAuth() {
  const context = useContext(AuthContext)
  if (!context) throw new Error('useAuth must be used inside AuthProvider')
  return context
}
