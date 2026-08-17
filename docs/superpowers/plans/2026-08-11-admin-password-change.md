# Administrator Password Change Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add an authenticated web workflow that verifies the current administrator password, replaces it, revokes every administrator session, and returns the browser to login without affecting the live strategy worker.

**Architecture:** Extend the existing single-admin auth service with one atomic password-change transaction and expose it through the existing Session+CSRF protected router. Add a focused Security Settings page and an AuthProvider method that clears local authentication only after the server has revoked every session.

**Tech Stack:** FastAPI, SQLAlchemy 2, Argon2, Pydantic, React 19, TypeScript, React Router, Vitest, Testing Library.

---

### Task 1: Password-change domain transaction

**Files:**
- Modify: `backend/app/services/auth.py`
- Test: `backend/tests/test_auth_api.py`

- [ ] **Step 1: Write failing service/API behavior tests**

Add tests that initialize an administrator, create a second login session, attempt a wrong current password, and assert no password or session changes. Add a success test that posts:

```python
payload = {
    "current_password": PASSWORD,
    "new_password": "replacement-admin-password-2026",
}
response = client.post(
    "/api/auth/change-password",
    json=payload,
    headers={"X-CSRF-Token": csrf},
)
assert response.status_code == 204
```

Then assert both old sessions are rejected, old-password login returns 401, and new-password login returns 200.

- [ ] **Step 2: Run RED test**

Run:

```bash
PYTHONPATH=backend pytest -q backend/tests/test_auth_api.py
```

Expected: FAIL because `/api/auth/change-password` does not exist.

- [ ] **Step 3: Implement the atomic service operation**

Add to `backend/app/services/auth.py`:

```python
def change_admin_password(
    session: Session,
    user_id: int,
    current_password: str,
    new_password: str,
) -> bool:
    user = session.get(User, user_id)
    if user is None or not verify_password(user.password_hash, current_password):
        return False
    user.password_hash = hash_password(new_password)
    session.execute(delete(UserSession).where(UserSession.user_id == user.id))
    session.commit()
    return True
```

Use SQLAlchemy's `delete` statement so all sessions are removed in the same commit as the hash update.

- [ ] **Step 4: Keep tests RED only for the missing route**

Run the same test command. Expected: service-focused assertions pass; endpoint tests still fail with 404.

- [ ] **Step 5: Commit**

```bash
git add backend/app/services/auth.py backend/tests/test_auth_api.py
git commit -m "feat: add atomic administrator password rotation"
```

### Task 2: Authenticated password-change API

**Files:**
- Modify: `backend/app/schemas/auth.py`
- Modify: `backend/app/api/auth.py`
- Test: `backend/tests/test_auth_api.py`

- [ ] **Step 1: Add failing boundary tests**

Cover missing CSRF (403), current password failure (401 with `当前密码错误`), fields shorter than 12 characters (422), success (204), and a deleted session cookie containing `Max-Age=0`.

- [ ] **Step 2: Run RED test**

Run:

```bash
PYTHONPATH=backend pytest -q backend/tests/test_auth_api.py
```

Expected: FAIL with 404 for the new endpoint.

- [ ] **Step 3: Add request schema and route**

Add:

```python
class PasswordChangeRequest(BaseModel):
    current_password: str = Field(min_length=12, max_length=256)
    new_password: str = Field(min_length=12, max_length=256)
```

Add a CSRF-protected route that calls `change_admin_password`, raises 401 on `False`, returns 204 on success, and calls `response.delete_cookie(...)` with the same path, secure, HttpOnly, and SameSite attributes used by logout.

- [ ] **Step 4: Run GREEN auth tests**

Run:

```bash
PYTHONPATH=backend pytest -q backend/tests/test_auth_api.py backend/tests/test_security.py
```

Expected: all tests pass.

- [ ] **Step 5: Commit**

```bash
git add backend/app/schemas/auth.py backend/app/api/auth.py backend/tests/test_auth_api.py
git commit -m "feat: expose secure administrator password change"
```

### Task 3: Security Settings page

**Files:**
- Create: `frontend/src/pages/SecuritySettingsPage.tsx`
- Create: `frontend/src/pages/security-settings.test.tsx`
- Modify: `frontend/src/auth/AuthProvider.tsx`
- Modify: `frontend/src/App.tsx`
- Modify: `frontend/src/components/AppShell.tsx`
- Modify: `frontend/src/styles/global.css`

- [ ] **Step 1: Write the failing UI tests**

Render `/security` with authenticated auth responses. Assert a `安全设置` heading, three password inputs with correct autocomplete values, and a navigation link. Submit mismatched confirmation values and assert no change-password request. Submit matching values and assert this request:

```typescript
expect(path).toMatch(/\/api\/auth\/change-password$/)
expect(init?.method).toBe('POST')
expect((init?.headers as Headers).get('X-CSRF-Token')).toBe('csrf-security')
expect(JSON.parse(String(init?.body))).toEqual({
  current_password: 'current-admin-password',
  new_password: 'replacement-admin-password',
})
```

Return 204 and assert the login heading is rendered.

- [ ] **Step 2: Run RED UI test**

Run:

```bash
npm test -- --run src/pages/security-settings.test.tsx
```

from `frontend/`. Expected: FAIL because the route and page do not exist.

- [ ] **Step 3: Extend AuthProvider**

Expose:

```typescript
changePassword: async (currentPassword: string, newPassword: string) => {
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
```

Do not clear local authentication on a failed request.

- [ ] **Step 4: Build the page and navigation**

Create the form with local state, password input types, browser autocomplete attributes, 12-character and confirmation validation, submitting state, and `role="alert"` error output. Add `/security` to `App.tsx` and add `安全设置` with a lock icon to `AppShell.tsx`. Reuse `.page`, `.panel`, `.form-grid`, `.security-banner`, and existing button/error styles; add only a narrow `.security-settings-layout` rule if needed.

- [ ] **Step 5: Run GREEN UI tests**

Run from `frontend/`:

```bash
npm test -- --run src/pages/security-settings.test.tsx src/App.test.tsx
```

Expected: all tests pass.

- [ ] **Step 6: Commit**

```bash
git add frontend/src/pages/SecuritySettingsPage.tsx frontend/src/pages/security-settings.test.tsx frontend/src/auth/AuthProvider.tsx frontend/src/App.tsx frontend/src/components/AppShell.tsx frontend/src/styles/global.css
git commit -m "feat: add administrator security settings page"
```

### Task 4: Full verification and deployment

**Files:**
- No production files beyond Tasks 1–3

- [ ] **Step 1: Run backend full suite**

```bash
PYTHONPATH=backend pytest -q backend/tests
```

Expected: zero failures.

- [ ] **Step 2: Run frontend full suite and production build**

```bash
npm test -- --run
npm run build
```

Expected: zero test failures and a successful Vite production build.

- [ ] **Step 3: Verify clean changes**

```bash
git diff --check
git status --short
```

Expected: no whitespace errors and a clean worktree after the feature commits.

- [ ] **Step 4: Record live-worker baseline**

Before deployment, capture the worker container ID, RestartCount, runtime phase/heartbeat, run status, and Gate SOXL long/short positions. Do not stop or recreate the worker.

- [ ] **Step 5: Deploy API and web without recreating worker**

Copy backend/frontend source to `/opt/gate-quant-console`, build the backend and web images, then recreate only `api` and `web`. The shared database remains mounted and Worker remains on its existing container/image.

- [ ] **Step 6: Verify production behavior and worker continuity**

Confirm `/` returns HTTP 200, `/api/auth/change-password` returns 401 without a session rather than 404, the Security Settings page renders after login, worker container ID and RestartCount are unchanged, heartbeat advances, runtime remains `observing`, strategy and both cycles remain `running`, and Gate positions remain balanced.
