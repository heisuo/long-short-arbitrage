# Virtual Aggregate Two-Decimal Display Design

## Goal

Display every calculable virtual aggregate average price with exactly two decimal places using decimal half-up rounding. Keep the aggregate base quantity text unchanged.

## Scope

- Change only `frontend/src/pages/PositionAuditPage.tsx` and its test.
- Keep the backend's exact decimal strings unchanged.
- Do not change strategy calculations, orders, positions, APIs, or database state.

## Formatting

- `127.096` renders as `127.10（聚合首单4张）`.
- `9.995` renders as `10.00（聚合首单1张）`.
- Base rows continue to render `—`.
- Missing aggregate data continues to render `不可计算`.

The formatter operates on the API decimal string instead of JavaScript binary floating-point numbers so half-up boundary values remain deterministic.

## Verification and Rollout

Add test-first coverage for ordinary rounding and carry into the integer part, run the complete frontend suite, TypeScript check, and production build. Deploy only the frontend source and rebuilt Web image, then verify the rendered bundle, HTTP health, live worker status, Gate/local position equality, and absence of new execution errors. Synchronize the equivalent commits to GitHub `main`.
