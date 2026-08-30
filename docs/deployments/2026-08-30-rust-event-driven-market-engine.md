# Rust event-driven market engine rollout

The v2.0 Rust event-driven market engine was promoted on 2026-08-31 (Asia/Shanghai). The existing `v1.0` tag and its prior stable image were not changed.

## Release identity

- Git commit: `bb0593422d8061b3f74b8eb878f88478bf78d6b8`
- Release source: `/opt/gate-quant-releases/8459285`
- Backend image: `sha256:4787a2471ce5edf71fe69ef8066f7368773a9c3d408ef6888f6dbc8dec7d4c41`
- Rust image: `sha256:825a2fd27c22320091a850ada58789320f93b510046fdf1702911b5bed30a197`
- Web image: `sha256:b500a24ef87e1a225c5a725a51fefc8ab0413ffcdc0419f9012b11797d94e09c`
- Previous backend image: `sha256:c978d050f9cbdf306b7ee9436bc7d9efd71354fda5c98916d192f943ebbd8e25`
- Previous Rust image: `sha256:86880d32f433e783dbd869dcdde094ef9abf28ccd76a3125a8f5375a5dbab372`
- Previous web image: `sha256:b670c3de24a688a14f9a507c5812f8f9b874922bf80589fd795d82bffb569455`

The previous images have the rollback tags `gate-quant-console-backend:rollback-7f329af`, `gate-quant-market-engine:rollback-7f329af`, and `gate-quant-console-web:rollback-7f329af`.

## Offline gates

The native Linux replay ran the production event-driven evaluator at `1`, `2`, and `burst` speeds. Rust and Python produced zero decision mismatches.

- Parity capture: 15 events and 11 candidates per speed.
- Performance capture: 1,500 evaluated market events and 4 candidates per speed from 3,001 captured rows.
- Every run had `market_event_count == evaluation_count`, no overflow, and queue high water below capacity.
- Maximum observed queue-latency p99 across all six runs: 342 microseconds.
- Maximum observed evaluation-duration p99 across all six runs: 282 microseconds.
- Maximum queue high water: 16 of 16,384.
- Evidence file: `/opt/gate-quant-releases/8459285/artifacts/market-engine-replay.json`.
- Evidence file SHA-256: `ee8d4cda368848ad2c6155c8b6fa74decc764dcc856ef746c4b55fb50137d350`.

The rollout uncovered a replay-only health-watch race. A critical candidate can invalidate a pending health snapshot by publishing `None`; the old gate waited for only one watch change and could misclassify that invalidation as a Gate protocol failure. Commit `bb05934` adds a regression test and waits until an actual health frame is published. The fixed native replay passed all six gates.

## Staged promotion

The execution worker was stopped with exit code zero before each engine transition. No Gate order was manually submitted, cancelled, or closed during the rollout.

1. The new API, web, and Rust images were started with `MARKET_ENGINE_EVALUATION_MODE=micro_batch`.
2. Rust reported `ready=true`, an open execution fence, fresh `SOXL_USDT` BBO data, no faults, and no queue backlog.
3. Gate and local sizes matched at 251 long and 13 short contracts. Gate and local managed ordinary/conditional order counts were zero.
4. The worker was stopped again, the Rust service was recreated with `MARKET_ENGINE_EVALUATION_MODE=event_driven`, and the worker was restarted only after the socket health check passed.
5. Startup reconciliation completed and fresh BBO readiness reopened the execution fence.

Both staged starts had one fail-closed first-generation control disconnect (`MARKET_ENGINE_EOF`); Docker restarted the Rust process once and the next generation completed the handshake. Both notifications were accepted by PushPlus. No order was emitted during either transition, and the restart count stayed unchanged for the following five-minute observation window. This one-time startup retry remains recorded for follow-up even though the live generation is healthy.

## Live evidence after five minutes

At 2026-08-31 00:23 Asia/Shanghai:

- Worker: `observing`, one active run, one active contract, zero REST failures, no error code, and fresh private WebSocket activity.
- Rust health: `event_driven`, `ready=true`, execution fence open, no faults, and one `SOXL_USDT` subscription.
- Market/evaluation counts: 1,256 / 1,256.
- Queue: depth 0, high water 1 of 16,384; latency p50/p99/max 14/52/242 microseconds.
- Evaluation duration p50/p99/max: 17/79/178 microseconds.
- Gate position: long 251, short 13; local position: long 251, short 13.
- Gate open orders: 0 ordinary and 0 price-triggered; local managed open orders: 0 ordinary and 0 conditional.
- HTTP checks: `/`, `/api/health/live`, and `/api/health/ready` all returned 200.
- Notification dispatcher: enabled, all four categories enabled, no dropped messages, latest request accepted.
- Container restarts: API 0, worker 0, web 0, Rust 1 (the recorded first-generation startup retry).

Eleven resource samples were taken over 5 minutes 21 seconds:

- Rust: 0.10%–3.08% CPU, 1.383–1.516 MiB memory; all but one sample were 0.10%–0.19% CPU.
- Worker: 0.97%–2.34% CPU, 126.2–127.9 MiB memory.
- API: 0.58%–31.61% CPU, 135.2–135.3 MiB memory; the single high sample coincided with deployment diagnostics and the other samples were 0.58%–0.81%.
- Web: 0%–2.38% CPU, 4.574–4.594 MiB memory.

## Exact rollback

Run the following only with the current live evidence rechecked. It closes the worker first, uses the prior Compose/environment definition in `/opt/gate-quant-console`, verifies all three rollback tags against their recorded image digests, and restores the prior images. The old Rust image defaults to `micro_batch`.

```bash
cd /opt/gate-quant-console
docker compose -p gate-quant-console --env-file .env stop -t 30 worker
test "$(docker inspect -f '{{.State.Status}}:{{.State.ExitCode}}' gate-quant-console-worker-1)" = "exited:0"
test "$(docker image inspect -f '{{.Id}}' gate-quant-console-backend:rollback-7f329af)" = "sha256:c978d050f9cbdf306b7ee9436bc7d9efd71354fda5c98916d192f943ebbd8e25"
test "$(docker image inspect -f '{{.Id}}' gate-quant-market-engine:rollback-7f329af)" = "sha256:86880d32f433e783dbd869dcdde094ef9abf28ccd76a3125a8f5375a5dbab372"
test "$(docker image inspect -f '{{.Id}}' gate-quant-console-web:rollback-7f329af)" = "sha256:b670c3de24a688a14f9a507c5812f8f9b874922bf80589fd795d82bffb569455"
docker tag gate-quant-console-backend:rollback-7f329af gate-quant-console-backend:local
docker tag gate-quant-market-engine:rollback-7f329af gate-quant-market-engine:local
docker tag gate-quant-console-web:rollback-7f329af gate-quant-console-web:latest
docker compose -p gate-quant-console --env-file .env up -d --no-build --force-recreate api market-engine web
docker compose -p gate-quant-console --env-file .env up -d --no-build --force-recreate worker
```

After rollback, require healthy API/Rust/web containers, a fresh worker WebSocket timestamp, matching Gate/local quantities, and zero unexpected Gate orders before considering execution restored.
