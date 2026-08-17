# Live Worker Lease Heartbeat Design

## Problem

The live strategy worker renews its 10-second global worker lease only between complete execution iterations. One iteration performs several sequential Gate reconciliation, fill, position, market, and contract requests. A slow iteration can therefore outlive the lease even though the same healthy process is still working. The next renewal fails closed with `global_worker_lease_lost`, the strategy enters `error`, and Docker restarts only the process—not the strategy.

## Considered approaches

1. Increase the lease TTL. This reduces frequency but retains the same failure mode and lengthens genuine failover detection.
2. Renew before individual Gate calls. This is invasive and still cannot protect a single slow request.
3. Run an independent periodic global-lease heartbeat. This uses the existing three-second renewal setting, covers startup reconciliation and every execution step, and preserves the ten-second failure boundary. This is the selected approach.

## Design

After acquiring the global lease and claiming runtime ownership, `LiveStrategyWorker.run` starts one background renewal task. The task waits for `execution_worker_renew_interval_seconds`, renews the global lease, and repeats until stop or lease loss. It does not place, cancel, or reconcile orders.

If renewal returns false or raises, the task records lease loss through an event. The foreground loop observes that event at safe boundaries and raises the existing `global_worker_lease_lost` error, preserving the current audit, PushPlus, strategy-error, and fail-closed behavior. Shutdown cancels and awaits the renewal task before releasing the lease.

The existing foreground `_renew_leases(run)` remains in place: it continues to validate both the global lease and the 60-second per-contract execution lease before each trading step. The new heartbeat fixes the shorter global lease independently and does not weaken order authority.

## Verification and recovery

An asynchronous regression test blocks one trading step while real event-loop time advances beyond at least one renewal interval. It must observe a renewal before allowing the step to finish; the current implementation times out and fails this test. Existing lease-loss behavior remains covered.

After targeted and full backend tests pass, deployment must stop the worker, back up and integrity-check the live database and application, verify Gate positions/orders against local batches, deploy the worker code, restart it, recover the strategy through the existing system-audit path, and observe multiple renewal windows. BTC is out of scope.

