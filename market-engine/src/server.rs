//! Supervised Unix-socket daemon for the public Gate market stream.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt::{self, Display, Formatter},
    fs,
    future::Future,
    os::{
        fd::AsRawFd,
        unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    },
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use futures_util::{FutureExt, SinkExt, StreamExt};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf},
    net::{UnixListener, UnixStream},
    sync::{Mutex, mpsc, watch},
    task::JoinSet,
};
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, connect_async_tls_with_config,
    tungstenite::{
        Message,
        client::IntoClientRequest,
        http::{HeaderName, HeaderValue},
    },
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    engine::{
        DispatchOutcome, DispatchUpdate, EngineAuditSnapshot, EngineFault, FillUpdate,
        StrategyEngine,
    },
    gate::{Contract, GateFault, GateInbound, GatePublicStream, SocketControl},
    market::{BboEvent, MICRO_BATCH_PERIOD, MarketFault, MicroBatchBuffer, QueuedBbo},
    protocol::{
        CandidatePreparedAccepted, ClientFrame, ClientMessage, EngineFrame, EngineMessage,
        FillAccepted, FrameHeader, FrameTracker, MAX_CONTROL_FRAME_BYTES, OrderCandidate,
        PROTOCOL_VERSION, ProtocolError, RecoveryRequired, ResnapshotRequest, decode_frame,
        encode_frame,
    },
    state::{
        AggregateDependencySnapshot, CrossSymbolAggregateSnapshot, CrossSymbolAllocationSnapshot,
        CrossSymbolLegSnapshot, CycleTrackerSnapshot, PositionSnapshot, QuantityLockSnapshot,
        SameSymbolAggregateSnapshot, SameSymbolAllocationSnapshot, SideCycleSnapshot,
        StateSnapshot, VirtualBatchSnapshot,
    },
};

pub const DEFAULT_SOCKET_PATH: &str = "/run/gate-quant/market-engine.sock";
const MAX_FAULT_HISTORY: usize = 32;
pub const RUST_REPLAY_PRODUCER: &str = "market-engine-rust-replay-v1";
pub const RUST_REPLAY_PROTOCOL: &str = "gate-public-stream+strategy-engine";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EvaluationMode {
    MicroBatch,
    EventDriven,
}

impl EvaluationMode {
    pub fn parse(raw: &str) -> Result<Self, ServerFault> {
        match raw {
            "micro_batch" => Ok(Self::MicroBatch),
            "event_driven" => Ok(Self::EventDriven),
            _ => Err(ServerFault::InvalidConfig),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MicroBatch => "micro_batch",
            Self::EventDriven => "event_driven",
        }
    }
}

#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub socket_path: PathBuf,
    pub evaluation_mode: EvaluationMode,
    pub market_buffer_capacity: usize,
    pub control_queue_capacity: usize,
    pub candidate_queue_capacity: usize,
    pub health_interval: Duration,
    pub ping_interval: Duration,
    pub ping_timeout: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            socket_path: PathBuf::from(DEFAULT_SOCKET_PATH),
            evaluation_mode: EvaluationMode::EventDriven,
            market_buffer_capacity: 16_384,
            control_queue_capacity: 256,
            candidate_queue_capacity: 256,
            health_interval: Duration::from_secs(1),
            ping_interval: Duration::from_secs(10),
            ping_timeout: Duration::from_secs(30),
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplayCaptureRow {
    received_offset_ms: u64,
    raw: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplayStage {
    name: String,
    start_offset_ms: u64,
    snapshot: StateSnapshot,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplayScenario {
    schema: String,
    stages: Vec<ReplayStage>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OfflineReplayReport {
    pub producer: &'static str,
    pub protocol: &'static str,
    pub test_harness: bool,
    pub speed: String,
    pub event_count: u64,
    pub candidate_count: usize,
    pub candidates: Vec<OrderCandidate>,
    pub batch_count: usize,
    pub max_batch_events: usize,
    pub p50_ms: f64,
    pub p99_ms: f64,
    pub cpu_ms: f64,
    pub max_batch_ms: f64,
    pub buffer_high_water: usize,
    pub evaluation_mode: &'static str,
    pub market_event_count: u64,
    pub evaluation_count: usize,
    pub market_queue_high_water: usize,
    pub market_queue_capacity: usize,
    pub queue_latency_us_p50: f64,
    pub queue_latency_us_p99: f64,
    pub queue_latency_us_max: f64,
    pub evaluation_duration_us_p50: f64,
    pub evaluation_duration_us_p99: f64,
    pub evaluation_duration_us_max: f64,
    pub overflow: bool,
    pub stage_count: usize,
    pub category_counts: BTreeMap<String, usize>,
}

fn replay_stages(path: &Path) -> Result<Vec<ReplayStage>, ServerFault> {
    let raw = fs::read_to_string(path).map_err(|_| ServerFault::ControlState)?;
    let value: Value = serde_json::from_str(&raw).map_err(|_| ServerFault::ControlState)?;
    if value.get("schema").is_none() {
        let snapshot: StateSnapshot =
            serde_json::from_value(value).map_err(|_| ServerFault::ControlState)?;
        return Ok(vec![ReplayStage {
            name: "snapshot".to_owned(),
            start_offset_ms: 0,
            snapshot,
        }]);
    }
    let scenario: ReplayScenario =
        serde_json::from_value(value).map_err(|_| ServerFault::ControlState)?;
    if scenario.schema != "market-engine-replay-scenario-v1" || scenario.stages.is_empty() {
        return Err(ServerFault::ControlState);
    }
    let first = scenario.stages.first().ok_or(ServerFault::ControlState)?;
    if first.start_offset_ms != 0 || first.name.is_empty() {
        return Err(ServerFault::ControlState);
    }
    let generation = first.snapshot.engine_generation.clone();
    let strategy_group_id = first.snapshot.strategy_group_id;
    let mut prior_start = None;
    let mut prior_snapshot: Option<&StateSnapshot> = None;
    let mut prior_state = None;
    let mut position_versions = BTreeMap::new();
    for stage in &scenario.stages {
        if stage.name.is_empty()
            || prior_start.is_some_and(|prior| stage.start_offset_ms <= prior)
            || stage.snapshot.engine_generation != generation
            || stage.snapshot.strategy_group_id != strategy_group_id
            || prior_snapshot
                .is_some_and(|prior| stage.snapshot.config_version < prior.config_version)
            || prior_state.is_some_and(|prior| stage.snapshot.state_version <= prior)
        {
            return Err(ServerFault::ControlState);
        }
        if prior_snapshot.is_some_and(|prior| {
            stage.snapshot.config_version == prior.config_version
                && (stage.snapshot.cross_symbol_aggregate_enabled
                    != prior.cross_symbol_aggregate_enabled
                    || stage.snapshot.desired_contracts != prior.desired_contracts
                    || stage.snapshot.replenishment_rules != prior.replenishment_rules
                    || stage.snapshot.take_profit_tiers != prior.take_profit_tiers
                    || stage.snapshot.symbols != prior.symbols
                    || stage.snapshot.contracts != prior.contracts)
        }) {
            return Err(ServerFault::ControlState);
        }
        for position in &stage.snapshot.positions {
            if position_versions
                .get(&position.id)
                .is_some_and(|prior| position.position_version <= *prior)
            {
                return Err(ServerFault::ControlState);
            }
            position_versions.insert(position.id, position.position_version);
        }
        prior_start = Some(stage.start_offset_ms);
        prior_snapshot = Some(&stage.snapshot);
        prior_state = Some(stage.snapshot.state_version);
    }
    Ok(scenario.stages)
}

fn replay_category_counts(
    candidates: &[OrderCandidate],
) -> Result<BTreeMap<String, usize>, ServerFault> {
    let mut counts = BTreeMap::new();
    for candidate in candidates {
        let category = match &candidate.aggregate_plan {
            None if matches!(
                candidate.purpose.as_str(),
                "initial" | "take_profit" | "replenishment"
            ) =>
            {
                candidate.purpose.clone()
            }
            Some(plan)
                if plan.kind == "same_symbol"
                    && matches!(plan.role.as_str(), "initiator" | "opposite") =>
            {
                "same_symbol_aggregate".to_owned()
            }
            Some(plan)
                if plan.kind == "cross_symbol"
                    && matches!(plan.role.as_str(), "source" | "target") =>
            {
                format!("cross_symbol_{}", plan.role)
            }
            _ => return Err(ServerFault::ControlState),
        };
        *counts.entry(category).or_insert(0) += 1;
    }
    Ok(counts)
}

fn replay_cpu_micros() -> Result<u64, ServerFault> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage writes one complete rusage value on a successful call.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
        return Err(ServerFault::Clock);
    }
    // SAFETY: the successful call above initialized the complete value.
    let usage = unsafe { usage.assume_init() };
    let timeval_micros = |value: libc::timeval| -> Result<u64, ServerFault> {
        let seconds = u64::try_from(value.tv_sec).map_err(|_| ServerFault::Clock)?;
        let micros = u64::try_from(value.tv_usec).map_err(|_| ServerFault::Clock)?;
        seconds
            .checked_mul(1_000_000)
            .and_then(|total| total.checked_add(micros))
            .ok_or(ServerFault::Clock)
    };
    timeval_micros(usage.ru_utime)?
        .checked_add(timeval_micros(usage.ru_stime)?)
        .ok_or(ServerFault::Clock)
}

fn replay_percentile(mut rows: Vec<u128>, numerator: usize) -> f64 {
    rows.sort_unstable();
    let index = (rows.len() * numerator).div_ceil(100).saturating_sub(1);
    rows[index] as f64 / 1_000_000.0
}

fn replay_latch_open(latch: &ExecutionLatch) -> Result<(), ServerFault> {
    if latch.is_open() {
        Ok(())
    } else {
        Err(latch.fault().unwrap_or(ServerFault::TaskStopped))
    }
}

async fn replay_wait_for_evaluations(
    runtime: &Arc<Mutex<Runtime>>,
    latch: &ExecutionLatch,
    expected: u64,
) -> Result<(), ServerFault> {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if !latch.is_open() {
                return;
            }
            if runtime.lock().await.evaluations.events >= expected {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .map_err(|_| ServerFault::TaskStopped)?;
    if let Some(fault) = latch.fault() {
        return Err(fault);
    }
    Ok(())
}

async fn replay_wait_for_health<T: Clone>(
    receiver: &mut watch::Receiver<Option<T>>,
) -> Result<(), ServerFault> {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if receiver.borrow().is_some() {
                return Ok(());
            }
            receiver
                .changed()
                .await
                .map_err(|_| ServerFault::TaskStopped)?;
        }
    })
    .await
    .map_err(|_| ServerFault::TaskStopped)?
}

struct ReplayCandidates {
    candidates: Vec<OrderCandidate>,
    latencies: Vec<u128>,
}

impl ReplayCandidates {
    fn new() -> Self {
        Self {
            candidates: Vec::new(),
            latencies: Vec::new(),
        }
    }

    fn record(
        &mut self,
        frame: EngineFrame,
        queued_at: Instant,
        observed_at: Instant,
    ) -> Result<(), ServerFault> {
        let EngineMessage::OrderCandidate(candidate) = frame.message else {
            return Err(ServerFault::ControlProtocol);
        };
        let latency = observed_at
            .checked_duration_since(queued_at)
            .ok_or(ServerFault::Clock)?;
        self.latencies.push(latency.as_nanos());
        self.candidates.push(*candidate);
        Ok(())
    }
}

async fn replay_collect_candidates(
    mut receiver: mpsc::Receiver<EngineFrame>,
    enqueued_at: Arc<StdMutex<BTreeMap<u64, Instant>>>,
) -> Result<ReplayCandidates, ServerFault> {
    let mut collected = ReplayCandidates::new();
    while let Some(frame) = receiver.recv().await {
        let observed_at = Instant::now();
        let EngineMessage::OrderCandidate(candidate) = &frame.message else {
            return Err(ServerFault::ControlProtocol);
        };
        let queued_at = {
            let enqueued_at = enqueued_at
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            enqueued_at
                .get(&candidate.quote_sequence)
                .copied()
                .ok_or(ServerFault::ControlState)?
        };
        collected.record(frame, queued_at, observed_at)?;
    }
    Ok(collected)
}

async fn supervised_replay_candidate_task<F>(
    future: F,
    runtime: Arc<Mutex<Runtime>>,
    latch: ExecutionLatch,
) -> Result<ReplayCandidates, ServerFault>
where
    F: Future<Output = Result<ReplayCandidates, ServerFault>> + Send,
{
    let outcome = AssertUnwindSafe(future).catch_unwind().await;
    match outcome {
        Ok(Ok(collected)) if !latch.is_open() => Ok(collected),
        Ok(Ok(_)) => {
            latch.trip(&runtime, ServerFault::TaskStopped).await;
            Err(ServerFault::TaskStopped)
        }
        Ok(Err(error)) => {
            latch.trip(&runtime, error).await;
            Err(error)
        }
        Err(_) => {
            latch.trip(&runtime, ServerFault::TaskPanicked).await;
            Err(ServerFault::TaskPanicked)
        }
    }
}

struct ReplayTasks {
    candidate: Option<tokio::task::JoinHandle<Result<ReplayCandidates, ServerFault>>>,
    event: Option<tokio::task::JoinHandle<Result<(), ServerFault>>>,
    health: Option<tokio::task::JoinHandle<Result<(), ServerFault>>>,
    latch: ExecutionLatch,
}

impl ReplayTasks {
    async fn finish(
        mut self,
        runtime: &Arc<Mutex<Runtime>>,
    ) -> Result<ReplayCandidates, ServerFault> {
        self.latch.shutdown(runtime).await;
        self.event
            .take()
            .ok_or(ServerFault::TaskStopped)?
            .await
            .map_err(|_| ServerFault::TaskPanicked)??;
        self.health
            .take()
            .ok_or(ServerFault::TaskStopped)?
            .await
            .map_err(|_| ServerFault::TaskPanicked)??;
        self.candidate
            .take()
            .ok_or(ServerFault::TaskStopped)?
            .await
            .map_err(|_| ServerFault::TaskPanicked)?
    }
}

impl Drop for ReplayTasks {
    fn drop(&mut self) {
        self.latch.close();
        if let Some(task) = self.candidate.take() {
            task.abort();
        }
        if let Some(task) = self.event.take() {
            task.abort();
        }
        if let Some(task) = self.health.take() {
            task.abort();
        }
    }
}

/// Run a secret-free capture through the real Gate decoder and StrategyEngine.
///
/// This entry point deliberately has no dispatcher or socket output: it can
/// produce evidence, but it cannot execute any candidate.
pub async fn run_offline_replay(
    snapshot_path: &Path,
    fixture_path: &Path,
    speed: &str,
    buffer_capacity: usize,
) -> Result<OfflineReplayReport, ServerFault> {
    if buffer_capacity == 0 || !snapshot_path.is_file() || !fixture_path.is_file() {
        return Err(ServerFault::InvalidConfig);
    }
    let speed_divisor = match speed {
        "burst" => None,
        value => Some(
            value
                .parse::<u64>()
                .ok()
                .filter(|value| *value > 0)
                .ok_or(ServerFault::InvalidConfig)?,
        ),
    };
    let stages = replay_stages(snapshot_path)?;
    let desired = stages
        .iter()
        .flat_map(|stage| stage.snapshot.desired_contracts.iter())
        .map(|value| Contract::parse(value).map_err(|_| ServerFault::ControlState))
        .collect::<Result<BTreeSet<_>, _>>()?;
    let mut engine = StrategyEngine::new();
    engine
        .install_snapshot(stages[0].snapshot.clone())
        .map_err(|_| ServerFault::ControlState)?;

    let mut gate = GatePublicStream::new();
    let subscription_requests = gate
        .replace_contracts_at(desired.clone(), 1_786_330_923)
        .map_err(|_| ServerFault::GateProtocol)?;
    for request in subscription_requests {
        let request: Value =
            serde_json::from_str(&request).map_err(|_| ServerFault::GateProtocol)?;
        let acknowledgement = json!({
            "time": request["time"],
            "time_ms": request["time"].as_u64().ok_or(ServerFault::GateProtocol)? * 1_000,
            "channel": "futures.book_ticker",
            "event": request["event"],
            "payload": request["payload"],
            "result": {"status": "success"}
        });
        gate.decode_text(
            &serde_json::to_string(&acknowledgement).map_err(|_| ServerFault::GateProtocol)?,
            1_786_330_923_000,
        )
        .map_err(|_| ServerFault::GateProtocol)?;
    }

    let buffer = Arc::new(MicroBatchBuffer::new(buffer_capacity));
    let first = stages.first().ok_or(ServerFault::ControlState)?;
    let first_desired = contracts(&first.snapshot.desired_contracts)?;
    let mut replay_runtime = Runtime::new_with_mode(EvaluationMode::EventDriven);
    replay_runtime.phase = ControlPhase::Running;
    replay_runtime.engine_generation = Some(first.snapshot.engine_generation.clone());
    replay_runtime.strategy_group_id = Some(first.snapshot.strategy_group_id);
    replay_runtime.config_version = Some(first.snapshot.config_version);
    replay_runtime.state_version = Some(first.snapshot.state_version);
    replay_runtime.engine = engine;
    replay_runtime.plan_epoch = 1;
    replay_runtime.gate_plan_epoch = 1;
    replay_runtime.desired = first_desired.clone();
    replay_runtime.subscribed = first_desired.clone();
    replay_runtime.fresh = first_desired;
    replay_runtime.ready = true;
    replay_runtime.ready_announced = true;
    replay_runtime.ws_generation = 1;
    let runtime = Arc::new(Mutex::new(replay_runtime));
    let queue_capacity = buffer_capacity.max(256);
    let (critical_tx, critical_rx) = mpsc::channel(queue_capacity);
    let (health_tx, mut health_rx) = watch::channel(None);
    let outbound = ControlOutbound::new(critical_tx, health_tx);
    let latch = ExecutionLatch::new();
    let cancellation = latch.cancellation.clone();
    let enqueued_at = Arc::new(StdMutex::new(BTreeMap::new()));
    let candidate_task = tokio::spawn(supervised_replay_candidate_task(
        replay_collect_candidates(critical_rx, Arc::clone(&enqueued_at)),
        Arc::clone(&runtime),
        latch.clone(),
    ));
    let event_task = tokio::spawn(supervised_task(
        event_loop(
            Arc::clone(&runtime),
            Arc::clone(&buffer),
            outbound.clone(),
            cancellation.clone(),
            latch.clone(),
        ),
        Arc::clone(&runtime),
        latch.clone(),
    ));
    let health_task = tokio::spawn(supervised_task(
        health_loop(
            Arc::clone(&runtime),
            Arc::clone(&buffer),
            outbound,
            Duration::from_secs(1),
            cancellation.clone(),
        ),
        Arc::clone(&runtime),
        latch.clone(),
    ));
    let tasks = ReplayTasks {
        candidate: Some(candidate_task),
        event: Some(event_task),
        health: Some(health_task),
        latch: latch.clone(),
    };
    let mut prior_offset: Option<u64> = None;
    let mut pushed_events = 0_u64;
    let mut stage_index = 0_usize;
    let cpu_started = replay_cpu_micros()?;

    let capture = fs::read_to_string(fixture_path).map_err(|_| ServerFault::GateProtocol)?;
    let replay_started = tokio::time::Instant::now();
    for line in capture.lines() {
        replay_latch_open(&latch)?;
        let row: ReplayCaptureRow =
            serde_json::from_str(line).map_err(|_| ServerFault::GateProtocol)?;
        if prior_offset.is_some_and(|prior| row.received_offset_ms < prior) || row.raw.is_empty() {
            return Err(ServerFault::GateProtocol);
        }
        prior_offset = Some(row.received_offset_ms);
        let replay_offset = speed_divisor
            .map(|divisor| row.received_offset_ms / divisor)
            .unwrap_or(0);
        if speed_divisor.is_some() {
            tokio::select! {
                _ = tokio::time::sleep_until(
                    replay_started + Duration::from_millis(replay_offset)
                ) => {}
                _ = cancellation.cancelled() => replay_latch_open(&latch)?,
            }
        }
        while stage_index + 1 < stages.len()
            && row.received_offset_ms >= stages[stage_index + 1].start_offset_ms
        {
            replay_wait_for_evaluations(&runtime, &latch, pushed_events).await?;
            stage_index += 1;
            let stage = &stages[stage_index];
            let desired = contracts(&stage.snapshot.desired_contracts)?;
            let mut state = runtime.lock().await;
            buffer.clear_active().map_err(market_fault)?;
            state
                .engine
                .install_snapshot(stage.snapshot.clone())
                .map_err(|_| ServerFault::ControlState)?;
            state.config_version = Some(stage.snapshot.config_version);
            state.state_version = Some(stage.snapshot.state_version);
            state.desired = desired.clone();
            state.subscribed = desired.clone();
            state.fresh = desired;
            state.plan_epoch = state
                .plan_epoch
                .checked_add(1)
                .ok_or(ServerFault::ControlState)?;
            state.gate_plan_epoch = state.plan_epoch;
        }
        let envelope: Value =
            serde_json::from_str(&row.raw).map_err(|_| ServerFault::GateProtocol)?;
        if envelope.get("channel").and_then(Value::as_str) != Some("futures.book_ticker")
            || envelope.get("event").and_then(Value::as_str) != Some("update")
        {
            continue;
        }
        let Some(contract) = envelope
            .get("result")
            .and_then(|result| result.get("s"))
            .and_then(Value::as_str)
        else {
            return Err(ServerFault::GateProtocol);
        };
        let contract = Contract::parse(contract).map_err(|_| ServerFault::GateProtocol)?;
        if !desired.contains(&contract) {
            continue;
        }
        let received_at = 1_786_330_923_000_u64
            .checked_add(replay_offset)
            .ok_or(ServerFault::Clock)?;
        let GateInbound::Bbo(event) = gate
            .decode_text(&row.raw, received_at)
            .map_err(|_| ServerFault::GateProtocol)?
        else {
            return Err(ServerFault::GateProtocol);
        };
        let queued_at = Instant::now();
        enqueued_at
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .insert(event.receive_sequence, queued_at);
        if buffer.push_with_outcome(event).map_err(market_fault)? {
            pushed_events = pushed_events.checked_add(1).ok_or(ServerFault::Clock)?;
        }
    }
    replay_wait_for_evaluations(&runtime, &latch, pushed_events).await?;
    replay_wait_for_health(&mut health_rx).await?;
    let replay_candidates = tasks.finish(&runtime).await?;
    let candidates = replay_candidates.candidates;
    let candidate_latencies = replay_candidates.latencies;
    let evaluations = {
        let state = runtime.lock().await;
        state.evaluations.clone()
    };
    if pushed_events == 0
        || evaluations.count == 0
        || candidate_latencies.is_empty()
        || stage_index + 1 != stages.len()
    {
        return Err(ServerFault::GateProtocol);
    }
    let cpu_micros = replay_cpu_micros()?
        .checked_sub(cpu_started)
        .ok_or(ServerFault::Clock)?;
    let max_batch_ms = evaluations.maximum_us as f64 / 1_000.0;
    let evaluation_duration_us_p50 = evaluations.percentile(50, 100) as f64;
    let evaluation_duration_us_p99 = evaluations.percentile(99, 100) as f64;
    let evaluation_duration_us_max = evaluations.maximum_us as f64;
    let queue_latency_us_p50 = evaluations.queue_percentile(50, 100) as f64;
    let queue_latency_us_p99 = evaluations.queue_percentile(99, 100) as f64;
    let queue_latency_us_max = evaluations.queue_maximum_us as f64;
    let category_counts = replay_category_counts(&candidates)?;
    Ok(OfflineReplayReport {
        producer: RUST_REPLAY_PRODUCER,
        protocol: RUST_REPLAY_PROTOCOL,
        test_harness: false,
        speed: speed.to_owned(),
        event_count: evaluations.events,
        candidate_count: candidates.len(),
        candidates,
        batch_count: usize::try_from(evaluations.count).map_err(|_| ServerFault::Clock)?,
        max_batch_events: 1,
        p50_ms: replay_percentile(candidate_latencies.clone(), 50),
        p99_ms: replay_percentile(candidate_latencies, 99),
        cpu_ms: cpu_micros as f64 / 1_000.0,
        max_batch_ms,
        buffer_high_water: buffer.high_water_mark(),
        evaluation_mode: EvaluationMode::EventDriven.as_str(),
        market_event_count: evaluations.events,
        evaluation_count: usize::try_from(evaluations.count).map_err(|_| ServerFault::Clock)?,
        market_queue_high_water: buffer.high_water_mark(),
        market_queue_capacity: buffer.capacity(),
        queue_latency_us_p50,
        queue_latency_us_p99,
        queue_latency_us_max,
        evaluation_duration_us_p50,
        evaluation_duration_us_p99,
        evaluation_duration_us_max,
        overflow: buffer.is_faulted(),
        stage_count: stages.len(),
        category_counts,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ServerFault {
    InvalidConfig,
    SocketInUse,
    SocketIo,
    ControlDisconnected,
    ControlProtocol,
    DuplicateControlFrame,
    UnexpectedControl,
    ControlState,
    GateDisconnected,
    GateProtocol,
    GateSubscription,
    MarketBufferOverflow,
    MarketSequence,
    ControlQueueOverflow,
    CandidateQueueOverflow,
    BatchOverrun,
    Clock,
    TaskPanicked,
    TaskStopped,
}

impl Display for ServerFault {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidConfig => "invalid market-engine server configuration",
            Self::SocketInUse => "market-engine socket path is already in use",
            Self::SocketIo => "market-engine Unix socket I/O failed",
            Self::ControlDisconnected => "Python control client disconnected",
            Self::ControlProtocol => "Python control frame is invalid",
            Self::DuplicateControlFrame => "Python control message ID was replayed",
            Self::UnexpectedControl => "Python control message is out of phase",
            Self::ControlState => "Python control state update failed closed",
            Self::GateDisconnected => "Gate public WebSocket disconnected",
            Self::GateProtocol => "Gate public WebSocket protocol failed",
            Self::GateSubscription => "Gate subscription was rejected or mismatched",
            Self::MarketBufferOverflow => "market BBO buffer overflowed",
            Self::MarketSequence => "market BBO receive sequence regressed",
            Self::ControlQueueOverflow => "control input queue overflowed",
            Self::CandidateQueueOverflow => "candidate/control output queue overflowed",
            Self::BatchOverrun => "three consecutive market batches exceeded 100 ms",
            Self::Clock => "system clock is before the Unix epoch",
            Self::TaskPanicked => "a supervised market-engine task panicked",
            Self::TaskStopped => "a supervised market-engine task stopped unexpectedly",
        })
    }
}

impl std::error::Error for ServerFault {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GateTransportMessage {
    Text(String),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    Closed,
}

#[async_trait]
pub trait GateConnection: Send {
    async fn send(&mut self, message: GateTransportMessage) -> Result<(), ServerFault>;
    async fn receive(&mut self) -> Result<GateTransportMessage, ServerFault>;
}

#[async_trait]
pub trait GateConnector: Send + Sync {
    async fn connect(&self) -> Result<Box<dyn GateConnection>, ServerFault>;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RealGateConnector;

const GATE_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
static GATE_TLS_PROTOCOL_VERSIONS: &[&rustls::SupportedProtocolVersion] =
    &[&rustls::version::TLS12];

fn gate_tls_protocol_versions() -> &'static [&'static rustls::SupportedProtocolVersion] {
    GATE_TLS_PROTOCOL_VERSIONS
}

fn gate_tls_connector() -> Connector {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let config = rustls::ClientConfig::builder_with_protocol_versions(gate_tls_protocol_versions())
        .with_root_certificates(roots)
        .with_no_client_auth();
    Connector::Rustls(Arc::new(config))
}

struct RealGateConnection {
    socket: WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
}

#[async_trait]
impl GateConnector for RealGateConnector {
    async fn connect(&self) -> Result<Box<dyn GateConnection>, ServerFault> {
        let settings = GatePublicStream::connection_settings();
        let mut request = settings
            .endpoint
            .into_client_request()
            .map_err(|_| ServerFault::GateProtocol)?;
        for (name, value) in settings.headers {
            request.headers_mut().insert(
                HeaderName::from_bytes(name.as_bytes()).map_err(|_| ServerFault::GateProtocol)?,
                HeaderValue::from_str(value).map_err(|_| ServerFault::GateProtocol)?,
            );
        }
        // Gate's futures endpoint currently closes TLS 1.3 ClientHello messages;
        // use its negotiated TLS 1.2 path and bound reconnect latency.
        let connect =
            connect_async_tls_with_config(request, None, false, Some(gate_tls_connector()));
        let (socket, _) = tokio::time::timeout(GATE_CONNECT_TIMEOUT, connect)
            .await
            .map_err(|_| ServerFault::GateDisconnected)?
            .map_err(|_| ServerFault::GateDisconnected)?;
        Ok(Box::new(RealGateConnection { socket }))
    }
}

#[async_trait]
impl GateConnection for RealGateConnection {
    async fn send(&mut self, message: GateTransportMessage) -> Result<(), ServerFault> {
        let message = match message {
            GateTransportMessage::Text(value) => Message::Text(value.into()),
            GateTransportMessage::Ping(value) => Message::Ping(value.into()),
            GateTransportMessage::Pong(value) => Message::Pong(value.into()),
            GateTransportMessage::Closed => Message::Close(None),
        };
        self.socket
            .send(message)
            .await
            .map_err(|_| ServerFault::GateDisconnected)
    }

    async fn receive(&mut self) -> Result<GateTransportMessage, ServerFault> {
        match self.socket.next().await {
            Some(Ok(Message::Text(value))) => Ok(GateTransportMessage::Text(value.to_string())),
            Some(Ok(Message::Ping(value))) => Ok(GateTransportMessage::Ping(value.to_vec())),
            Some(Ok(Message::Pong(value))) => Ok(GateTransportMessage::Pong(value.to_vec())),
            Some(Ok(Message::Close(_))) | None => Ok(GateTransportMessage::Closed),
            Some(Ok(Message::Binary(_))) | Some(Ok(Message::Frame(_))) => {
                Err(ServerFault::GateProtocol)
            }
            Some(Err(_)) => Err(ServerFault::GateDisconnected),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct SubscriptionPlan {
    epoch: u64,
    desired: BTreeSet<Contract>,
    reset_market: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ControlPhase {
    AwaitHello,
    AwaitSnapshot,
    Running,
}

#[derive(Clone, Default)]
struct EvaluationMetrics {
    count: u64,
    events: u64,
    last_events: u64,
    last_duration_us: u64,
    last_observed_at: Option<u64>,
    durations_us: VecDeque<u64>,
    maximum_us: u64,
    queue_durations_us: VecDeque<u64>,
    queue_maximum_us: u64,
    last_sequence: Option<u64>,
    consecutive_overruns: u8,
}

impl EvaluationMetrics {
    fn observe(
        &mut self,
        events: usize,
        queue_latency: Duration,
        elapsed: Duration,
        sequence: Option<u64>,
        observed_at: u64,
    ) -> Result<(), ServerFault> {
        self.count = self.count.saturating_add(1);
        let event_count = u64::try_from(events).unwrap_or(u64::MAX);
        self.events = self.events.saturating_add(event_count);
        let micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        self.last_events = event_count;
        self.last_duration_us = micros;
        self.last_observed_at = Some(observed_at);
        self.last_sequence = sequence.or(self.last_sequence);
        self.maximum_us = self.maximum_us.max(micros);
        if self.durations_us.len() == 1_024 {
            self.durations_us.pop_front();
        }
        self.durations_us.push_back(micros);
        let queue_micros = u64::try_from(queue_latency.as_micros()).unwrap_or(u64::MAX);
        self.queue_maximum_us = self.queue_maximum_us.max(queue_micros);
        if self.queue_durations_us.len() == 1_024 {
            self.queue_durations_us.pop_front();
        }
        self.queue_durations_us.push_back(queue_micros);
        if elapsed > MICRO_BATCH_PERIOD {
            self.consecutive_overruns = self.consecutive_overruns.saturating_add(1);
            if self.consecutive_overruns >= 3 {
                return Err(ServerFault::BatchOverrun);
            }
        } else {
            self.consecutive_overruns = 0;
        }
        Ok(())
    }

    fn percentile(&self, numerator: usize, denominator: usize) -> u64 {
        Self::percentile_of(&self.durations_us, numerator, denominator)
    }

    fn queue_percentile(&self, numerator: usize, denominator: usize) -> u64 {
        Self::percentile_of(&self.queue_durations_us, numerator, denominator)
    }

    fn percentile_of(values: &VecDeque<u64>, numerator: usize, denominator: usize) -> u64 {
        if values.is_empty() {
            return 0;
        }
        let mut sorted = values.iter().copied().collect::<Vec<_>>();
        sorted.sort_unstable();
        let index = ((sorted.len() - 1) * numerator).div_ceil(denominator);
        sorted[index.min(sorted.len() - 1)]
    }
}

struct Runtime {
    phase: ControlPhase,
    frame_tracker: FrameTracker,
    seen_message_ids: BTreeSet<String>,
    last_control_sent_at: Option<u64>,
    engine_generation: Option<String>,
    strategy_group_id: Option<u64>,
    config_version: Option<u64>,
    state_version: Option<u64>,
    engine: StrategyEngine,
    plan_epoch: u64,
    gate_plan_epoch: u64,
    desired: BTreeSet<Contract>,
    subscribed: BTreeSet<Contract>,
    fresh: BTreeSet<Contract>,
    ready: bool,
    ready_announced: bool,
    seed_quotes: BTreeMap<Contract, BboEvent>,
    resnapshot: Option<ResnapshotRequest>,
    emitted_resnapshot_id: Option<String>,
    ws_generation: u64,
    last_control_frame_at: Option<u64>,
    last_public_frame_at: Option<u64>,
    last_public_receipt_at: Option<u64>,
    candidate_count: u64,
    faults: VecDeque<String>,
    evaluation_mode: EvaluationMode,
    evaluations: EvaluationMetrics,
}

struct HealthSnapshot {
    header: FrameHeader,
    engine: EngineAuditSnapshot,
    subscriptions: BTreeSet<Contract>,
    ws_generation: u64,
    plan_epoch: u64,
    gate_plan_epoch: u64,
    last_control_frame_at: Option<u64>,
    last_public_frame_at: Option<u64>,
    last_public_receipt_at: Option<u64>,
    evaluations: EvaluationMetrics,
    buffer_depth: usize,
    buffer_high_water: usize,
    buffer_capacity: usize,
    evaluation_mode: EvaluationMode,
    execution_fence_open: bool,
    candidate_count: u64,
    ready: bool,
    resnapshot_reason: Option<String>,
    faults: VecDeque<String>,
}

fn cold_audit_or_default<T>(
    result: Result<Vec<T>, EngineFault>,
    faults: &mut VecDeque<String>,
    fault: &str,
) -> Vec<T> {
    match result {
        Ok(rows) => rows,
        Err(_) => {
            faults.retain(|known| known != fault);
            if faults.len() >= MAX_FAULT_HISTORY {
                faults.pop_front();
            }
            faults.push_back(fault.to_owned());
            Vec::new()
        }
    }
}

impl HealthSnapshot {
    fn into_frame(self) -> EngineFrame {
        let mut faults = self.faults;
        let is_subscribed = |contract: &str| {
            self.subscriptions
                .iter()
                .any(|subscribed| subscribed.as_str() == contract)
        };
        let symbol_quotes = self
            .engine
            .quote_audits()
            .into_iter()
            .filter(|audit| is_subscribed(&audit.contract))
            .collect::<Vec<_>>();
        let strategy_audits = self.engine.strategy_audits();
        let strategy_audits =
            cold_audit_or_default(strategy_audits, &mut faults, "HEALTH_STRATEGY_AUDIT_FAILED")
                .into_iter()
                .filter(|audit| is_subscribed(&audit.contract))
                .collect::<Vec<_>>();
        let aggregate_audits = self.engine.aggregate_audits();
        let aggregate_audits = cold_audit_or_default(
            aggregate_audits,
            &mut faults,
            "HEALTH_AGGREGATE_AUDIT_FAILED",
        )
        .into_iter()
        .filter(|audit| {
            is_subscribed(&audit.source_contract) && is_subscribed(&audit.target_contract)
        })
        .collect::<Vec<_>>();
        let subscriptions = self
            .subscriptions
            .iter()
            .map(Contract::as_str)
            .collect::<Vec<_>>();
        let payload = json!({
            "ws_generation": self.ws_generation,
            "plan_epoch": self.plan_epoch,
            "gate_plan_epoch": self.gate_plan_epoch,
            "subscription_count": self.subscriptions.len(),
            "subscriptions": subscriptions,
            "last_control_frame_at": self.last_control_frame_at,
            "last_public_frame_at": self.last_public_frame_at,
            "last_public_receipt_at": self.last_public_receipt_at,
            "batch_count": self.evaluations.count,
            "batch_events": self.evaluations.events,
            "last_batch_at": self.evaluations.last_observed_at,
            "last_batch_events": self.evaluations.last_events,
            "last_batch_duration_us": self.evaluations.last_duration_us,
            "batch_duration_us_p50": self.evaluations.percentile(50, 100),
            "batch_duration_us_p99": self.evaluations.percentile(99, 100),
            "batch_duration_us_max": self.evaluations.maximum_us,
            "buffer_depth": self.buffer_depth,
            "buffer_high_water": self.buffer_high_water,
            "evaluation_mode": self.evaluation_mode.as_str(),
            "market_event_count": self.evaluations.events,
            "evaluation_count": self.evaluations.count,
            "market_queue_depth": self.buffer_depth,
            "market_queue_high_water": self.buffer_high_water,
            "market_queue_capacity": self.buffer_capacity,
            "queue_latency_us_p50": self.evaluations.queue_percentile(50, 100),
            "queue_latency_us_p99": self.evaluations.queue_percentile(99, 100),
            "queue_latency_us_max": self.evaluations.queue_maximum_us,
            "evaluation_duration_us_p50": self.evaluations.percentile(50, 100),
            "evaluation_duration_us_p99": self.evaluations.percentile(99, 100),
            "evaluation_duration_us_max": self.evaluations.maximum_us,
            "last_evaluation_at": self.evaluations.last_observed_at,
            "last_evaluated_sequence": self.evaluations.last_sequence,
            "execution_fence_open": self.execution_fence_open,
            "candidate_count": self.candidate_count,
            "ready": self.ready,
            "resnapshot_reason": self.resnapshot_reason,
            "faults": faults,
            "symbol_quotes": symbol_quotes,
            "strategy_audits": strategy_audits,
            "aggregate_audits": aggregate_audits,
        });
        EngineFrame {
            header: self.header,
            message: EngineMessage::EngineHealth(payload),
        }
    }
}

#[derive(Clone)]
struct ExecutionLatch {
    open: Arc<AtomicBool>,
    publication: Arc<StdMutex<()>>,
    cancellation: CancellationToken,
    root_fault: Arc<StdMutex<Option<ServerFault>>>,
}

impl ExecutionLatch {
    fn new() -> Self {
        Self {
            open: Arc::new(AtomicBool::new(true)),
            publication: Arc::new(StdMutex::new(())),
            cancellation: CancellationToken::new(),
            root_fault: Arc::new(StdMutex::new(None)),
        }
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::SeqCst)
    }

    fn fault(&self) -> Option<ServerFault> {
        *self
            .root_fault
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn close(&self) {
        let _publication = self
            .publication
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        self.open.store(false, Ordering::SeqCst);
        self.cancellation.cancel();
    }

    async fn trip(&self, runtime: &Arc<Mutex<Runtime>>, fault: ServerFault) {
        {
            let mut root = self
                .root_fault
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            if root.is_none() {
                *root = Some(fault);
            }
        }
        self.close();
        let mut state = runtime.lock().await;
        state.ready = false;
        state.ready_announced = false;
        state.record_fault(format!("{fault:?}"));
    }

    async fn shutdown(&self, runtime: &Arc<Mutex<Runtime>>) {
        self.close();
        let mut state = runtime.lock().await;
        state.ready = false;
        state.ready_announced = false;
    }

    fn publish_candidate(
        &self,
        outbound: &ControlOutbound,
        frame: EngineFrame,
    ) -> Result<bool, ServerFault> {
        let _publication = self
            .publication
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if !self.is_open() {
            return Ok(false);
        }
        outbound.publish_critical(frame)?;
        Ok(true)
    }
}

#[derive(Clone)]
struct ControlOutbound {
    critical: mpsc::Sender<EngineFrame>,
    health: watch::Sender<Option<EngineFrame>>,
    health_epoch: Arc<StdMutex<u64>>,
}

impl ControlOutbound {
    fn new(
        critical: mpsc::Sender<EngineFrame>,
        health: watch::Sender<Option<EngineFrame>>,
    ) -> Self {
        Self {
            critical,
            health,
            health_epoch: Arc::new(StdMutex::new(0)),
        }
    }

    fn capture_health_epoch(&self) -> u64 {
        *self
            .health_epoch
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn publish_critical(&self, frame: EngineFrame) -> Result<(), ServerFault> {
        let mut epoch = self
            .health_epoch
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        *epoch = epoch.wrapping_add(1);
        self.health.send_replace(None);
        emit(&self.critical, frame)
    }

    fn publish_health(&self, captured_epoch: u64, frame: EngineFrame) {
        let epoch = self
            .health_epoch
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if *epoch == captured_epoch {
            self.health.send_replace(Some(frame));
        }
    }
}

impl Runtime {
    #[cfg(test)]
    fn new() -> Self {
        Self::new_with_mode(EvaluationMode::MicroBatch)
    }

    fn new_with_mode(evaluation_mode: EvaluationMode) -> Self {
        Self {
            phase: ControlPhase::AwaitHello,
            frame_tracker: FrameTracker::default(),
            seen_message_ids: BTreeSet::new(),
            last_control_sent_at: None,
            engine_generation: None,
            strategy_group_id: None,
            config_version: None,
            state_version: None,
            engine: StrategyEngine::new(),
            plan_epoch: 0,
            gate_plan_epoch: 0,
            desired: BTreeSet::new(),
            subscribed: BTreeSet::new(),
            fresh: BTreeSet::new(),
            ready: false,
            ready_announced: false,
            seed_quotes: BTreeMap::new(),
            resnapshot: None,
            emitted_resnapshot_id: None,
            ws_generation: 0,
            last_control_frame_at: None,
            last_public_frame_at: None,
            last_public_receipt_at: None,
            candidate_count: 0,
            faults: VecDeque::new(),
            evaluation_mode,
            evaluations: EvaluationMetrics::default(),
        }
    }

    fn identity_matches(&self, header: &FrameHeader) -> bool {
        self.engine_generation.as_deref() == Some(header.engine_generation.as_str())
            && self.strategy_group_id == Some(header.strategy_group_id)
    }

    fn active(&self) -> bool {
        self.phase == ControlPhase::Running
            && self.ready
            && self.ready_announced
            && self.resnapshot.is_none()
            && self.gate_plan_epoch == self.plan_epoch
    }

    fn record_fault(&mut self, fault: String) {
        self.faults.retain(|known| known != &fault);
        if self.faults.len() >= MAX_FAULT_HISTORY {
            self.faults.pop_front();
        }
        self.faults.push_back(fault);
    }

    fn install_snapshot(
        &mut self,
        snapshot: StateSnapshot,
    ) -> Result<SubscriptionPlan, ServerFault> {
        if !self.identity_matches_snapshot(&snapshot) {
            return Err(ServerFault::ControlState);
        }
        if let Some(request) = &self.resnapshot
            && (snapshot.config_version < request.expected_config_version
                || snapshot.state_version < request.expected_state_version)
        {
            return Err(ServerFault::ControlState);
        }
        self.engine
            .install_snapshot(snapshot.clone())
            .map_err(|_| ServerFault::ControlState)?;
        self.config_version = Some(snapshot.config_version);
        self.state_version = Some(snapshot.state_version);
        self.desired = contracts(&snapshot.desired_contracts)?;
        self.fresh.clear();
        self.ready = false;
        self.ready_announced = false;
        self.seed_quotes.clear();
        self.resnapshot = None;
        self.emitted_resnapshot_id = None;
        self.phase = ControlPhase::Running;
        self.plan_epoch = self
            .plan_epoch
            .checked_add(1)
            .ok_or(ServerFault::ControlState)?;
        Ok(SubscriptionPlan {
            epoch: self.plan_epoch,
            desired: self.desired.clone(),
            reset_market: true,
        })
    }

    fn identity_matches_snapshot(&self, snapshot: &StateSnapshot) -> bool {
        self.engine_generation.as_deref() == Some(snapshot.engine_generation.as_str())
            && self.strategy_group_id == Some(snapshot.strategy_group_id)
    }

    fn replace_config(&mut self, snapshot: StateSnapshot) -> Result<SubscriptionPlan, ServerFault> {
        if self.resnapshot.is_some() || !self.identity_matches_snapshot(&snapshot) {
            return Err(ServerFault::ControlState);
        }
        match self.engine.replace_config(snapshot.clone()) {
            Ok(()) => {}
            Err(_) if self.engine.requires_resnapshot() => {
                self.capture_engine_resnapshot()?;
                return Err(ServerFault::ControlState);
            }
            Err(_) => return Err(ServerFault::ControlState),
        }
        self.config_version = Some(snapshot.config_version);
        self.state_version = Some(snapshot.state_version);
        self.desired = contracts(&snapshot.desired_contracts)?;
        self.fresh
            .retain(|contract| self.desired.contains(contract));
        self.ready = false;
        self.ready_announced = false;
        self.seed_quotes
            .retain(|contract, _| self.desired.contains(contract));
        self.plan_epoch = self
            .plan_epoch
            .checked_add(1)
            .ok_or(ServerFault::ControlState)?;
        Ok(SubscriptionPlan {
            epoch: self.plan_epoch,
            desired: self.desired.clone(),
            reset_market: false,
        })
    }

    fn fold_pending_replace_config(&mut self, snapshot: &StateSnapshot) -> Result<(), ServerFault> {
        if self.phase != ControlPhase::Running || !self.identity_matches_snapshot(snapshot) {
            return Err(ServerFault::ControlState);
        }
        snapshot.validate().map_err(|_| ServerFault::ControlState)?;
        let request = self.resnapshot.as_mut().ok_or(ServerFault::ControlState)?;
        request.expected_config_version =
            request.expected_config_version.max(snapshot.config_version);
        request.expected_state_version = request.expected_state_version.max(snapshot.state_version);
        request.validate().map_err(|_| ServerFault::ControlState)?;
        self.ready = false;
        self.ready_announced = false;
        Ok(())
    }

    fn capture_engine_resnapshot(&mut self) -> Result<bool, ServerFault> {
        let Some(request) = self.engine.resnapshot_request().cloned() else {
            return Ok(false);
        };
        request.validate().map_err(|_| ServerFault::ControlState)?;
        let changed =
            self.resnapshot.as_ref().map(|old| &old.request_id) != Some(&request.request_id);
        self.ready = false;
        self.ready_announced = false;
        self.resnapshot = Some(request);
        Ok(changed)
    }

    fn latch_public_resnapshot(&mut self) -> Result<Option<ResnapshotRequest>, ServerFault> {
        if self.phase != ControlPhase::Running || self.resnapshot.is_some() {
            self.ready = false;
            return Ok(None);
        }
        let generation = self
            .engine_generation
            .clone()
            .ok_or(ServerFault::ControlState)?;
        let group_id = self.strategy_group_id.ok_or(ServerFault::ControlState)?;
        let config_version = self.config_version.ok_or(ServerFault::ControlState)?;
        let state_version = self.state_version.ok_or(ServerFault::ControlState)?;
        let material = format!(
            "{generation}|{group_id}|{config_version}|{state_version}|{}",
            self.ws_generation
        );
        let request = ResnapshotRequest {
            request_id: format!("rs:ws:{:x}", sha2::Sha256::digest(material.as_bytes())),
            reason: "public_ws_reconnect".to_owned(),
            engine_generation: generation,
            strategy_group_id: group_id,
            expected_config_version: config_version,
            expected_state_version: state_version,
            aggregate: None,
            transition: None,
        };
        request.validate().map_err(|_| ServerFault::ControlState)?;
        self.ready = false;
        self.ready_announced = false;
        self.fresh.clear();
        self.seed_quotes.clear();
        self.resnapshot = Some(request.clone());
        Ok(Some(request))
    }

    fn latch_private_recovery(
        &mut self,
        required: RecoveryRequired,
    ) -> Result<ResnapshotRequest, ServerFault> {
        required.validate().map_err(protocol_fault)?;
        if self.phase != ControlPhase::Running
            || self.resnapshot.is_some()
            || self.engine_generation.as_deref() != Some(required.engine_generation.as_str())
            || self.strategy_group_id != Some(required.strategy_group_id)
            || self.config_version != Some(required.expected_config_version)
            || self.state_version != Some(required.expected_state_version)
        {
            return Err(ServerFault::ControlState);
        }
        let request = ResnapshotRequest {
            request_id: required.request_id,
            reason: required.reason,
            engine_generation: required.engine_generation,
            strategy_group_id: required.strategy_group_id,
            expected_config_version: required.expected_config_version,
            expected_state_version: required.expected_state_version,
            aggregate: None,
            transition: None,
        };
        request.validate().map_err(protocol_fault)?;
        self.ready = false;
        self.ready_announced = false;
        self.fresh.clear();
        self.seed_quotes.clear();
        self.resnapshot = Some(request.clone());
        Ok(request)
    }

    fn outbound(&self, message: EngineMessage) -> Result<EngineFrame, ServerFault> {
        Ok(EngineFrame {
            header: self.outbound_header()?,
            message,
        })
    }

    fn outbound_header(&self) -> Result<FrameHeader, ServerFault> {
        Ok(FrameHeader {
            protocol_version: PROTOCOL_VERSION,
            engine_generation: self
                .engine_generation
                .clone()
                .ok_or(ServerFault::ControlState)?,
            strategy_group_id: self.strategy_group_id.ok_or(ServerFault::ControlState)?,
            message_id: Uuid::new_v4().to_string(),
            sent_at: epoch_ms()?,
        })
    }

    fn ready_frame(&self) -> Result<EngineFrame, ServerFault> {
        self.outbound(EngineMessage::EngineReady(json!({
            "config_version": self.config_version.ok_or(ServerFault::ControlState)?,
            "state_version": self.state_version.ok_or(ServerFault::ControlState)?,
            "ws_generation": self.ws_generation,
            "desired_contracts": self.desired.iter().map(Contract::as_str).collect::<Vec<_>>(),
        })))
    }

    fn resnapshot_frame(
        &self,
        request: ResnapshotRequest,
    ) -> Result<Option<EngineFrame>, ServerFault> {
        if self.emitted_resnapshot_id.as_deref() == Some(request.request_id.as_str()) {
            return Ok(None);
        }
        self.outbound(EngineMessage::ResnapshotRequired(Box::new(request)))
            .map(Some)
    }

    fn publish_resnapshot(&mut self, outbound: &ControlOutbound) -> Result<bool, ServerFault> {
        let Some(request) = self.resnapshot.clone() else {
            return Ok(false);
        };
        let request_id = request.request_id.clone();
        let Some(frame) = self.resnapshot_frame(request)? else {
            return Ok(false);
        };
        outbound.publish_critical(frame)?;
        self.emitted_resnapshot_id = Some(request_id);
        Ok(true)
    }

    fn health_snapshot(&self, buffer: &MicroBatchBuffer) -> Result<HealthSnapshot, ServerFault> {
        Ok(HealthSnapshot {
            header: self.outbound_header()?,
            engine: self.engine.audit_snapshot(),
            subscriptions: self.subscribed.clone(),
            ws_generation: self.ws_generation,
            plan_epoch: self.plan_epoch,
            gate_plan_epoch: self.gate_plan_epoch,
            last_control_frame_at: self.last_control_frame_at,
            last_public_frame_at: self.last_public_frame_at,
            last_public_receipt_at: self.last_public_receipt_at,
            evaluations: self.evaluations.clone(),
            buffer_depth: buffer.depth(),
            buffer_high_water: buffer.high_water_mark(),
            buffer_capacity: buffer.capacity(),
            evaluation_mode: self.evaluation_mode,
            execution_fence_open: self.active(),
            candidate_count: self.candidate_count,
            ready: self.ready,
            resnapshot_reason: self
                .resnapshot
                .as_ref()
                .filter(|value| {
                    self.emitted_resnapshot_id.as_deref() == Some(value.request_id.as_str())
                })
                .map(|value| value.reason.clone()),
            faults: self.faults.clone(),
        })
    }

    #[cfg(test)]
    fn health_frame(&self, buffer: &MicroBatchBuffer) -> Result<EngineFrame, ServerFault> {
        Ok(self.health_snapshot(buffer)?.into_frame())
    }
}

use sha2::Digest;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyPayload {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CandidateRejectedPayload {
    candidate_id: String,
    intent_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DispatchPayload {
    candidate_id: String,
    intent_id: Option<String>,
    outcome: DispatchOutcome,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FillPayload {
    candidate_id: String,
    intent_id: String,
    #[serde(default)]
    outcome_identity: Option<String>,
    position_id: u64,
    position_version: u64,
    state_version: u64,
    terminal: bool,
    position: Option<PositionSnapshot>,
    cycles: Vec<SideCycleSnapshot>,
    cycle_trackers: Vec<CycleTrackerSnapshot>,
    virtual_batches: Vec<VirtualBatchSnapshot>,
    same_symbol_aggregate_groups: Vec<SameSymbolAggregateSnapshot>,
    same_symbol_allocations: Vec<SameSymbolAllocationSnapshot>,
    cross_symbol_aggregate_groups: Vec<CrossSymbolAggregateSnapshot>,
    cross_symbol_legs: Vec<CrossSymbolLegSnapshot>,
    cross_symbol_allocations: Vec<CrossSymbolAllocationSnapshot>,
    quantity_locks: Vec<QuantityLockSnapshot>,
    aggregate_dependencies: Vec<AggregateDependencySnapshot>,
    aggregate_transition: Option<crate::protocol::AggregateFillTransitionProof>,
}

impl FillPayload {
    fn acceptance(&self, request_message_id: &str) -> Result<Option<FillAccepted>, ServerFault> {
        let Some(outcome_identity) = &self.outcome_identity else {
            return Ok(None);
        };
        let accepted = FillAccepted {
            request_message_id: request_message_id.to_owned(),
            candidate_id: self.candidate_id.clone(),
            intent_id: self.intent_id.clone(),
            outcome_identity: outcome_identity.clone(),
            post_position_version: self.position_version,
            post_state_version: self.state_version,
        };
        accepted.validate().map_err(protocol_fault)?;
        Ok(Some(accepted))
    }

    fn into_update(self, engine_generation: String) -> FillUpdate {
        FillUpdate {
            engine_generation,
            candidate_id: self.candidate_id,
            intent_id: self.intent_id,
            position_id: self.position_id,
            position_version: self.position_version,
            state_version: self.state_version,
            terminal: self.terminal,
            position: self.position,
            cycles: self.cycles,
            cycle_trackers: self.cycle_trackers,
            virtual_batches: self.virtual_batches,
            same_symbol_aggregate_groups: self.same_symbol_aggregate_groups,
            same_symbol_allocations: self.same_symbol_allocations,
            cross_symbol_aggregate_groups: self.cross_symbol_aggregate_groups,
            cross_symbol_legs: self.cross_symbol_legs,
            cross_symbol_allocations: self.cross_symbol_allocations,
            quantity_locks: self.quantity_locks,
            aggregate_dependencies: self.aggregate_dependencies,
            aggregate_transition: self.aggregate_transition,
        }
    }
}

pub async fn run(config: ServerConfig) -> Result<(), ServerFault> {
    use tokio::signal::unix::{SignalKind, signal};

    // Register handlers before the socket is published so default SIGTERM can
    // never bypass the owned-path cleanup path after the daemon becomes visible.
    let mut terminate = signal(SignalKind::terminate()).map_err(|_| ServerFault::SocketIo)?;
    let mut interrupt = signal(SignalKind::interrupt()).map_err(|_| ServerFault::SocketIo)?;
    let shutdown = CancellationToken::new();
    let service =
        run_with_connector_and_shutdown(config, Arc::new(RealGateConnector), shutdown.clone());
    tokio::pin!(service);
    tokio::select! {
        result = &mut service => result,
        _ = terminate.recv() => {
            shutdown.cancel();
            service.await
        }
        _ = interrupt.recv() => {
            shutdown.cancel();
            service.await
        }
    }
}

pub async fn run_with_connector(
    config: ServerConfig,
    connector: Arc<dyn GateConnector>,
) -> Result<(), ServerFault> {
    run_with_connector_and_shutdown(config, connector, CancellationToken::new()).await
}

pub async fn run_with_connector_and_shutdown(
    config: ServerConfig,
    connector: Arc<dyn GateConnector>,
    shutdown: CancellationToken,
) -> Result<(), ServerFault> {
    validate_config(&config)?;
    let (listener, _lease) = bind_owned_listener_with_hook(&config.socket_path, |_, _| {})?;
    let control = tokio::select! {
        biased;
        _ = shutdown.cancelled() => return Ok(()),
        accepted = listener.accept() => accepted.map_err(|_| ServerFault::SocketIo)?.0,
    };
    drop(listener);
    supervise(control, config, connector, shutdown).await
}

fn validate_config(config: &ServerConfig) -> Result<(), ServerFault> {
    if config.market_buffer_capacity == 0
        || config.control_queue_capacity == 0
        || config.candidate_queue_capacity == 0
        || config.health_interval.is_zero()
        || config.ping_interval.is_zero()
        || config.ping_timeout <= config.ping_interval
    {
        return Err(ServerFault::InvalidConfig);
    }
    Ok(())
}

async fn supervise(
    control: UnixStream,
    config: ServerConfig,
    connector: Arc<dyn GateConnector>,
    shutdown: CancellationToken,
) -> Result<(), ServerFault> {
    let runtime = Arc::new(Mutex::new(Runtime::new_with_mode(config.evaluation_mode)));
    let latch = ExecutionLatch::new();
    let cancellation = latch.cancellation.clone();
    let buffer = Arc::new(MicroBatchBuffer::new(config.market_buffer_capacity));
    let (outbound_tx, outbound_rx) = mpsc::channel(config.candidate_queue_capacity);
    let (health_tx, health_rx) = watch::channel(None);
    let outbound = ControlOutbound::new(outbound_tx, health_tx);
    let outbound_guard = outbound.clone();
    let (control_tx, control_rx) = mpsc::channel(config.control_queue_capacity);
    let control_guard = control_tx.clone();
    let (plan_tx, plan_rx) = watch::channel(SubscriptionPlan {
        epoch: 0,
        desired: BTreeSet::new(),
        reset_market: false,
    });
    let plan_guard = plan_tx.clone();
    let (reader, writer) = tokio::io::split(control);
    let mut tasks = JoinSet::new();

    tasks.spawn(supervised_task(
        control_socket_reader(reader, control_tx, cancellation.clone()),
        Arc::clone(&runtime),
        latch.clone(),
    ));
    tasks.spawn(supervised_task(
        control_handler(
            control_rx,
            Arc::clone(&runtime),
            Arc::clone(&buffer),
            outbound.clone(),
            plan_tx,
            cancellation.clone(),
        ),
        Arc::clone(&runtime),
        latch.clone(),
    ));
    tasks.spawn(supervised_task(
        control_writer(writer, outbound_rx, health_rx, cancellation.clone()),
        Arc::clone(&runtime),
        latch.clone(),
    ));
    tasks.spawn(supervised_task(
        gate_loop(
            connector,
            plan_rx,
            Arc::clone(&runtime),
            Arc::clone(&buffer),
            outbound.clone(),
            config.ping_interval,
            config.ping_timeout,
            cancellation.clone(),
            latch.clone(),
        ),
        Arc::clone(&runtime),
        latch.clone(),
    ));
    match config.evaluation_mode {
        EvaluationMode::MicroBatch => tasks.spawn(supervised_task(
            batch_loop(
                Arc::clone(&runtime),
                Arc::clone(&buffer),
                outbound.clone(),
                cancellation.clone(),
                latch.clone(),
            ),
            Arc::clone(&runtime),
            latch.clone(),
        )),
        EvaluationMode::EventDriven => tasks.spawn(supervised_task(
            event_loop(
                Arc::clone(&runtime),
                Arc::clone(&buffer),
                outbound.clone(),
                cancellation.clone(),
                latch.clone(),
            ),
            Arc::clone(&runtime),
            latch.clone(),
        )),
    };
    tasks.spawn(supervised_task(
        health_loop(
            Arc::clone(&runtime),
            buffer,
            outbound,
            config.health_interval,
            cancellation.clone(),
        ),
        Arc::clone(&runtime),
        latch.clone(),
    ));

    let joined = tokio::select! {
        biased;
        _ = shutdown.cancelled() => {
            latch.shutdown(&runtime).await;
            None
        }
        joined = tasks.join_next() => Some(joined),
    };
    if joined.is_none() {
        drop(control_guard);
        drop(outbound_guard);
        drop(plan_guard);
        let drain = async { while tasks.join_next().await.is_some() {} };
        let _ = tokio::time::timeout(Duration::from_secs(2), drain).await;
        return Ok(());
    }
    let joined = joined.flatten();
    drop(control_guard);
    drop(outbound_guard);
    drop(plan_guard);
    let fallback = match joined {
        Some(Ok(Err(error))) => error,
        Some(Ok(Ok(()))) => ServerFault::TaskStopped,
        Some(Err(_)) => ServerFault::TaskPanicked,
        None => ServerFault::TaskStopped,
    };
    if latch.is_open() {
        latch.trip(&runtime, fallback).await;
    }
    let fault = latch.fault().unwrap_or(fallback);
    let drain = async { while tasks.join_next().await.is_some() {} };
    let _ = tokio::time::timeout(Duration::from_secs(2), drain).await;
    Err(fault)
}

async fn supervised_task<F>(
    future: F,
    runtime: Arc<Mutex<Runtime>>,
    latch: ExecutionLatch,
) -> Result<(), ServerFault>
where
    F: Future<Output = Result<(), ServerFault>> + Send,
{
    let outcome = AssertUnwindSafe(future).catch_unwind().await;
    match outcome {
        Ok(Ok(())) if !latch.is_open() => Ok(()),
        Ok(Ok(())) => {
            latch.trip(&runtime, ServerFault::TaskStopped).await;
            Err(ServerFault::TaskStopped)
        }
        Ok(Err(error)) => {
            latch.trip(&runtime, error).await;
            Err(error)
        }
        Err(_) => {
            latch.trip(&runtime, ServerFault::TaskPanicked).await;
            Err(ServerFault::TaskPanicked)
        }
    }
}

async fn control_socket_reader(
    mut reader: ReadHalf<UnixStream>,
    inbound: mpsc::Sender<Vec<u8>>,
    cancellation: CancellationToken,
) -> Result<(), ServerFault> {
    loop {
        let body = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Ok(()),
            body = read_control_body(&mut reader) => body?,
        };
        inbound.try_send(body).map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => ServerFault::ControlQueueOverflow,
            mpsc::error::TrySendError::Closed(_) => ServerFault::TaskStopped,
        })?;
    }
}

async fn control_handler(
    mut inbound: mpsc::Receiver<Vec<u8>>,
    runtime: Arc<Mutex<Runtime>>,
    buffer: Arc<MicroBatchBuffer>,
    outbound: ControlOutbound,
    plan_tx: watch::Sender<SubscriptionPlan>,
    cancellation: CancellationToken,
) -> Result<(), ServerFault> {
    loop {
        let body = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Ok(()),
            body = inbound.recv() => body.ok_or(ServerFault::TaskStopped)?,
        };
        strict_top_level_client_frame(&body)?;
        let frame: ClientFrame = decode_frame(&body).map_err(protocol_fault)?;
        let mut next_plan = None;
        {
            let mut state = runtime.lock().await;
            let mut next_frame_tracker = state.frame_tracker.clone();
            let mut commit_frame_tracker = true;
            if !state
                .seen_message_ids
                .insert(frame.header.message_id.clone())
            {
                state.ready = false;
                return Err(ServerFault::DuplicateControlFrame);
            }
            if state.seen_message_ids.len() > 1_000_000 {
                state.ready = false;
                return Err(ServerFault::ControlProtocol);
            }
            if state
                .last_control_sent_at
                .is_some_and(|sent_at| frame.header.sent_at < sent_at)
            {
                state.ready = false;
                return Err(ServerFault::ControlProtocol);
            }
            next_frame_tracker.observe(&frame).map_err(protocol_fault)?;
            state.last_control_sent_at = Some(frame.header.sent_at);
            state.last_control_frame_at = Some(epoch_ms()?);
            match frame.message {
                ClientMessage::Hello(payload) => {
                    if state.phase != ControlPhase::AwaitHello {
                        state.ready = false;
                        return Err(ServerFault::UnexpectedControl);
                    }
                    let _: EmptyPayload = strict_payload(payload)?;
                    state.engine_generation = Some(frame.header.engine_generation);
                    state.strategy_group_id = Some(frame.header.strategy_group_id);
                    state.phase = ControlPhase::AwaitSnapshot;
                }
                ClientMessage::StateSnapshot(snapshot) => {
                    if state.phase != ControlPhase::AwaitSnapshot && state.resnapshot.is_none() {
                        state.ready = false;
                        return Err(ServerFault::UnexpectedControl);
                    }
                    if !state.identity_matches(&frame.header) {
                        state.ready = false;
                        return Err(ServerFault::ControlProtocol);
                    }
                    let plan = state.install_snapshot(*snapshot)?;
                    // The runtime lock is the execution fence: batch processing and
                    // Gate ingestion acquire it before touching the market buffer.
                    // Clearing here makes pre-snapshot market state impossible to
                    // process against the newly installed authoritative state.
                    buffer.reset_generation().map_err(market_fault)?;
                    next_plan = Some(plan);
                }
                ClientMessage::ReplaceConfig(payload) => {
                    require_running_header_identity(&mut state, &frame.header)?;
                    let snapshot: StateSnapshot = strict_payload(payload)?;
                    if state.resnapshot.is_some() {
                        state.fold_pending_replace_config(&snapshot)?;
                        // The replacement contributes only a recovery floor;
                        // the following full snapshot remains authoritative.
                        commit_frame_tracker = false;
                    } else {
                        match state.replace_config(snapshot) {
                            Ok(plan) => next_plan = Some(plan),
                            Err(error) => {
                                if !state.publish_resnapshot(&outbound)? {
                                    return Err(error);
                                }
                                commit_frame_tracker = false;
                            }
                        }
                    }
                    if next_plan.is_some() {
                        buffer.clear_active().map_err(market_fault)?;
                    }
                }
                ClientMessage::ApplyFill(payload) => {
                    require_running_identity(&mut state, &frame.header)?;
                    let payload = strict_payload::<FillPayload>(payload)?;
                    let accepted = payload.acceptance(&frame.header.message_id)?;
                    let update = payload.into_update(frame.header.engine_generation.clone());
                    let fill_applied =
                        apply_engine_update(&mut state, |engine| engine.apply_fill(update))?;
                    capture_and_publish_resnapshot(&mut state, &outbound)?;
                    commit_frame_tracker = fill_applied && state.resnapshot.is_none();
                    if commit_frame_tracker && let Some(accepted) = accepted {
                        let accepted_frame =
                            state.outbound(EngineMessage::FillAccepted(accepted))?;
                        outbound.publish_critical(accepted_frame)?;
                    }
                }
                ClientMessage::CandidatePrepared(prepared) => {
                    require_running_identity(&mut state, &frame.header)?;
                    let accepted = CandidatePreparedAccepted {
                        request_message_id: frame.header.message_id.clone(),
                        candidate_id: prepared.candidate_id.clone(),
                        trigger_identity: prepared.trigger_identity.clone(),
                        intent_id: prepared.intent_id.clone(),
                        aggregate_allocations: prepared.aggregate_allocations.clone(),
                    };
                    accepted.validate().map_err(protocol_fault)?;
                    apply_engine_update(&mut state, |engine| {
                        engine.apply_candidate_prepared(&frame.header.engine_generation, prepared)
                    })?;
                    capture_and_publish_resnapshot(&mut state, &outbound)?;
                    commit_frame_tracker = state.resnapshot.is_none();
                    if commit_frame_tracker {
                        let accepted_frame =
                            state.outbound(EngineMessage::CandidatePreparedAccepted(accepted))?;
                        outbound.publish_critical(accepted_frame)?;
                    }
                }
                ClientMessage::CandidateRejected(payload) => {
                    require_running_identity(&mut state, &frame.header)?;
                    let rejected: CandidateRejectedPayload = strict_payload(payload)?;
                    let update = DispatchUpdate {
                        engine_generation: frame.header.engine_generation,
                        candidate_id: rejected.candidate_id,
                        intent_id: rejected.intent_id,
                        outcome: DispatchOutcome::Rejected,
                    };
                    apply_engine_update(&mut state, |engine| engine.apply_dispatch_result(update))?;
                    capture_and_publish_resnapshot(&mut state, &outbound)?;
                    commit_frame_tracker = state.resnapshot.is_none();
                }
                ClientMessage::OrderDispatchResult(payload) => {
                    require_running_identity(&mut state, &frame.header)?;
                    let result: DispatchPayload = strict_payload(payload)?;
                    if result.outcome == DispatchOutcome::Rejected {
                        state.ready = false;
                        return Err(ServerFault::ControlProtocol);
                    }
                    let update = DispatchUpdate {
                        engine_generation: frame.header.engine_generation,
                        candidate_id: result.candidate_id,
                        intent_id: result.intent_id,
                        outcome: result.outcome,
                    };
                    apply_engine_update(&mut state, |engine| engine.apply_dispatch_result(update))?;
                    capture_and_publish_resnapshot(&mut state, &outbound)?;
                    commit_frame_tracker = state.resnapshot.is_none();
                }
                ClientMessage::RecoveryRequired(required) => {
                    require_running_identity(&mut state, &frame.header)?;
                    state.latch_private_recovery(required)?;
                    state.publish_resnapshot(&outbound)?;
                    commit_frame_tracker = false;
                }
            }
            if commit_frame_tracker {
                state.frame_tracker = next_frame_tracker;
            }
        }
        if let Some(plan) = next_plan {
            plan_tx.send_replace(plan);
        }
    }
}

fn require_running_identity(state: &mut Runtime, header: &FrameHeader) -> Result<(), ServerFault> {
    require_running_header_identity(state, header)?;
    if state.resnapshot.is_some() {
        state.ready = false;
        return Err(ServerFault::UnexpectedControl);
    }
    Ok(())
}

fn require_running_header_identity(
    state: &mut Runtime,
    header: &FrameHeader,
) -> Result<(), ServerFault> {
    if state.phase != ControlPhase::Running || !state.identity_matches(header) {
        state.ready = false;
        return Err(ServerFault::UnexpectedControl);
    }
    Ok(())
}

fn apply_engine_update(
    state: &mut Runtime,
    update: impl FnOnce(&mut StrategyEngine) -> Result<(), EngineFault>,
) -> Result<bool, ServerFault> {
    match update(&mut state.engine) {
        Ok(()) => Ok(true),
        Err(_) if state.engine.requires_resnapshot() => {
            state.capture_engine_resnapshot()?;
            Ok(false)
        }
        Err(_) => {
            state.ready = false;
            Err(ServerFault::ControlState)
        }
    }
}

fn capture_and_publish_resnapshot(
    state: &mut Runtime,
    outbound: &ControlOutbound,
) -> Result<(), ServerFault> {
    state.capture_engine_resnapshot()?;
    state.publish_resnapshot(outbound)?;
    Ok(())
}

async fn control_writer(
    mut writer: WriteHalf<UnixStream>,
    mut outbound: mpsc::Receiver<EngineFrame>,
    mut health: watch::Receiver<Option<EngineFrame>>,
    cancellation: CancellationToken,
) -> Result<(), ServerFault> {
    loop {
        let frame = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Ok(()),
            frame = outbound.recv() => frame.ok_or(ServerFault::TaskStopped)?,
            changed = health.changed() => {
                changed.map_err(|_| ServerFault::TaskStopped)?;
                let Some(frame) = health.borrow_and_update().clone() else {
                    continue;
                };
                frame
            }
        };
        let encoded = encode_frame(&frame).map_err(protocol_fault)?;
        tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            result = writer.write_all(&encoded) => result.map_err(|_| ServerFault::ControlDisconnected)?,
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn gate_loop(
    connector: Arc<dyn GateConnector>,
    mut plan_rx: watch::Receiver<SubscriptionPlan>,
    runtime: Arc<Mutex<Runtime>>,
    buffer: Arc<MicroBatchBuffer>,
    outbound: ControlOutbound,
    ping_interval: Duration,
    ping_timeout: Duration,
    cancellation: CancellationToken,
    latch: ExecutionLatch,
) -> Result<(), ServerFault> {
    let mut required_plan_epoch = 0_u64;
    loop {
        while plan_rx.borrow().epoch < required_plan_epoch {
            tokio::select! {
                _ = cancellation.cancelled() => return Ok(()),
                changed = plan_rx.changed() => changed.map_err(|_| ServerFault::TaskStopped)?,
            }
        }
        let mut connection = loop {
            let result = tokio::select! {
                _ = cancellation.cancelled() => return Ok(()),
                result = connector.connect() => result,
            };
            match result {
                Ok(connection) => break connection,
                Err(ServerFault::GateDisconnected) => {
                    tokio::select! {
                        _ = cancellation.cancelled() => return Ok(()),
                        _ = tokio::time::sleep(Duration::from_millis(250)) => {}
                    }
                }
                Err(error) => return Err(error),
            }
        };
        let mut gate = GatePublicStream::new();
        {
            let mut state = runtime.lock().await;
            state.ws_generation = state
                .ws_generation
                .checked_add(1)
                .ok_or(ServerFault::ControlState)?;
            state.subscribed.clear();
            state.ready = false;
            state.ready_announced = false;
        }
        let current_plan = plan_rx.borrow().clone();
        activate_plan(&runtime, &buffer, &current_plan).await?;
        let initial_sync =
            sync_subscriptions(&mut *connection, &mut gate, &current_plan.desired).await;
        let reconnect = match initial_sync {
            Err(ServerFault::GateDisconnected) => true,
            Err(error) => return Err(error),
            Ok(()) => {
                update_subscriptions_and_ready(&runtime, &gate, &outbound, &latch).await?;
                let mut ping = tokio::time::interval(ping_interval);
                ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                ping.tick().await;
                let mut awaiting_pong: Option<Instant> = None;
                loop {
                    tokio::select! {
                        _ = cancellation.cancelled() => return Ok(()),
                        changed = plan_rx.changed() => {
                            changed.map_err(|_| ServerFault::TaskStopped)?;
                            let latest = plan_rx.borrow().clone();
                            activate_plan(&runtime, &buffer, &latest).await?;
                            match sync_subscriptions(&mut *connection, &mut gate, &latest.desired).await {
                                Ok(()) => {}
                                Err(ServerFault::GateDisconnected) => break true,
                                Err(error) => return Err(error),
                            }
                            update_subscriptions_and_ready(&runtime, &gate, &outbound, &latch).await?;
                        }
                        _ = ping.tick() => {
                            if let Some(sent) = awaiting_pong {
                                if sent.elapsed() >= ping_timeout {
                                    break true;
                                }
                                continue;
                            }
                            let payload = epoch_ms()?.to_be_bytes().to_vec();
                            match connection.send(GateTransportMessage::Ping(payload)).await {
                                Ok(()) => awaiting_pong = Some(Instant::now()),
                                Err(ServerFault::GateDisconnected) => break true,
                                Err(error) => return Err(error),
                            }
                        }
                        incoming = connection.receive() => {
                            let incoming = match incoming {
                                Ok(message) => message,
                                Err(ServerFault::GateDisconnected) => break true,
                                Err(error) => return Err(error),
                            };
                            let received_at = epoch_ms()?;
                            {
                                let mut state = runtime.lock().await;
                                state.last_public_frame_at = Some(received_at);
                                state.last_public_receipt_at = Some(received_at);
                            }
                            match incoming {
                                GateTransportMessage::Closed => break true,
                                GateTransportMessage::Ping(payload) => {
                                    gate.observe_socket_control(SocketControl::Ping(payload.clone()), Instant::now());
                                    match connection.send(GateTransportMessage::Pong(payload)).await {
                                        Ok(()) => {}
                                        Err(ServerFault::GateDisconnected) => break true,
                                        Err(error) => return Err(error),
                                    }
                                }
                                GateTransportMessage::Pong(payload) => {
                                    gate.observe_socket_control(SocketControl::Pong(payload), Instant::now());
                                    awaiting_pong = None;
                                }
                                GateTransportMessage::Text(raw) => {
                                    let decoded = match gate.decode_text(&raw, received_at) {
                                        Ok(decoded) => decoded,
                                        Err(error) => return Err(gate_fault(error)),
                                    };
                                    match decoded {
                                        GateInbound::ReconnectRequired => break true,
                                        GateInbound::ApplicationPong => awaiting_pong = None,
                                        GateInbound::SubscriptionAcknowledged(_action) => {
                                            let latest = plan_rx.borrow().desired.clone();
                                            match gate.replace_contracts(latest) {
                                                Ok(requests) => {
                                                    match send_requests(&mut *connection, requests).await {
                                                        Ok(()) => {}
                                                        Err(ServerFault::GateDisconnected) => break true,
                                                        Err(error) => return Err(error),
                                                    }
                                                }
                                                Err(GateFault::SubscriptionsPending) => {}
                                                Err(error) => return Err(gate_fault(error)),
                                            }
                                            update_subscriptions_and_ready(&runtime, &gate, &outbound, &latch).await?;
                                        }
                                GateInbound::Bbo(event) => {
                                    let contract = event.contract.clone();
                                    {
                                        let mut state = runtime.lock().await;
                                        if state.gate_plan_epoch == state.plan_epoch
                                            && state.desired.contains(&contract)
                                        {
                                            if state.active() {
                                                buffer.push(event).map_err(market_fault)?;
                                            } else {
                                                state.seed_quotes.insert(contract.clone(), event);
                                            }
                                            state.fresh.insert(contract);
                                        }
                                            }
                                    update_subscriptions_and_ready(&runtime, &gate, &outbound, &latch).await?;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        };
        if reconnect {
            let next_epoch = {
                let mut state = runtime.lock().await;
                state.record_fault("PUBLIC_WS_RECONNECT".to_owned());
                state.latch_public_resnapshot()?;
                state.publish_resnapshot(&outbound)?;
                state.plan_epoch.saturating_add(1)
            };
            required_plan_epoch = next_epoch;
        }
    }
}

async fn sync_subscriptions(
    connection: &mut dyn GateConnection,
    gate: &mut GatePublicStream,
    desired: &BTreeSet<Contract>,
) -> Result<(), ServerFault> {
    match gate.replace_contracts(desired.clone()) {
        Ok(requests) => send_requests(connection, requests).await,
        Err(GateFault::SubscriptionsPending) => Ok(()),
        Err(error) => Err(gate_fault(error)),
    }
}

async fn activate_plan(
    runtime: &Arc<Mutex<Runtime>>,
    buffer: &Arc<MicroBatchBuffer>,
    plan: &SubscriptionPlan,
) -> Result<(), ServerFault> {
    let mut state = runtime.lock().await;
    if plan.epoch < state.gate_plan_epoch {
        return Err(ServerFault::ControlState);
    }
    if plan.reset_market {
        buffer.reset_generation().map_err(market_fault)?;
        state.fresh.clear();
        state.seed_quotes.clear();
    }
    state.gate_plan_epoch = plan.epoch;
    Ok(())
}

async fn send_requests(
    connection: &mut dyn GateConnection,
    requests: Vec<String>,
) -> Result<(), ServerFault> {
    for request in requests {
        connection.send(GateTransportMessage::Text(request)).await?;
    }
    Ok(())
}

async fn update_subscriptions_and_ready(
    runtime: &Arc<Mutex<Runtime>>,
    gate: &GatePublicStream,
    outbound: &ControlOutbound,
    latch: &ExecutionLatch,
) -> Result<(), ServerFault> {
    {
        let mut state = runtime.lock().await;
        state.subscribed = gate.subscribed_contracts().clone();
        let can_ready = latch.is_open()
            && state.phase == ControlPhase::Running
            && state.resnapshot.is_none()
            && state.gate_plan_epoch == state.plan_epoch
            && state.subscribed == state.desired
            && state.desired.is_subset(&state.fresh);
        if can_ready && !state.ready_announced {
            let mut quotes = state
                .seed_quotes
                .iter()
                .filter(|(contract, _)| state.desired.contains(*contract))
                .map(|(_, event)| event.clone())
                .collect::<Vec<_>>();
            quotes.sort_by_key(|event| event.receive_sequence);
            state
                .engine
                .seed_quotes(quotes)
                .map_err(|_| ServerFault::ControlState)?;
            let frame = state.ready_frame()?;
            outbound.publish_critical(frame)?;
            state.ready = true;
            state.ready_announced = true;
            state.seed_quotes.clear();
        }
    }
    Ok(())
}

async fn batch_loop(
    runtime: Arc<Mutex<Runtime>>,
    buffer: Arc<MicroBatchBuffer>,
    outbound: ControlOutbound,
    cancellation: CancellationToken,
    latch: ExecutionLatch,
) -> Result<(), ServerFault> {
    let mut interval = tokio::time::interval(MICRO_BATCH_PERIOD);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            _ = interval.tick() => {
                let started = Instant::now();
                {
                    let mut state = runtime.lock().await;
                    if !latch.is_open() || !state.active() {
                        continue;
                    }
                    let batch = buffer.take_batch().map_err(market_fault)?;
                    if batch.is_empty() {
                        continue;
                    }
                    let event_count = batch.len();
                    let sequence = batch.last().map(|event| event.receive_sequence);
                    let candidates = match state.engine.process_batch(batch) {
                        Ok(produced) => produced,
                        Err(_) if state.engine.requires_resnapshot() => {
                            capture_and_publish_resnapshot(&mut state, &outbound)?;
                            Vec::new()
                        }
                        Err(_) => {
                            state.ready = false;
                            return Err(ServerFault::ControlState);
                        }
                    };
                    finish_batch(
                        &mut state,
                        &latch,
                        &outbound,
                        candidates,
                        EvaluationObservation {
                            event_count,
                            queue_latency: Duration::ZERO,
                            sequence,
                            elapsed: started.elapsed(),
                        },
                    )?;
                }
            }
        }
    }
}

async fn event_loop(
    runtime: Arc<Mutex<Runtime>>,
    buffer: Arc<MicroBatchBuffer>,
    outbound: ControlOutbound,
    cancellation: CancellationToken,
    latch: ExecutionLatch,
) -> Result<(), ServerFault> {
    loop {
        let queued = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Ok(()),
            queued = buffer.next_event() => queued.map_err(market_fault)?,
        };
        evaluate_queued_event(&runtime, &buffer, &outbound, &latch, queued).await?;
    }
}

async fn evaluate_queued_event(
    runtime: &Arc<Mutex<Runtime>>,
    buffer: &MicroBatchBuffer,
    outbound: &ControlOutbound,
    latch: &ExecutionLatch,
    queued: QueuedBbo,
) -> Result<(), ServerFault> {
    let mut state = runtime.lock().await;
    if !latch.is_open() || !state.active() || !buffer.is_current_generation(queued.generation) {
        return Ok(());
    }
    let queue_latency = queued.queued_for();
    let started = Instant::now();
    let sequence = queued.event.receive_sequence;
    let candidates = match state.engine.process_batch(vec![queued.event]) {
        Ok(produced) => produced,
        Err(_) if state.engine.requires_resnapshot() => {
            capture_and_publish_resnapshot(&mut state, outbound)?;
            Vec::new()
        }
        Err(_) => {
            state.ready = false;
            return Err(ServerFault::ControlState);
        }
    };
    finish_batch(
        &mut state,
        latch,
        outbound,
        candidates,
        EvaluationObservation {
            event_count: 1,
            queue_latency,
            sequence: Some(sequence),
            elapsed: started.elapsed(),
        },
    )
}

struct EvaluationObservation {
    event_count: usize,
    queue_latency: Duration,
    sequence: Option<u64>,
    elapsed: Duration,
}

fn finish_batch(
    state: &mut Runtime,
    latch: &ExecutionLatch,
    outbound: &ControlOutbound,
    candidates: Vec<OrderCandidate>,
    observation: EvaluationObservation,
) -> Result<(), ServerFault> {
    if let Err(error) = state.evaluations.observe(
        observation.event_count,
        observation.queue_latency,
        observation.elapsed,
        observation.sequence,
        epoch_ms()?,
    ) {
        state.ready = false;
        state.ready_announced = false;
        state.record_fault("BATCH_OVERRUN".to_owned());
        return Err(error);
    }
    for candidate in candidates {
        if !latch.is_open() || !state.active() || state.gate_plan_epoch != state.plan_epoch {
            break;
        }
        let frame = state.outbound(EngineMessage::OrderCandidate(Box::new(candidate)))?;
        if !latch.publish_candidate(outbound, frame)? {
            break;
        }
        state.candidate_count = state.candidate_count.saturating_add(1);
    }
    Ok(())
}

async fn health_loop(
    runtime: Arc<Mutex<Runtime>>,
    buffer: Arc<MicroBatchBuffer>,
    outbound: ControlOutbound,
    period: Duration,
    cancellation: CancellationToken,
) -> Result<(), ServerFault> {
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interval.tick().await;
    loop {
        tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            _ = interval.tick() => {
                let (snapshot, health_epoch) = {
                    let state = runtime.lock().await;
                    if state.phase != ControlPhase::Running {
                        continue;
                    }
                    (
                        state.health_snapshot(&buffer),
                        outbound.capture_health_epoch(),
                    )
                };
                match snapshot {
                    Ok(snapshot) => outbound.publish_health(health_epoch, snapshot.into_frame()),
                    Err(error) => {
                        let mut state = runtime.lock().await;
                        state.record_fault(format!("HEALTH_SNAPSHOT_FAILED:{error:?}"));
                    }
                }
            }
        }
    }
}

fn emit(sender: &mpsc::Sender<EngineFrame>, frame: EngineFrame) -> Result<(), ServerFault> {
    sender.try_send(frame).map_err(|error| match error {
        mpsc::error::TrySendError::Full(_) => ServerFault::CandidateQueueOverflow,
        mpsc::error::TrySendError::Closed(_) => ServerFault::ControlDisconnected,
    })
}

async fn read_control_body(reader: &mut ReadHalf<UnixStream>) -> Result<Vec<u8>, ServerFault> {
    let mut prefix = [0_u8; 4];
    let first = reader
        .read(&mut prefix)
        .await
        .map_err(|_| ServerFault::ControlDisconnected)?;
    if first == 0 {
        return Err(ServerFault::ControlDisconnected);
    }
    if first < prefix.len() {
        reader
            .read_exact(&mut prefix[first..])
            .await
            .map_err(|_| ServerFault::ControlDisconnected)?;
    }
    let length = u32::from_be_bytes(prefix) as usize;
    if length == 0 || length > MAX_CONTROL_FRAME_BYTES {
        return Err(ServerFault::ControlProtocol);
    }
    let mut body = vec![0; length];
    reader
        .read_exact(&mut body)
        .await
        .map_err(|_| ServerFault::ControlDisconnected)?;
    Ok(body)
}

fn strict_top_level_client_frame(body: &[u8]) -> Result<(), ServerFault> {
    let value: Value = serde_json::from_slice(body).map_err(|_| ServerFault::ControlProtocol)?;
    let object = value.as_object().ok_or(ServerFault::ControlProtocol)?;
    let expected = [
        "protocol_version",
        "engine_generation",
        "strategy_group_id",
        "message_id",
        "sent_at",
        "type",
        "payload",
    ]
    .into_iter()
    .collect::<BTreeSet<_>>();
    let actual = object.keys().map(String::as_str).collect::<BTreeSet<_>>();
    if actual != expected {
        return Err(ServerFault::ControlProtocol);
    }
    Ok(())
}

fn strict_payload<T: DeserializeOwned>(payload: Value) -> Result<T, ServerFault> {
    serde_json::from_value(payload).map_err(|_| ServerFault::ControlProtocol)
}

fn contracts(values: &[String]) -> Result<BTreeSet<Contract>, ServerFault> {
    values
        .iter()
        .map(|value| Contract::parse(value).map_err(|_| ServerFault::ControlState))
        .collect()
}

fn epoch_ms() -> Result<u64, ServerFault> {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ServerFault::Clock)?
        .as_millis();
    u64::try_from(millis).map_err(|_| ServerFault::Clock)
}

fn protocol_fault(_: ProtocolError) -> ServerFault {
    ServerFault::ControlProtocol
}

fn gate_fault(error: GateFault) -> ServerFault {
    match error {
        GateFault::SubscriptionRejected
        | GateFault::UnexpectedAcknowledgement
        | GateFault::SubscriptionNotAcknowledged
        | GateFault::SubscriptionsPending => ServerFault::GateSubscription,
        GateFault::Protocol
        | GateFault::Clock
        | GateFault::ExchangeTimeRollback
        | GateFault::ReceiveSequenceOverflow => ServerFault::GateProtocol,
    }
}

fn market_fault(error: MarketFault) -> ServerFault {
    match error {
        MarketFault::BufferOverflow => ServerFault::MarketBufferOverflow,
        MarketFault::GenerationOverflow => ServerFault::ControlState,
        MarketFault::ReceiveSequenceOutOfOrder => ServerFault::MarketSequence,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SocketIdentity {
    device: u64,
    inode: u64,
}

struct SocketLease {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl SocketLease {
    fn from_identity(path: &Path, device: u64, inode: u64) -> Self {
        Self {
            path: path.to_owned(),
            device,
            inode,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PublicationStage {
    AfterBind,
    AfterTempProof,
    AfterPublish,
    BeforeFinalIdentityRecheck,
}

impl Drop for SocketLease {
    fn drop(&mut self) {
        let Ok(metadata) = fs::symlink_metadata(&self.path) else {
            return;
        };
        if metadata.file_type().is_socket()
            && metadata.dev() == self.device
            && metadata.ino() == self.inode
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn bind_owned_listener_with_hook<F>(
    final_path: &Path,
    publication_hook: F,
) -> Result<(UnixListener, SocketLease), ServerFault>
where
    F: FnMut(PublicationStage, &Path),
{
    // SAFETY: geteuid has no preconditions and does not mutate process state.
    let effective_uid = unsafe { libc::geteuid() };
    bind_owned_listener_for_uid_with_hook(final_path, effective_uid, publication_hook)
}

fn bind_owned_listener_for_uid_with_hook<F>(
    final_path: &Path,
    effective_uid: u32,
    mut publication_hook: F,
) -> Result<(UnixListener, SocketLease), ServerFault>
where
    F: FnMut(PublicationStage, &Path),
{
    let parent = final_path.parent().ok_or(ServerFault::InvalidConfig)?;
    if parent.as_os_str().is_empty() || final_path.file_name().is_none() {
        return Err(ServerFault::InvalidConfig);
    }
    match fs::symlink_metadata(parent) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            fs::create_dir_all(parent).map_err(|_| ServerFault::SocketIo)?;
            fs::set_permissions(parent, fs::Permissions::from_mode(0o700))
                .map_err(|_| ServerFault::SocketIo)?;
        }
        Err(_) => return Err(ServerFault::SocketIo),
    }
    let parent_metadata = fs::symlink_metadata(parent).map_err(|_| ServerFault::SocketIo)?;
    if !parent_metadata.file_type().is_dir()
        || parent_metadata.uid() != effective_uid
        || parent_metadata.mode() & 0o022 != 0
    {
        return Err(ServerFault::SocketIo);
    }
    match fs::symlink_metadata(final_path) {
        Ok(_) => return Err(ServerFault::SocketInUse),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return Err(ServerFault::SocketIo),
    }

    let temp_path = parent.join(format!(".me-{}", Uuid::new_v4().simple()));
    let listener = UnixListener::bind(&temp_path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::AddrInUse {
            ServerFault::SocketInUse
        } else {
            ServerFault::SocketIo
        }
    })?;
    fs::set_permissions(&temp_path, fs::Permissions::from_mode(0o660))
        .map_err(|_| ServerFault::SocketIo)?;
    publication_hook(PublicationStage::AfterBind, &temp_path);
    let listener_identity = listener_identity(&listener, &temp_path)?;
    let temp_identity = path_socket_identity(&temp_path)?;
    prove_listener_path(&listener, &temp_path, listener_identity)?;
    publication_hook(PublicationStage::AfterTempProof, &temp_path);
    if path_socket_identity(&temp_path)? != temp_identity {
        return Err(ServerFault::SocketIo);
    }
    let temp_lease =
        SocketLease::from_identity(&temp_path, temp_identity.device, temp_identity.inode);
    if let Err(error) = publish_socket_no_replace(&temp_path, final_path) {
        return Err(if error.kind() == std::io::ErrorKind::AlreadyExists {
            ServerFault::SocketInUse
        } else {
            ServerFault::SocketIo
        });
    }
    publication_hook(PublicationStage::AfterPublish, final_path);
    let published_identity = path_socket_identity(final_path)?;
    if published_identity != temp_identity {
        return Err(ServerFault::SocketIo);
    }
    let final_lease = SocketLease::from_identity(
        final_path,
        published_identity.device,
        published_identity.inode,
    );
    publication_hook(PublicationStage::BeforeFinalIdentityRecheck, final_path);
    if path_socket_identity(final_path)? != published_identity {
        return Err(ServerFault::SocketIo);
    }
    drop(temp_lease);
    Ok((listener, final_lease))
}

fn listener_identity(
    listener: &UnixListener,
    expected_path: &Path,
) -> Result<SocketIdentity, ServerFault> {
    let mut identity = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: the listener owns a live file descriptor and `identity` points
    // to writable storage large enough for one libc::stat value.
    if unsafe { libc::fstat(listener.as_raw_fd(), identity.as_mut_ptr()) } != 0 {
        return Err(ServerFault::SocketIo);
    }
    // SAFETY: successful fstat initialized the complete libc::stat value.
    let identity = unsafe { identity.assume_init() };
    if identity.st_mode & libc::S_IFMT != libc::S_IFSOCK
        || listener
            .local_addr()
            .map_err(|_| ServerFault::SocketIo)?
            .as_pathname()
            != Some(expected_path)
    {
        return Err(ServerFault::SocketIo);
    }
    Ok(SocketIdentity {
        device: identity.st_dev,
        inode: identity.st_ino,
    })
}

fn path_socket_identity(path: &Path) -> Result<SocketIdentity, ServerFault> {
    let metadata = fs::symlink_metadata(path).map_err(|_| ServerFault::SocketIo)?;
    if !metadata.file_type().is_socket() {
        return Err(ServerFault::SocketIo);
    }
    Ok(SocketIdentity {
        device: metadata.dev(),
        inode: metadata.ino(),
    })
}

fn prove_listener_path(
    listener: &UnixListener,
    path: &Path,
    listener_identity: SocketIdentity,
) -> Result<(), ServerFault> {
    use std::{
        io::{Read, Write},
        os::{fd::FromRawFd, unix::net::UnixStream as StdUnixStream},
    };

    let mut nonce = Uuid::new_v4().as_bytes().to_vec();
    nonce.extend_from_slice(&listener_identity.device.to_be_bytes());
    nonce.extend_from_slice(&listener_identity.inode.to_be_bytes());
    let mut probe = StdUnixStream::connect(path).map_err(|_| ServerFault::SocketIo)?;
    probe.write_all(&nonce).map_err(|_| ServerFault::SocketIo)?;
    // SAFETY: accept4 receives a live listening socket descriptor and null
    // address pointers because the peer address is irrelevant to the proof.
    let accepted_fd = unsafe {
        libc::accept4(
            listener.as_raw_fd(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            libc::SOCK_CLOEXEC,
        )
    };
    if accepted_fd < 0 {
        return Err(ServerFault::SocketIo);
    }
    // SAFETY: successful accept4 returned a new descriptor owned by this call.
    let mut accepted = unsafe { StdUnixStream::from_raw_fd(accepted_fd) };
    accepted
        .set_read_timeout(Some(Duration::from_millis(20)))
        .map_err(|_| ServerFault::SocketIo)?;
    let mut received = vec![0_u8; nonce.len()];
    accepted
        .read_exact(&mut received)
        .map_err(|_| ServerFault::SocketIo)?;
    if received != nonce {
        return Err(ServerFault::SocketIo);
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn publish_socket_no_replace(source: &Path, target: &Path) -> std::io::Result<()> {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};

    let source = CString::new(source.as_os_str().as_bytes())?;
    let target = CString::new(target.as_os_str().as_bytes())?;
    // SAFETY: both byte strings are owned, NUL-terminated path names and remain
    // alive for the syscall. RENAME_NOREPLACE is atomic in the containing dir.
    let result = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            source.as_ptr(),
            libc::AT_FDCWD,
            target.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(all(unix, not(target_os = "linux")))]
fn publish_socket_no_replace(source: &Path, target: &Path) -> std::io::Result<()> {
    fs::hard_link(source, target)?;
    fs::remove_file(source)
}

#[cfg(test)]
mod socket_publication_tests {
    use super::*;
    use crate::{
        Fixed18,
        protocol::{CalculationEvidence, OrderCandidate, ResnapshotRequest},
    };
    use std::os::unix::fs::PermissionsExt;

    fn candidate() -> OrderCandidate {
        OrderCandidate {
            candidate_id: "candidate-overrun".to_owned(),
            trigger_identity: "trigger-overrun".to_owned(),
            purpose: "initial".to_owned(),
            contract: "SOXL_USDT".to_owned(),
            side: "buy".to_owned(),
            quantity: Fixed18::parse("1").unwrap(),
            reduce_only: false,
            layer_no: 1,
            quote_sequence: 1,
            quote_received_at: 1,
            config_version: 1,
            position_version: 1,
            aggregate_group_version: 1,
            aggregate_plan: None,
            cancel_managed_order_id: None,
            calculation_evidence: CalculationEvidence {
                trigger_price: Fixed18::parse("101").unwrap(),
                bid: Fixed18::parse("100").unwrap(),
                ask: Fixed18::parse("101").unwrap(),
                interval_peak: None,
                callback_price: None,
                actual_layer: None,
                share: None,
                source_value: None,
                target_reference_price: None,
                quantity_before_rounding: None,
                quantity_after_rounding: None,
                batch_ids: vec![],
            },
        }
    }

    #[test]
    fn cold_audit_failure_keeps_the_core_health_frame_publishable() {
        let mut faults = VecDeque::new();
        let rows = cold_audit_or_default::<u8>(
            Err(EngineFault::InvalidSnapshot),
            &mut faults,
            "HEALTH_STRATEGY_AUDIT_FAILED",
        );

        assert!(rows.is_empty());
        assert_eq!(
            faults,
            VecDeque::from(["HEALTH_STRATEGY_AUDIT_FAILED".to_owned()])
        );
    }

    #[test]
    fn replay_candidate_latency_is_fixed_at_channel_receipt_time() {
        let mut runtime = Runtime::new();
        runtime.engine_generation = Some("gen-1".to_owned());
        runtime.strategy_group_id = Some(1);
        let frame = runtime
            .outbound(EngineMessage::OrderCandidate(Box::new(candidate())))
            .unwrap();
        let queued_at = Instant::now();
        let observed_at = queued_at + Duration::from_millis(7);
        let mut collected = ReplayCandidates::new();

        collected.record(frame, queued_at, observed_at).unwrap();

        assert_eq!(collected.candidates.len(), 1);
        assert_eq!(collected.latencies, vec![7_000_000]);
    }

    #[tokio::test]
    async fn replay_task_guard_closes_the_latch_and_aborts_detached_work() {
        let latch = ExecutionLatch::new();
        let candidate = tokio::spawn(async {
            std::future::pending::<Result<ReplayCandidates, ServerFault>>().await
        });
        let event = tokio::spawn(async { std::future::pending::<Result<(), ServerFault>>().await });
        let health =
            tokio::spawn(async { std::future::pending::<Result<(), ServerFault>>().await });
        let tasks = ReplayTasks {
            candidate: Some(candidate),
            event: Some(event),
            health: Some(health),
            latch: latch.clone(),
        };

        drop(tasks);

        assert!(!latch.is_open());
        assert!(latch.cancellation.is_cancelled());
    }

    #[tokio::test]
    async fn replay_candidate_consumer_error_trips_the_shared_latch() {
        let runtime = Arc::new(Mutex::new(Runtime::new()));
        let latch = ExecutionLatch::new();

        let result = supervised_replay_candidate_task(
            async { Err(ServerFault::ControlProtocol) },
            runtime,
            latch.clone(),
        )
        .await;

        assert!(matches!(result, Err(ServerFault::ControlProtocol)));
        assert!(!latch.is_open());
        assert!(matches!(latch.fault(), Some(ServerFault::ControlProtocol)));
        assert!(matches!(
            replay_latch_open(&latch),
            Err(ServerFault::ControlProtocol)
        ));
    }

    #[tokio::test]
    async fn replay_health_wait_skips_a_cleared_snapshot() {
        let (health_tx, mut health_rx) = watch::channel(None);
        health_tx.send_replace(None);
        let publisher = tokio::spawn(async move {
            tokio::task::yield_now().await;
            health_tx.send_replace(Some("ready"));
        });

        replay_wait_for_health(&mut health_rx).await.unwrap();

        publisher.await.unwrap();
        assert_eq!(*health_rx.borrow(), Some("ready"));
    }

    #[tokio::test]
    async fn shutdown_closes_candidate_publication_before_waiting_for_runtime_state() {
        let runtime = Arc::new(Mutex::new(Runtime::new()));
        let latch = ExecutionLatch::new();
        let runtime_guard = runtime.lock().await;
        let task_runtime = Arc::clone(&runtime);
        let task_latch = latch.clone();
        let shutdown = tokio::spawn(async move {
            task_latch.shutdown(&task_runtime).await;
        });

        tokio::task::yield_now().await;
        assert!(!latch.is_open());

        drop(runtime_guard);
        shutdown.await.unwrap();
    }

    fn resnapshot_request(reason: &str) -> ResnapshotRequest {
        ResnapshotRequest {
            request_id: format!("rs:test:{reason}"),
            reason: reason.to_owned(),
            engine_generation: "gen-1".to_owned(),
            strategy_group_id: 1,
            expected_config_version: 1,
            expected_state_version: 1,
            aggregate: None,
            transition: None,
        }
    }

    fn runtime_with_unpublished_resnapshot(reason: &str) -> Runtime {
        let mut runtime = Runtime::new();
        runtime.phase = ControlPhase::Running;
        runtime.engine_generation = Some("gen-1".to_owned());
        runtime.strategy_group_id = Some(1);
        runtime.config_version = Some(1);
        runtime.state_version = Some(1);
        runtime.resnapshot = Some(resnapshot_request(reason));
        runtime
    }

    fn health_resnapshot_reason(runtime: &Runtime) -> serde_json::Value {
        let EngineMessage::EngineHealth(payload) = runtime
            .health_frame(&MicroBatchBuffer::new(1))
            .unwrap()
            .message
        else {
            unreachable!();
        };
        payload["resnapshot_reason"].clone()
    }

    fn message_kind(message: &EngineMessage) -> &'static str {
        match message {
            EngineMessage::EngineReady(_) => "engine_ready",
            EngineMessage::OrderCandidate(_) => "order_candidate",
            EngineMessage::EngineHealth(_) => "engine_health",
            EngineMessage::ResnapshotRequired(_) => "resnapshot_required",
            EngineMessage::CandidatePreparedAccepted(_) => "candidate_prepared_accepted",
            EngineMessage::FillAccepted(_) => "fill_accepted",
        }
    }

    #[test]
    fn candidate_prepared_ack_has_critical_message_kind() {
        let accepted = CandidatePreparedAccepted {
            request_message_id: "123e4567-e89b-12d3-a456-426614174000".to_owned(),
            candidate_id: "cand-1".to_owned(),
            trigger_identity: "trigger-1".to_owned(),
            intent_id: "intent:1".to_owned(),
            aggregate_allocations: vec![],
        };

        assert_eq!(
            message_kind(&EngineMessage::CandidatePreparedAccepted(accepted)),
            "candidate_prepared_accepted"
        );
    }

    async fn read_wire_frame(stream: &mut UnixStream) -> EngineFrame {
        let length = stream.read_u32().await.unwrap() as usize;
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await.unwrap();
        decode_frame(&body).unwrap()
    }

    async fn assert_preloaded_health_does_not_follow_critical(
        mut old_health: EngineFrame,
        mut critical: EngineFrame,
        expected_kind: &str,
    ) {
        let same_millisecond = 1_786_330_923_223_u64;
        old_health.header.sent_at = same_millisecond;
        critical.header.sent_at = same_millisecond;
        let (critical_tx, critical_rx) = mpsc::channel(2);
        let (health_tx, health_rx) = watch::channel(None);
        let outbound = ControlOutbound::new(critical_tx, health_tx);
        let health_epoch = outbound.capture_health_epoch();
        outbound.publish_health(health_epoch, old_health);
        outbound.publish_critical(critical).unwrap();
        let (mut client, engine) = UnixStream::pair().unwrap();
        let (_, writer) = tokio::io::split(engine);
        let cancellation = CancellationToken::new();
        let task = tokio::spawn(control_writer(
            writer,
            critical_rx,
            health_rx,
            cancellation.clone(),
        ));

        let first = tokio::time::timeout(Duration::from_secs(1), read_wire_frame(&mut client))
            .await
            .expect("critical frame was not written");
        assert_eq!(message_kind(&first.message), expected_kind);
        let stale = tokio::time::timeout(Duration::from_millis(50), read_wire_frame(&mut client))
            .await
            .ok();
        cancellation.cancel();
        assert_eq!(task.await.unwrap(), Ok(()));
        if let Some(stale) = stale {
            panic!("{} followed {expected_kind}", message_kind(&stale.message));
        }
    }

    #[tokio::test]
    async fn typed_resnapshot_invalidates_same_millisecond_pretransition_health() {
        let mut runtime = runtime_with_unpublished_resnapshot("version_gap");
        runtime.ready = true;
        let old_health = runtime.health_frame(&MicroBatchBuffer::new(1)).unwrap();
        let request = runtime.resnapshot.clone().unwrap();
        let critical = runtime.resnapshot_frame(request).unwrap().unwrap();

        assert_preloaded_health_does_not_follow_critical(
            old_health,
            critical,
            "resnapshot_required",
        )
        .await;
    }

    #[tokio::test]
    async fn engine_ready_invalidates_same_millisecond_pretransition_health() {
        let mut runtime = runtime_with_unpublished_resnapshot("placeholder");
        runtime.resnapshot = None;
        let old_health = runtime.health_frame(&MicroBatchBuffer::new(1)).unwrap();
        let critical = runtime.ready_frame().unwrap();

        assert_preloaded_health_does_not_follow_critical(old_health, critical, "engine_ready")
            .await;
    }

    #[tokio::test]
    async fn order_candidate_invalidates_same_millisecond_pretransition_health() {
        let mut runtime = runtime_with_unpublished_resnapshot("placeholder");
        runtime.resnapshot = None;
        runtime.ready = true;
        let old_health = runtime.health_frame(&MicroBatchBuffer::new(1)).unwrap();
        let critical = runtime
            .outbound(EngineMessage::OrderCandidate(Box::new(candidate())))
            .unwrap();

        assert_preloaded_health_does_not_follow_critical(old_health, critical, "order_candidate")
            .await;
    }

    #[tokio::test]
    async fn health_captured_before_transition_cannot_be_published_after_critical() {
        let mut runtime = runtime_with_unpublished_resnapshot("version_gap");
        runtime.ready = true;
        let runtime = Arc::new(Mutex::new(runtime));
        let buffer = Arc::new(MicroBatchBuffer::new(1));
        let same_millisecond = 1_786_330_923_223_u64;
        let (critical_tx, critical_rx) = mpsc::channel(2);
        let (health_tx, health_rx) = watch::channel(None);
        let outbound = ControlOutbound::new(critical_tx, health_tx);
        let captured = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let transition_attempted = Arc::new(tokio::sync::Notify::new());
        let health_task = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let buffer = Arc::clone(&buffer);
            let outbound = outbound.clone();
            let captured = Arc::clone(&captured);
            let release = Arc::clone(&release);
            async move {
                let state = runtime.lock().await;
                let mut frame = state.health_frame(&buffer).unwrap();
                frame.header.sent_at = same_millisecond;
                let health_epoch = outbound.capture_health_epoch();
                captured.notify_one();
                release.notified().await;
                outbound.publish_health(health_epoch, frame);
            }
        });
        captured.notified().await;
        let transition_task = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let outbound = outbound.clone();
            let transition_attempted = Arc::clone(&transition_attempted);
            async move {
                transition_attempted.notify_one();
                let mut state = runtime.lock().await;
                state.publish_resnapshot(&outbound).unwrap();
            }
        });
        transition_attempted.notified().await;
        release.notify_one();
        health_task.await.unwrap();
        transition_task.await.unwrap();
        let (mut client, engine) = UnixStream::pair().unwrap();
        let (_, writer) = tokio::io::split(engine);
        let cancellation = CancellationToken::new();
        let task = tokio::spawn(control_writer(
            writer,
            critical_rx,
            health_rx,
            cancellation.clone(),
        ));

        let first = read_wire_frame(&mut client).await;
        assert_eq!(message_kind(&first.message), "resnapshot_required");
        let stale = tokio::time::timeout(Duration::from_millis(50), read_wire_frame(&mut client))
            .await
            .ok();
        cancellation.cancel();
        assert_eq!(task.await.unwrap(), Ok(()));
        assert!(
            stale.is_none(),
            "delayed stale health followed the critical frame"
        );
    }

    #[tokio::test]
    async fn health_captured_before_transition_is_rejected_when_published_late() {
        let mut runtime = runtime_with_unpublished_resnapshot("version_gap");
        runtime.ready = true;
        let mut stale_health = runtime.health_frame(&MicroBatchBuffer::new(1)).unwrap();
        let mut critical = runtime
            .resnapshot_frame(runtime.resnapshot.clone().unwrap())
            .unwrap()
            .unwrap();
        stale_health.header.sent_at = 1_786_330_923_222;
        critical.header.sent_at = 1_786_330_923_223;

        let (critical_tx, critical_rx) = mpsc::channel(2);
        let (health_tx, health_rx) = watch::channel(None);
        let outbound = ControlOutbound::new(critical_tx, health_tx);
        let health_epoch = outbound.capture_health_epoch();

        outbound.publish_critical(critical).unwrap();
        // This frame was captured before the critical transition, but the
        // health loop did not publish it until after that transition.
        outbound.publish_health(health_epoch, stale_health);

        let (mut client, engine) = UnixStream::pair().unwrap();
        let (_, writer) = tokio::io::split(engine);
        let cancellation = CancellationToken::new();
        let task = tokio::spawn(control_writer(
            writer,
            critical_rx,
            health_rx,
            cancellation.clone(),
        ));

        let first = read_wire_frame(&mut client).await;
        assert_eq!(message_kind(&first.message), "resnapshot_required");
        let stale = tokio::time::timeout(Duration::from_millis(50), read_wire_frame(&mut client))
            .await
            .ok();
        cancellation.cancel();
        assert_eq!(task.await.unwrap(), Ok(()));
        assert!(
            stale.is_none(),
            "late pre-transition health followed the critical frame"
        );
    }

    #[test]
    fn health_hides_unpublished_control_resnapshot() {
        let runtime = runtime_with_unpublished_resnapshot("version_gap");

        assert!(health_resnapshot_reason(&runtime).is_null());
    }

    #[test]
    fn health_hides_unpublished_batch_resnapshot() {
        let runtime = runtime_with_unpublished_resnapshot("domain_fault");

        assert!(health_resnapshot_reason(&runtime).is_null());
    }

    #[test]
    fn health_hides_unpublished_public_reconnect_resnapshot() {
        let mut runtime = runtime_with_unpublished_resnapshot("placeholder");
        runtime.resnapshot = None;
        runtime.ws_generation = 1;
        let request = runtime.latch_public_resnapshot().unwrap().unwrap();
        assert_eq!(request.reason, "public_ws_reconnect");

        assert!(health_resnapshot_reason(&runtime).is_null());
    }

    #[test]
    fn failed_resnapshot_enqueue_does_not_leave_a_published_marker() {
        let mut runtime = runtime_with_unpublished_resnapshot("version_gap");
        let old_health = runtime.health_frame(&MicroBatchBuffer::new(1)).unwrap();
        let (critical, _received) = mpsc::channel(1);
        let (health, health_rx) = watch::channel(None);
        let outbound = ControlOutbound::new(critical, health);
        let health_epoch = outbound.capture_health_epoch();
        outbound.publish_health(health_epoch, old_health);
        let filler = runtime
            .outbound(EngineMessage::EngineHealth(serde_json::json!({})))
            .unwrap();
        outbound.critical.try_send(filler).unwrap();

        assert_eq!(
            runtime.publish_resnapshot(&outbound),
            Err(ServerFault::CandidateQueueOverflow)
        );
        assert_eq!(runtime.emitted_resnapshot_id, None);
        assert!(health_resnapshot_reason(&runtime).is_null());
        assert!(health_rx.borrow().is_none());
    }

    fn private_test_path(label: &str) -> PathBuf {
        let unique = Uuid::new_v4().simple().to_string();
        let parent = std::env::temp_dir().join(format!(
            "meu-{label}-{}-{}",
            std::process::id(),
            &unique[..8]
        ));
        fs::create_dir(&parent).unwrap();
        fs::set_permissions(&parent, fs::Permissions::from_mode(0o700)).unwrap();
        parent.join("market-engine.sock")
    }

    #[tokio::test]
    async fn published_socket_is_private_and_group_connectable() {
        let path = private_test_path("shared-group-mode");
        fs::set_permissions(path.parent().unwrap(), fs::Permissions::from_mode(0o750)).unwrap();

        let (listener, lease) = bind_owned_listener_with_hook(&path, |_, _| {}).unwrap();

        let mode = fs::symlink_metadata(&path).unwrap().mode() & 0o777;
        assert_eq!(mode, 0o660);

        drop(listener);
        drop(lease);
        assert!(!path.exists());
        fs::remove_dir(path.parent().unwrap()).unwrap();
    }

    #[test]
    fn tls_client_builder_has_an_unambiguous_crypto_provider() {
        let builder = std::panic::catch_unwind(rustls::ClientConfig::builder);

        assert!(builder.is_ok());
    }

    #[test]
    fn gate_tls_protocols_are_limited_to_gate_compatible_tls12() {
        let versions = gate_tls_protocol_versions();

        assert_eq!(versions.len(), 1);
        assert_eq!(versions[0].version, rustls::ProtocolVersion::TLSv1_2);
    }

    #[tokio::test]
    async fn adversarial_final_creation_during_publication_is_never_overwritten() {
        let path = private_test_path("publish-race");
        let result = bind_owned_listener_with_hook(&path, |stage, _| {
            if stage == PublicationStage::AfterBind {
                fs::write(&path, b"attacker-owned").unwrap();
            }
        });

        match result {
            Err(error) => assert_eq!(error, ServerFault::SocketInUse),
            Ok(_) => panic!("publication overwrote an adversarial final path"),
        }
        assert_eq!(fs::read(&path).unwrap(), b"attacker-owned");
        fs::remove_file(&path).unwrap();
        fs::remove_dir(path.parent().unwrap()).unwrap();
    }

    #[tokio::test]
    async fn preexisting_symlink_is_never_followed_or_overwritten() {
        use std::os::unix::fs::symlink;

        let path = private_test_path("symlink");
        let target = path.parent().unwrap().join("target");
        fs::write(&target, b"target-owned").unwrap();
        symlink(&target, &path).unwrap();

        assert!(matches!(
            bind_owned_listener_with_hook(&path, |_, _| {}),
            Err(ServerFault::SocketInUse)
        ));
        assert_eq!(fs::read(&target).unwrap(), b"target-owned");
        assert!(
            fs::symlink_metadata(&path)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        fs::remove_file(&path).unwrap();
        fs::remove_file(target).unwrap();
        fs::remove_dir(path.parent().unwrap()).unwrap();
    }

    #[tokio::test]
    async fn world_writable_parent_is_rejected_before_binding() {
        let path = private_test_path("world-writable");
        fs::set_permissions(path.parent().unwrap(), fs::Permissions::from_mode(0o707)).unwrap();

        assert!(matches!(
            bind_owned_listener_with_hook(&path, |_, _| {}),
            Err(ServerFault::SocketIo)
        ));
        assert!(!path.exists());
        fs::remove_dir(path.parent().unwrap()).unwrap();
    }

    #[tokio::test]
    async fn group_writable_parent_is_rejected_before_binding() {
        let path = private_test_path("group-writable");
        fs::set_permissions(path.parent().unwrap(), fs::Permissions::from_mode(0o770)).unwrap();

        let result = bind_owned_listener_with_hook(&path, |_, _| {});
        let rejected = matches!(result, Err(ServerFault::SocketIo));
        drop(result);
        assert!(rejected, "a group-writable parent was accepted");
        assert!(!path.exists());
        fs::remove_dir(path.parent().unwrap()).unwrap();
    }

    #[tokio::test]
    async fn parent_owned_by_a_different_effective_user_is_rejected() {
        let path = private_test_path("foreign-parent");
        let owner = fs::symlink_metadata(path.parent().unwrap()).unwrap().uid();
        let foreign_uid = if owner == u32::MAX {
            owner - 1
        } else {
            owner + 1
        };

        assert!(matches!(
            bind_owned_listener_for_uid_with_hook(&path, foreign_uid, |_, _| {}),
            Err(ServerFault::SocketIo)
        ));
        assert!(!path.exists());
        fs::remove_dir(path.parent().unwrap()).unwrap();
    }

    #[tokio::test]
    async fn temp_socket_replacement_between_bind_and_identity_capture_is_rejected() {
        use std::os::unix::net::UnixListener as StdUnixListener;

        let path = private_test_path("temp-replacement");
        let mut replacement_identity = None;
        let mut replacement_path = None;
        let result = bind_owned_listener_with_hook(&path, |stage, temp_path| {
            if stage == PublicationStage::AfterBind {
                fs::remove_file(temp_path).unwrap();
                let replacement = StdUnixListener::bind(temp_path).unwrap();
                let metadata = fs::symlink_metadata(temp_path).unwrap();
                replacement_identity = Some((metadata.dev(), metadata.ino()));
                replacement_path = Some(temp_path.to_owned());
                drop(replacement);
            }
        });

        match result {
            Err(error) => assert_eq!(error, ServerFault::SocketIo),
            Ok(_) => panic!("a replacement temp socket inherited listener ownership"),
        }
        let replacement_path = replacement_path.unwrap();
        let published = fs::symlink_metadata(&replacement_path).unwrap();
        assert_eq!(
            (published.dev(), published.ino()),
            replacement_identity.unwrap()
        );
        assert!(!path.exists());
        fs::remove_file(replacement_path).unwrap();
        fs::remove_dir(path.parent().unwrap()).unwrap();
    }

    #[tokio::test]
    async fn temp_socket_replacement_after_proof_before_publish_is_rejected_and_preserved() {
        use std::os::unix::net::UnixListener as StdUnixListener;

        let path = private_test_path("after-temp-proof");
        let mut replacement_identity = None;
        let mut replacement_path = None;
        let result = bind_owned_listener_with_hook(&path, |stage, temp_path| {
            if stage == PublicationStage::AfterTempProof {
                fs::remove_file(temp_path).unwrap();
                let replacement = StdUnixListener::bind(temp_path).unwrap();
                let metadata = fs::symlink_metadata(temp_path).unwrap();
                replacement_identity = Some((metadata.dev(), metadata.ino()));
                replacement_path = Some(temp_path.to_owned());
                drop(replacement);
            }
        });

        assert!(matches!(result, Err(ServerFault::SocketIo)));
        let replacement_path = replacement_path.unwrap();
        let preserved = fs::symlink_metadata(&replacement_path).unwrap();
        assert_eq!(
            (preserved.dev(), preserved.ino()),
            replacement_identity.unwrap()
        );
        assert!(!path.exists());
        fs::remove_file(replacement_path).unwrap();
        fs::remove_dir(path.parent().unwrap()).unwrap();
    }

    #[tokio::test]
    async fn legitimate_control_connection_queued_after_publish_is_returned_to_the_server() {
        use std::{
            io::{Read as _, Write as _},
            os::unix::net::UnixStream as StdUnixStream,
        };

        let path = private_test_path("queued-control");
        let mut control = None;
        let result = bind_owned_listener_with_hook(&path, |stage, published_path| {
            if stage == PublicationStage::AfterPublish {
                let mut connection = StdUnixStream::connect(published_path).unwrap();
                connection.write_all(b"python-control").unwrap();
                control = Some(connection);
            }
        });
        let (listener, lease) = match result {
            Ok(owned) => owned,
            Err(error) => panic!("legitimate control connection was consumed: {error}"),
        };

        let (mut accepted, _) = tokio::time::timeout(Duration::from_millis(200), listener.accept())
            .await
            .expect("the queued control connection remained available")
            .unwrap();
        let mut marker = [0_u8; 14];
        accepted.read_exact(&mut marker).await.unwrap();
        assert_eq!(&marker, b"python-control");
        accepted.write_all(b"engine-ready").await.unwrap();
        let mut response = [0_u8; 12];
        control
            .as_mut()
            .unwrap()
            .set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        control.as_mut().unwrap().read_exact(&mut response).unwrap();
        assert_eq!(&response, b"engine-ready");

        drop(accepted);
        drop(control);
        drop(listener);
        drop(lease);
        assert!(!path.exists());
        fs::remove_dir(path.parent().unwrap()).unwrap();
    }

    #[tokio::test]
    async fn final_socket_replacement_before_identity_capture_is_rejected_and_preserved() {
        use std::os::unix::net::UnixListener as StdUnixListener;

        let path = private_test_path("before-proof");
        let mut replacement_identity = None;
        let result = bind_owned_listener_with_hook(&path, |stage, published_path| {
            if stage == PublicationStage::AfterPublish {
                fs::remove_file(published_path).unwrap();
                let replacement = StdUnixListener::bind(published_path).unwrap();
                let metadata = fs::symlink_metadata(published_path).unwrap();
                replacement_identity = Some((metadata.dev(), metadata.ino()));
                drop(replacement);
            }
        });

        assert!(matches!(result, Err(ServerFault::SocketIo)));
        let published = fs::symlink_metadata(&path).unwrap();
        assert_eq!(
            (published.dev(), published.ino()),
            replacement_identity.unwrap()
        );
        fs::remove_file(&path).unwrap();
        fs::remove_dir(path.parent().unwrap()).unwrap();
    }

    #[tokio::test]
    async fn final_socket_replacement_before_identity_recheck_is_rejected_and_preserved() {
        use std::os::unix::net::UnixListener as StdUnixListener;

        let path = private_test_path("after-proof");
        let mut replacement_identity = None;
        let result = bind_owned_listener_with_hook(&path, |stage, published_path| {
            if stage == PublicationStage::BeforeFinalIdentityRecheck {
                fs::remove_file(published_path).unwrap();
                let replacement = StdUnixListener::bind(published_path).unwrap();
                let metadata = fs::symlink_metadata(published_path).unwrap();
                replacement_identity = Some((metadata.dev(), metadata.ino()));
                drop(replacement);
            }
        });

        assert!(matches!(result, Err(ServerFault::SocketIo)));
        let published = fs::symlink_metadata(&path).unwrap();
        assert_eq!(
            (published.dev(), published.ino()),
            replacement_identity.unwrap()
        );
        fs::remove_file(&path).unwrap();
        fs::remove_dir(path.parent().unwrap()).unwrap();
    }

    #[test]
    fn fault_history_is_bounded_to_the_latest_entries() {
        let mut runtime = Runtime::new();
        for index in 0..(MAX_FAULT_HISTORY + 5) {
            runtime.record_fault(format!("fault-{index}"));
        }

        assert_eq!(runtime.faults.len(), MAX_FAULT_HISTORY);
        assert_eq!(runtime.faults.front().unwrap(), "fault-5");
    }

    #[test]
    fn repeated_fault_moves_to_latest_without_duplicating_history() {
        let mut runtime = Runtime::new();
        for fault in ["A", "B", "A", "C", "B"] {
            runtime.record_fault(fault.to_owned());
        }

        assert_eq!(
            runtime.faults,
            VecDeque::from(["A".to_owned(), "C".to_owned(), "B".to_owned()])
        );
    }

    #[test]
    fn third_batch_overrun_rejects_candidates_before_any_enqueue() {
        let mut runtime = Runtime::new();
        runtime.phase = ControlPhase::Running;
        runtime.engine_generation = Some("gen-1".to_owned());
        runtime.strategy_group_id = Some(1);
        runtime.plan_epoch = 1;
        runtime.gate_plan_epoch = 1;
        runtime.ready = true;
        runtime.ready_announced = true;
        let latch = ExecutionLatch::new();
        let (critical, mut received) = mpsc::channel(1);
        let (health, _health_rx) = watch::channel(None);
        let outbound = ControlOutbound::new(critical, health);
        let overrun = MICRO_BATCH_PERIOD + Duration::from_millis(1);

        for _ in 0..2 {
            finish_batch(
                &mut runtime,
                &latch,
                &outbound,
                vec![],
                EvaluationObservation {
                    event_count: 1,
                    queue_latency: Duration::ZERO,
                    sequence: None,
                    elapsed: overrun,
                },
            )
            .unwrap();
        }
        assert_eq!(
            finish_batch(
                &mut runtime,
                &latch,
                &outbound,
                vec![candidate()],
                EvaluationObservation {
                    event_count: 1,
                    queue_latency: Duration::ZERO,
                    sequence: None,
                    elapsed: overrun,
                },
            ),
            Err(ServerFault::BatchOverrun)
        );

        assert!(matches!(
            received.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        assert_eq!(runtime.candidate_count, 0);
        assert!(!runtime.ready);
    }
}
