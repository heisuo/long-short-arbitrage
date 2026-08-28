//! Supervised Unix-socket daemon for the public Gate market stream.

use std::{
    collections::{BTreeSet, VecDeque},
    fmt::{self, Display, Formatter},
    fs,
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf},
    net::{UnixListener, UnixStream},
    sync::{Mutex, mpsc, watch},
    task::JoinSet,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{
        Message,
        client::IntoClientRequest,
        http::{HeaderName, HeaderValue},
    },
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    engine::{DispatchOutcome, DispatchUpdate, EngineFault, FillUpdate, StrategyEngine},
    gate::{Contract, GateFault, GateInbound, GatePublicStream, SocketControl},
    market::{MICRO_BATCH_PERIOD, MarketFault, MicroBatchBuffer},
    protocol::{
        ClientFrame, ClientMessage, EngineFrame, EngineMessage, FrameHeader, FrameTracker,
        MAX_CONTROL_FRAME_BYTES, PROTOCOL_VERSION, ProtocolError, ResnapshotRequest, decode_frame,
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

#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub socket_path: PathBuf,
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
            market_buffer_capacity: 16_384,
            control_queue_capacity: 256,
            candidate_queue_capacity: 256,
            health_interval: Duration::from_secs(1),
            ping_interval: Duration::from_secs(10),
            ping_timeout: Duration::from_secs(30),
        }
    }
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
        let (socket, _) = connect_async(request)
            .await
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

#[derive(Default)]
struct BatchMetrics {
    count: u64,
    events: u64,
    durations_us: VecDeque<u64>,
    maximum_us: u64,
    consecutive_overruns: u8,
}

impl BatchMetrics {
    fn observe(&mut self, events: usize, elapsed: Duration) -> Result<(), ServerFault> {
        self.count = self.count.saturating_add(1);
        self.events = self
            .events
            .saturating_add(u64::try_from(events).unwrap_or(u64::MAX));
        let micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        self.maximum_us = self.maximum_us.max(micros);
        if self.durations_us.len() == 1_024 {
            self.durations_us.pop_front();
        }
        self.durations_us.push_back(micros);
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
        if self.durations_us.is_empty() {
            return 0;
        }
        let mut values = self.durations_us.iter().copied().collect::<Vec<_>>();
        values.sort_unstable();
        let index = ((values.len() - 1) * numerator).div_ceil(denominator);
        values[index.min(values.len() - 1)]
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
    resnapshot: Option<ResnapshotRequest>,
    emitted_resnapshot_id: Option<String>,
    ws_generation: u64,
    last_control_frame_at: Option<u64>,
    last_public_frame_at: Option<u64>,
    last_public_receipt_at: Option<u64>,
    candidate_count: u64,
    faults: Vec<String>,
    batches: BatchMetrics,
}

impl Runtime {
    fn new() -> Self {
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
            resnapshot: None,
            emitted_resnapshot_id: None,
            ws_generation: 0,
            last_control_frame_at: None,
            last_public_frame_at: None,
            last_public_receipt_at: None,
            candidate_count: 0,
            faults: Vec::new(),
            batches: BatchMetrics::default(),
        }
    }

    fn identity_matches(&self, header: &FrameHeader) -> bool {
        self.engine_generation.as_deref() == Some(header.engine_generation.as_str())
            && self.strategy_group_id == Some(header.strategy_group_id)
    }

    fn active(&self) -> bool {
        self.phase == ControlPhase::Running && self.ready && self.resnapshot.is_none()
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

    fn capture_engine_resnapshot(&mut self) -> Result<bool, ServerFault> {
        let Some(request) = self.engine.resnapshot_request().cloned() else {
            return Ok(false);
        };
        request.validate().map_err(|_| ServerFault::ControlState)?;
        let changed =
            self.resnapshot.as_ref().map(|old| &old.request_id) != Some(&request.request_id);
        self.ready = false;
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
        self.fresh.clear();
        self.resnapshot = Some(request.clone());
        Ok(Some(request))
    }

    fn outbound(&self, message: EngineMessage) -> Result<EngineFrame, ServerFault> {
        Ok(EngineFrame {
            header: FrameHeader {
                protocol_version: PROTOCOL_VERSION,
                engine_generation: self
                    .engine_generation
                    .clone()
                    .ok_or(ServerFault::ControlState)?,
                strategy_group_id: self.strategy_group_id.ok_or(ServerFault::ControlState)?,
                message_id: Uuid::new_v4().to_string(),
                sent_at: epoch_ms()?,
            },
            message,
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
        &mut self,
        request: ResnapshotRequest,
    ) -> Result<Option<EngineFrame>, ServerFault> {
        if self.emitted_resnapshot_id.as_deref() == Some(request.request_id.as_str()) {
            return Ok(None);
        }
        self.emitted_resnapshot_id = Some(request.request_id.clone());
        self.outbound(EngineMessage::ResnapshotRequired(Box::new(request)))
            .map(Some)
    }

    fn health_frame(&self, buffer: &MicroBatchBuffer) -> Result<EngineFrame, ServerFault> {
        self.outbound(EngineMessage::EngineHealth(json!({
            "ws_generation": self.ws_generation,
            "plan_epoch": self.plan_epoch,
            "gate_plan_epoch": self.gate_plan_epoch,
            "subscription_count": self.subscribed.len(),
            "subscriptions": self.subscribed.iter().map(Contract::as_str).collect::<Vec<_>>(),
            "last_control_frame_at": self.last_control_frame_at,
            "last_public_frame_at": self.last_public_frame_at,
            "last_public_receipt_at": self.last_public_receipt_at,
            "batch_count": self.batches.count,
            "batch_events": self.batches.events,
            "batch_duration_us_p50": self.batches.percentile(50, 100),
            "batch_duration_us_p99": self.batches.percentile(99, 100),
            "batch_duration_us_max": self.batches.maximum_us,
            "buffer_depth": buffer.depth(),
            "buffer_high_water": buffer.high_water_mark(),
            "candidate_count": self.candidate_count,
            "ready": self.ready,
            "resnapshot_reason": self.resnapshot.as_ref().map(|value| value.reason.as_str()),
            "faults": self.faults,
        })))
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
    run_with_connector(config, Arc::new(RealGateConnector)).await
}

pub async fn run_with_connector(
    config: ServerConfig,
    connector: Arc<dyn GateConnector>,
) -> Result<(), ServerFault> {
    validate_config(&config)?;
    if config.socket_path.exists() {
        return Err(ServerFault::SocketInUse);
    }
    if let Some(parent) = config.socket_path.parent() {
        fs::create_dir_all(parent).map_err(|_| ServerFault::SocketIo)?;
    }
    let listener = UnixListener::bind(&config.socket_path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::AddrInUse {
            ServerFault::SocketInUse
        } else {
            ServerFault::SocketIo
        }
    })?;
    let _lease = SocketLease::capture(&config.socket_path)?;
    let (control, _) = listener.accept().await.map_err(|_| ServerFault::SocketIo)?;
    drop(listener);
    supervise(control, config, connector).await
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
) -> Result<(), ServerFault> {
    let cancellation = CancellationToken::new();
    let runtime = Arc::new(Mutex::new(Runtime::new()));
    let buffer = Arc::new(MicroBatchBuffer::new(config.market_buffer_capacity));
    let (outbound_tx, outbound_rx) = mpsc::channel(config.candidate_queue_capacity);
    let (plan_tx, plan_rx) = watch::channel(SubscriptionPlan {
        epoch: 0,
        desired: BTreeSet::new(),
        reset_market: false,
    });
    let (reader, writer) = tokio::io::split(control);
    let mut tasks = JoinSet::new();

    tasks.spawn(control_reader(
        reader,
        Arc::clone(&runtime),
        Arc::clone(&buffer),
        outbound_tx.clone(),
        plan_tx,
        cancellation.clone(),
    ));
    tasks.spawn(control_writer(writer, outbound_rx, cancellation.clone()));
    tasks.spawn(gate_loop(
        connector,
        plan_rx,
        Arc::clone(&runtime),
        Arc::clone(&buffer),
        outbound_tx.clone(),
        config.ping_interval,
        config.ping_timeout,
        cancellation.clone(),
    ));
    tasks.spawn(batch_loop(
        Arc::clone(&runtime),
        Arc::clone(&buffer),
        outbound_tx.clone(),
        cancellation.clone(),
    ));
    tasks.spawn(health_loop(
        Arc::clone(&runtime),
        buffer,
        outbound_tx,
        config.health_interval,
        cancellation.clone(),
    ));

    let fault = match tasks.join_next().await {
        Some(Ok(Err(error))) => error,
        Some(Ok(Ok(()))) => ServerFault::TaskStopped,
        Some(Err(_)) => ServerFault::TaskPanicked,
        None => ServerFault::TaskStopped,
    };
    {
        let mut state = runtime.lock().await;
        state.ready = false;
        state.faults.push(format!("{fault:?}"));
    }
    cancellation.cancel();
    let drain = async { while tasks.join_next().await.is_some() {} };
    let _ = tokio::time::timeout(Duration::from_secs(2), drain).await;
    Err(fault)
}

async fn control_reader(
    mut reader: ReadHalf<UnixStream>,
    runtime: Arc<Mutex<Runtime>>,
    buffer: Arc<MicroBatchBuffer>,
    outbound: mpsc::Sender<EngineFrame>,
    plan_tx: watch::Sender<SubscriptionPlan>,
    cancellation: CancellationToken,
) -> Result<(), ServerFault> {
    loop {
        let body = tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            body = read_control_body(&mut reader) => body,
        };
        let body = match body {
            Ok(body) => body,
            Err(error) => {
                runtime.lock().await.ready = false;
                return Err(error);
            }
        };
        strict_top_level_client_frame(&body)?;
        let frame: ClientFrame = decode_frame(&body).map_err(protocol_fault)?;
        let mut next_plan = None;
        let mut frames = Vec::new();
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
                    require_running_identity(&mut state, &frame.header)?;
                    let snapshot: StateSnapshot = strict_payload(payload)?;
                    match state.replace_config(snapshot) {
                        Ok(plan) => next_plan = Some(plan),
                        Err(error) => {
                            if let Some(request) = state.resnapshot.clone()
                                && let Some(frame) = state.resnapshot_frame(request)?
                            {
                                frames.push(frame);
                            }
                            if frames.is_empty() {
                                return Err(error);
                            }
                            commit_frame_tracker = false;
                        }
                    }
                }
                ClientMessage::ApplyFill(payload) => {
                    require_running_identity(&mut state, &frame.header)?;
                    let update = strict_payload::<FillPayload>(payload)?
                        .into_update(frame.header.engine_generation.clone());
                    apply_engine_update(&mut state, |engine| engine.apply_fill(update))?;
                    capture_resnapshot_frame(&mut state, &mut frames)?;
                    commit_frame_tracker = state.resnapshot.is_none();
                }
                ClientMessage::CandidatePrepared(prepared) => {
                    require_running_identity(&mut state, &frame.header)?;
                    apply_engine_update(&mut state, |engine| {
                        engine.apply_candidate_prepared(&frame.header.engine_generation, prepared)
                    })?;
                    capture_resnapshot_frame(&mut state, &mut frames)?;
                    commit_frame_tracker = state.resnapshot.is_none();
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
                    capture_resnapshot_frame(&mut state, &mut frames)?;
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
                    capture_resnapshot_frame(&mut state, &mut frames)?;
                    commit_frame_tracker = state.resnapshot.is_none();
                }
            }
            if commit_frame_tracker {
                state.frame_tracker = next_frame_tracker;
            }
        }
        if let Some(plan) = next_plan {
            plan_tx.send_replace(plan);
        }
        for frame in frames {
            emit(&outbound, frame)?;
        }
    }
}

fn require_running_identity(state: &mut Runtime, header: &FrameHeader) -> Result<(), ServerFault> {
    if state.phase != ControlPhase::Running
        || state.resnapshot.is_some()
        || !state.identity_matches(header)
    {
        state.ready = false;
        return Err(ServerFault::UnexpectedControl);
    }
    Ok(())
}

fn apply_engine_update(
    state: &mut Runtime,
    update: impl FnOnce(&mut StrategyEngine) -> Result<(), EngineFault>,
) -> Result<(), ServerFault> {
    match update(&mut state.engine) {
        Ok(()) => Ok(()),
        Err(_) if state.engine.requires_resnapshot() => {
            state.capture_engine_resnapshot()?;
            Ok(())
        }
        Err(_) => {
            state.ready = false;
            Err(ServerFault::ControlState)
        }
    }
}

fn capture_resnapshot_frame(
    state: &mut Runtime,
    frames: &mut Vec<EngineFrame>,
) -> Result<(), ServerFault> {
    if state.capture_engine_resnapshot()?
        && let Some(request) = state.resnapshot.clone()
        && let Some(frame) = state.resnapshot_frame(request)?
    {
        frames.push(frame);
    }
    Ok(())
}

async fn control_writer(
    mut writer: WriteHalf<UnixStream>,
    mut outbound: mpsc::Receiver<EngineFrame>,
    cancellation: CancellationToken,
) -> Result<(), ServerFault> {
    loop {
        let frame = tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            frame = outbound.recv() => frame.ok_or(ServerFault::TaskStopped)?,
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
    outbound: mpsc::Sender<EngineFrame>,
    ping_interval: Duration,
    ping_timeout: Duration,
    cancellation: CancellationToken,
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
        }
        let current_plan = plan_rx.borrow().clone();
        activate_plan(&runtime, &buffer, &current_plan).await?;
        let initial_sync =
            sync_subscriptions(&mut *connection, &mut gate, &current_plan.desired).await;
        let reconnect = match initial_sync {
            Err(ServerFault::GateDisconnected) => true,
            Err(error) => return Err(error),
            Ok(()) => {
                update_subscriptions_and_ready(&runtime, &gate, &outbound).await?;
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
                            update_subscriptions_and_ready(&runtime, &gate, &outbound).await?;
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
                                    {
                                        let mut state = runtime.lock().await;
                                        state.last_public_frame_at = Some(received_at);
                                        state.last_public_receipt_at = Some(received_at);
                                    }
                                    match gate.decode_text(&raw, received_at).map_err(gate_fault)? {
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
                                            update_subscriptions_and_ready(&runtime, &gate, &outbound).await?;
                                        }
                                        GateInbound::Bbo(event) => {
                                            let contract = event.contract.clone();
                                            {
                                                let mut state = runtime.lock().await;
                                                buffer.push(event).map_err(market_fault)?;
                                                state.fresh.insert(contract);
                                            }
                                            update_subscriptions_and_ready(&runtime, &gate, &outbound).await?;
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
            let (request, next_epoch) = {
                let mut state = runtime.lock().await;
                state.faults.push("PUBLIC_WS_RECONNECT".to_owned());
                let request = state.latch_public_resnapshot()?;
                (request, state.plan_epoch.saturating_add(1))
            };
            if let Some(request) = request {
                let frame = {
                    let mut state = runtime.lock().await;
                    state.resnapshot_frame(request)?
                };
                if let Some(frame) = frame {
                    emit(&outbound, frame)?;
                }
            }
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
    outbound: &mpsc::Sender<EngineFrame>,
) -> Result<(), ServerFault> {
    let frame = {
        let mut state = runtime.lock().await;
        state.subscribed = gate.subscribed_contracts().clone();
        let can_ready = state.phase == ControlPhase::Running
            && state.resnapshot.is_none()
            && state.gate_plan_epoch == state.plan_epoch
            && state.subscribed == state.desired
            && state.desired.is_subset(&state.fresh);
        if can_ready && !state.ready {
            state.ready = true;
            Some(state.ready_frame()?)
        } else {
            None
        }
    };
    if let Some(frame) = frame {
        emit(outbound, frame)?;
    }
    Ok(())
}

async fn batch_loop(
    runtime: Arc<Mutex<Runtime>>,
    buffer: Arc<MicroBatchBuffer>,
    outbound: mpsc::Sender<EngineFrame>,
    cancellation: CancellationToken,
) -> Result<(), ServerFault> {
    let mut interval = tokio::time::interval(MICRO_BATCH_PERIOD);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            _ = interval.tick() => {
                let started = Instant::now();
                let mut frames = Vec::new();
                {
                    let mut state = runtime.lock().await;
                    let batch = buffer.take_batch().map_err(market_fault)?;
                    if batch.is_empty() {
                        continue;
                    }
                    let event_count = batch.len();
                    if state.active() {
                        match state.engine.process_batch(batch) {
                            Ok(candidates) => {
                                for candidate in candidates {
                                    state.candidate_count = state.candidate_count.saturating_add(1);
                                    frames.push(state.outbound(EngineMessage::OrderCandidate(Box::new(candidate)))?);
                                }
                            }
                            Err(_) if state.engine.requires_resnapshot() => {
                                state.capture_engine_resnapshot()?;
                                capture_resnapshot_frame(&mut state, &mut frames)?;
                            }
                            Err(_) => {
                                state.ready = false;
                                return Err(ServerFault::ControlState);
                            }
                        }
                    }
                    if let Err(error) = state.batches.observe(event_count, started.elapsed()) {
                        state.ready = false;
                        state.faults.push("BATCH_OVERRUN".to_owned());
                        return Err(error);
                    }
                }
                for frame in frames {
                    emit(&outbound, frame)?;
                }
            }
        }
    }
}

async fn health_loop(
    runtime: Arc<Mutex<Runtime>>,
    buffer: Arc<MicroBatchBuffer>,
    outbound: mpsc::Sender<EngineFrame>,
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
                let frame = {
                    let state = runtime.lock().await;
                    if state.phase != ControlPhase::Running {
                        continue;
                    }
                    state.health_frame(&buffer)?
                };
                emit(&outbound, frame)?;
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
        MarketFault::ReceiveSequenceOutOfOrder => ServerFault::MarketSequence,
    }
}

struct SocketLease {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl SocketLease {
    fn capture(path: &Path) -> Result<Self, ServerFault> {
        let metadata = fs::symlink_metadata(path).map_err(|_| ServerFault::SocketIo)?;
        if !metadata.file_type().is_socket() {
            return Err(ServerFault::SocketIo);
        }
        Ok(Self {
            path: path.to_owned(),
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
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
