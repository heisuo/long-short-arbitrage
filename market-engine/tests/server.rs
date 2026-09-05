#![cfg(unix)]

use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use market_engine::{
    Fixed18,
    engine::FillUpdate,
    protocol::{
        CandidatePrepared, ClientFrame, ClientMessage, EngineFrame, EngineMessage, FrameHeader,
        RecoveryRequired, ResnapshotRequest, decode_frame, encode_frame,
    },
    server::{
        EvaluationMode, GateConnection, GateConnector, GateTransportMessage, ServerConfig,
        ServerFault, run_with_connector, run_with_connector_and_shutdown,
    },
    state::{
        ContractMetadataSnapshot, CycleTrackerSnapshot, PositionSnapshot, RunTrackerSnapshot,
        SideCycleSnapshot, StateSnapshot, StrategyRunSnapshot, StrategySymbolSnapshot,
        TakeProfitTierSnapshot, VirtualBatchSnapshot,
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    sync::{Barrier, Mutex, mpsc},
};
use tokio_util::sync::CancellationToken;

fn fixed(value: &str) -> Fixed18 {
    Fixed18::parse(value).unwrap()
}

fn snapshot(generation: &str, with_position: bool) -> StateSnapshot {
    StateSnapshot {
        engine_generation: generation.to_owned(),
        strategy_group_id: 1,
        config_version: 1,
        state_version: 1,
        group_status: "running".to_owned(),
        cross_symbol_aggregate_enabled: false,
        desired_contracts: vec!["SOXL_USDT".to_owned()],
        replenishment_rules: vec![],
        take_profit_tiers: [
            (1, "1.5", "15"),
            (2, "2.2", "10"),
            (3, "3.5", "10"),
            (4, "4", "10"),
        ]
        .into_iter()
        .map(|(tier_no, activation, drawdown)| TakeProfitTierSnapshot {
            id: tier_no,
            tier_no: tier_no as u8,
            activation_profit_rate: fixed(activation),
            peak_drawdown_rate: fixed(drawdown),
        })
        .collect(),
        symbols: vec![StrategySymbolSnapshot {
            id: 1,
            strategy_id: 11,
            contract: "SOXL_USDT".to_owned(),
            lifecycle_state: "running".to_owned(),
            direction: "long".to_owned(),
            cycle_mode: "cycle".to_owned(),
            leverage: fixed("5"),
            base_margin_usdt: fixed("30"),
            opening_double_enabled: false,
            cross_first_order_aggregate_enabled: false,
            first_order_share: fixed("0.10"),
            max_layers: 30,
            risk_warning_layer: 20,
            replenishment_enabled: true,
            source_enabled: true,
            target_enabled: true,
            version: 1,
        }],
        contracts: vec![ContractMetadataSnapshot {
            id: 1,
            contract: "SOXL_USDT".to_owned(),
            status: "trading".to_owned(),
            multiplier: fixed("1"),
            quantity_min: fixed("1"),
            quantity_max: Some(fixed("1000")),
            quantity_step: fixed("1"),
            price_step: fixed("0.01"),
            leverage_max: fixed("5"),
            contract_revision: None,
        }],
        runs: vec![StrategyRunSnapshot {
            id: 101,
            symbol_id: 1,
            strategy_id: 11,
            contract: "SOXL_USDT".to_owned(),
            status: "running".to_owned(),
            desired_state: "running".to_owned(),
            position_version: 1,
        }],
        cycles: vec![SideCycleSnapshot {
            id: 201,
            run_id: 101,
            side: "long".to_owned(),
            cycle_no: 1,
            status: if with_position { "running" } else { "opening" }.to_owned(),
            next_layer: if with_position { 2 } else { 1 },
            last_fill_price: with_position.then(|| fixed("100")),
            armed: false,
            extremum_price: None,
            peak_profit_rate: fixed("0"),
            active_tier: None,
            version: 1,
        }],
        run_trackers: vec![RunTrackerSnapshot {
            id: 251,
            run_id: 101,
            command_kind: "start".to_owned(),
            command_sequence: 1,
            risk_action: "normal".to_owned(),
            consecutive_rest_failures: 0,
            cross_first_order_aggregate_status: "disabled".to_owned(),
            last_market_at_ms: None,
            version: 1,
        }],
        cycle_trackers: vec![CycleTrackerSnapshot {
            id: 301,
            cycle_id: 201,
            replenishment_armed: false,
            replenishment_target_price: None,
            active_tier_snapshot: None,
            take_profit_target_price: None,
            base_exit_entitlement_carry: fixed("0"),
            rolling_base_batch_id: with_position.then_some(401),
            rolling_base_reference_quantity: with_position.then(|| fixed("1")),
            rolling_base_reference_average_price: with_position.then(|| fixed("100")),
            rolling_base_refill_order_id: None,
            rolling_base_reference_version: 1,
            last_market_at_ms: None,
            version: 1,
        }],
        positions: vec![PositionSnapshot {
            id: 101,
            run_id: 101,
            contract: "SOXL_USDT".to_owned(),
            position_version: 1,
            local_long_size: if with_position {
                fixed("1")
            } else {
                fixed("0")
            },
            local_long_average_price: with_position.then(|| fixed("100")),
            local_short_size: fixed("0"),
            local_short_average_price: None,
            gate_observation_id: Some(501),
            gate_long_size: Some(if with_position {
                fixed("1")
            } else {
                fixed("0")
            }),
            gate_long_entry_price: with_position.then(|| fixed("100")),
            gate_short_size: Some(fixed("0")),
            gate_short_entry_price: None,
        }],
        virtual_batches: if with_position {
            vec![VirtualBatchSnapshot {
                id: 401,
                cycle_id: 201,
                sequence_no: 1,
                layer_no: 0,
                source_order_id: 601,
                original_quantity: fixed("1"),
                remaining_quantity: fixed("1"),
                average_price: fixed("100"),
            }]
        } else {
            vec![]
        },
        pending_order_locks: vec![],
        same_symbol_aggregate_groups: vec![],
        same_symbol_allocations: vec![],
        target_selections: vec![],
        cross_symbol_aggregate_groups: vec![],
        cross_symbol_legs: vec![],
        cross_symbol_allocations: vec![],
        quantity_locks: vec![],
        aggregate_dependencies: vec![],
    }
}

fn header(message_no: u128) -> FrameHeader {
    FrameHeader {
        protocol_version: 1,
        engine_generation: "gen-1".to_owned(),
        strategy_group_id: 1,
        message_id: format!("00000000-0000-0000-0000-{message_no:012x}"),
        sent_at: 1_786_330_923_223,
    }
}

fn ack(event: &str, status: &str) -> String {
    ack_contracts(event, status, &["SOXL_USDT"])
}

fn ack_contracts(event: &str, status: &str, contracts: &[&str]) -> String {
    let mut value = serde_json::json!({
        "time": 1_786_330_923,
        "time_ms": 1_786_330_923_223_u64,
        "conn_id": "0123456789abcdef",
        "trace_id": "0123456789abcdef0123456789abcdef",
        "channel": "futures.book_ticker",
        "event": event,
        "payload": contracts,
        "result": {"status": status}
    });
    if status == "fail" {
        value["error"] = serde_json::json!({"code": 2, "message": "rejected"});
    }
    value.to_string()
}

fn bbo(bid: &str, ask: &str, update_id: u64) -> String {
    bbo_contract("SOXL_USDT", bid, ask, update_id)
}

fn bbo_contract(contract: &str, bid: &str, ask: &str, update_id: u64) -> String {
    serde_json::json!({
        "time": 1_786_330_923,
        "time_ms": 1_786_330_923_223_u64,
        "channel": "futures.book_ticker",
        "event": "update",
        "result": {
            "t": 1_786_330_923_223_u64,
            "u": update_id,
            "s": contract,
            "b": bid,
            "B": "2.5",
            "a": ask,
            "A": "3.5"
        }
    })
    .to_string()
}

fn empty_book(update_id: u64) -> String {
    serde_json::json!({
        "time": 1_786_330_923,
        "time_ms": 1_786_330_923_223_u64,
        "channel": "futures.book_ticker",
        "event": "update",
        "result": {
            "t": 1_786_330_923_223_u64,
            "u": update_id,
            "s": "SOXL_USDT",
            "b": "",
            "B": "0",
            "a": "101",
            "A": "3.5"
        }
    })
    .to_string()
}

fn add_empty_contract(state: &mut StateSnapshot, contract: &str, offset: u64) {
    state.desired_contracts.push(contract.to_owned());
    state.desired_contracts.sort();
    let mut symbol = state.symbols[0].clone();
    symbol.id = 1 + offset;
    symbol.contract = contract.to_owned();
    state.symbols.push(symbol);
    let mut metadata = state.contracts[0].clone();
    metadata.id = 1 + offset;
    metadata.contract = contract.to_owned();
    state.contracts.push(metadata);
    let mut run = state.runs[0].clone();
    run.id = 101 + offset;
    run.symbol_id = 1 + offset;
    run.contract = contract.to_owned();
    state.runs.push(run);
    let mut cycle = state.cycles[0].clone();
    cycle.id = 201 + offset;
    cycle.run_id = 101 + offset;
    cycle.status = "opening".to_owned();
    cycle.next_layer = 1;
    cycle.last_fill_price = None;
    state.cycles.push(cycle);
    let mut run_tracker = state.run_trackers[0].clone();
    run_tracker.id = 251 + offset;
    run_tracker.run_id = 101 + offset;
    state.run_trackers.push(run_tracker);
    let mut cycle_tracker = state.cycle_trackers[0].clone();
    cycle_tracker.id = 301 + offset;
    cycle_tracker.cycle_id = 201 + offset;
    cycle_tracker.rolling_base_batch_id = None;
    cycle_tracker.rolling_base_reference_quantity = None;
    cycle_tracker.rolling_base_reference_average_price = None;
    state.cycle_trackers.push(cycle_tracker);
    let mut position = state.positions[0].clone();
    position.id = 101 + offset;
    position.run_id = 101 + offset;
    position.contract = contract.to_owned();
    position.local_long_size = fixed("0");
    position.local_long_average_price = None;
    position.gate_observation_id = Some(501 + offset);
    position.gate_long_size = Some(fixed("0"));
    position.gate_long_entry_price = None;
    state.positions.push(position);
}

fn add_empty_btc(state: &mut StateSnapshot) {
    add_empty_contract(state, "BTC_USDT", 1);
}

fn filled_snapshot_after_initial() -> StateSnapshot {
    let mut state = snapshot("gen-1", false);
    state.state_version = 2;
    state.runs[0].position_version = 2;
    state.cycles[0].status = "running".to_owned();
    state.cycles[0].next_layer = 2;
    state.cycles[0].last_fill_price = Some(fixed("100"));
    state.cycles[0].version = 2;
    state.cycle_trackers[0].version = 2;
    state.positions[0].position_version = 2;
    state.positions[0].local_long_size = fixed("1");
    state.positions[0].local_long_average_price = Some(fixed("100"));
    state.positions[0].gate_long_size = Some(fixed("1"));
    state.positions[0].gate_long_entry_price = Some(fixed("100"));
    state.virtual_batches = vec![VirtualBatchSnapshot {
        id: 401,
        cycle_id: 201,
        sequence_no: 1,
        layer_no: 0,
        source_order_id: 601,
        original_quantity: fixed("1"),
        remaining_quantity: fixed("1"),
        average_price: fixed("100"),
    }];
    state
}

struct FakeConnection {
    inbound: mpsc::Receiver<GateTransportMessage>,
    outbound: mpsc::Sender<GateTransportMessage>,
    malformed_receive_barrier: Option<Arc<Barrier>>,
}

#[async_trait]
impl GateConnection for FakeConnection {
    async fn send(&mut self, message: GateTransportMessage) -> Result<(), ServerFault> {
        self.outbound
            .send(message)
            .await
            .map_err(|_| ServerFault::GateDisconnected)
    }

    async fn receive(&mut self) -> Result<GateTransportMessage, ServerFault> {
        let message = self
            .inbound
            .recv()
            .await
            .ok_or(ServerFault::GateDisconnected)?;
        if matches!(&message, GateTransportMessage::Text(value) if value == "{malformed")
            && let Some(barrier) = self.malformed_receive_barrier.take()
        {
            barrier.wait().await;
        }
        Ok(message)
    }
}

#[derive(Clone)]
struct FakeConnector {
    connections: Arc<Mutex<VecDeque<FakeConnection>>>,
}

#[async_trait]
impl GateConnector for FakeConnector {
    async fn connect(&self) -> Result<Box<dyn GateConnection>, ServerFault> {
        self.connections
            .lock()
            .await
            .pop_front()
            .map(|connection| Box::new(connection) as Box<dyn GateConnection>)
            .ok_or(ServerFault::GateDisconnected)
    }
}

#[derive(Clone, Copy)]
struct PanickingConnector;

#[async_trait]
impl GateConnector for PanickingConnector {
    async fn connect(&self) -> Result<Box<dyn GateConnection>, ServerFault> {
        panic!("injected Gate connector panic")
    }
}

struct FakeGate {
    connector: FakeConnector,
    inbound: mpsc::Sender<GateTransportMessage>,
    outbound: mpsc::Receiver<GateTransportMessage>,
}

fn fake_gate() -> FakeGate {
    let (inbound_tx, inbound_rx) = mpsc::channel(32);
    let (outbound_tx, outbound_rx) = mpsc::channel(32);
    FakeGate {
        connector: FakeConnector {
            connections: Arc::new(Mutex::new(VecDeque::from([FakeConnection {
                inbound: inbound_rx,
                outbound: outbound_tx,
                malformed_receive_barrier: None,
            }]))),
        },
        inbound: inbound_tx,
        outbound: outbound_rx,
    }
}

struct FakeGateHandle {
    inbound: mpsc::Sender<GateTransportMessage>,
    outbound: mpsc::Receiver<GateTransportMessage>,
}

fn fake_gate_connections(count: usize) -> (FakeConnector, Vec<FakeGateHandle>) {
    let mut connections = VecDeque::new();
    let mut handles = Vec::new();
    for _ in 0..count {
        let (inbound_tx, inbound_rx) = mpsc::channel(32);
        let (outbound_tx, outbound_rx) = mpsc::channel(32);
        connections.push_back(FakeConnection {
            inbound: inbound_rx,
            outbound: outbound_tx,
            malformed_receive_barrier: None,
        });
        handles.push(FakeGateHandle {
            inbound: inbound_tx,
            outbound: outbound_rx,
        });
    }
    (
        FakeConnector {
            connections: Arc::new(Mutex::new(connections)),
        },
        handles,
    )
}

fn fake_gate_with_malformed_receive_barrier(barrier: Arc<Barrier>) -> FakeGate {
    let (inbound_tx, inbound_rx) = mpsc::channel(32);
    let (outbound_tx, outbound_rx) = mpsc::channel(32);
    FakeGate {
        connector: FakeConnector {
            connections: Arc::new(Mutex::new(VecDeque::from([FakeConnection {
                inbound: inbound_rx,
                outbound: outbound_tx,
                malformed_receive_barrier: Some(barrier),
            }]))),
        },
        inbound: inbound_tx,
        outbound: outbound_rx,
    }
}

fn socket_path(label: &str) -> PathBuf {
    let parent = std::env::temp_dir().join(format!(
        "market-engine-{label}-{}-{}",
        std::process::id(),
        header(99).sent_at
    ));
    std::fs::create_dir_all(&parent).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    parent.join("market-engine.sock")
}

fn config(path: &Path) -> ServerConfig {
    ServerConfig {
        socket_path: path.to_owned(),
        evaluation_mode: EvaluationMode::MicroBatch,
        market_buffer_capacity: 16,
        control_queue_capacity: 16,
        candidate_queue_capacity: 16,
        health_interval: Duration::from_millis(200),
        ping_interval: Duration::from_secs(5),
        ping_timeout: Duration::from_secs(10),
    }
}

#[test]
fn evaluation_mode_is_explicit_and_defaults_to_event_driven() {
    assert_eq!(
        ServerConfig::default().evaluation_mode,
        EvaluationMode::EventDriven
    );
    assert_eq!(
        EvaluationMode::parse("event_driven"),
        Ok(EvaluationMode::EventDriven)
    );
    assert_eq!(
        EvaluationMode::parse("micro_batch"),
        Ok(EvaluationMode::MicroBatch)
    );
    assert_eq!(
        EvaluationMode::parse("EVENT_DRIVEN"),
        Err(ServerFault::InvalidConfig)
    );
}

async fn connect(path: &Path) -> UnixStream {
    for _ in 0..100 {
        match UnixStream::connect(path).await {
            Ok(stream) => return stream,
            Err(_) => tokio::time::sleep(Duration::from_millis(2)).await,
        }
    }
    panic!("server did not bind {}", path.display());
}

async fn write_frame(stream: &mut UnixStream, frame: &ClientFrame) {
    stream
        .write_all(&encode_frame(frame).unwrap())
        .await
        .unwrap();
}

async fn read_frame(stream: &mut UnixStream) -> EngineFrame {
    tokio::time::timeout(Duration::from_secs(2), async {
        let length = stream.read_u32().await.unwrap() as usize;
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await.unwrap();
        decode_frame(&body).unwrap()
    })
    .await
    .unwrap()
}

async fn send_handshake(stream: &mut UnixStream, state: StateSnapshot) {
    write_frame(
        stream,
        &ClientFrame {
            header: header(1),
            message: ClientMessage::Hello(serde_json::json!({})),
        },
    )
    .await;
    write_frame(
        stream,
        &ClientFrame {
            header: header(2),
            message: ClientMessage::StateSnapshot(Box::new(state)),
        },
    )
    .await;
}

async fn acknowledge_and_quote(gate: &mut FakeGate, bid: &str, ask: &str) {
    let request = gate.outbound.recv().await.unwrap();
    let GateTransportMessage::Text(request) = request else {
        panic!("expected subscription request");
    };
    let request: serde_json::Value = serde_json::from_str(&request).unwrap();
    assert_eq!(request["channel"], "futures.book_ticker");
    assert_eq!(request["event"], "subscribe");
    assert_eq!(request["payload"], serde_json::json!(["SOXL_USDT"]));
    gate.inbound
        .send(GateTransportMessage::Text(ack("subscribe", "success")))
        .await
        .unwrap();
    gate.inbound
        .send(GateTransportMessage::Text(bbo(bid, ask, 1)))
        .await
        .unwrap();
}

async fn next_message(stream: &mut UnixStream, wanted: &str) -> EngineFrame {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let frame = read_frame(stream).await;
            let matches = matches!(
                (&frame.message, wanted),
                (EngineMessage::EngineReady(_), "engine_ready")
                    | (EngineMessage::OrderCandidate(_), "order_candidate")
                    | (EngineMessage::EngineHealth(_), "engine_health")
                    | (EngineMessage::ResnapshotRequired(_), "resnapshot_required")
                    | (
                        EngineMessage::CandidatePreparedAccepted(_),
                        "candidate_prepared_accepted"
                    )
                    | (EngineMessage::FillAccepted(_), "fill_accepted")
            );
            if matches {
                return frame;
            }
        }
    })
    .await
    .expect("wanted engine frame was not emitted")
}

async fn typed_resnapshot_before_reason_health(
    stream: &mut UnixStream,
    expected_reason: &str,
) -> ResnapshotRequest {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match read_frame(stream).await.message {
                EngineMessage::ResnapshotRequired(request) => {
                    assert_eq!(request.reason, expected_reason);
                    return *request;
                }
                EngineMessage::EngineHealth(payload)
                    if payload["resnapshot_reason"].as_str() == Some(expected_reason) =>
                {
                    panic!("health exposed {expected_reason} before its typed resnapshot request");
                }
                _ => {}
            }
        }
    })
    .await
    .expect("typed resnapshot request was not emitted")
}

async fn reason_health_after_typed_without_duplicate(
    stream: &mut UnixStream,
    expected_reason: &str,
) {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match read_frame(stream).await.message {
                EngineMessage::ResnapshotRequired(request) => panic!(
                    "duplicate typed resnapshot request {} for {expected_reason}",
                    request.request_id
                ),
                EngineMessage::EngineHealth(payload) => {
                    assert_eq!(
                        payload["resnapshot_reason"].as_str(),
                        Some(expected_reason),
                        "stale health followed the typed resnapshot request"
                    );
                    return;
                }
                _ => {}
            }
        }
    })
    .await
    .expect("health did not expose the published resnapshot reason");
}

async fn trigger_fill_version_gap(
    control: &mut UnixStream,
    gate: &mut FakeGate,
) -> market_engine::protocol::ResnapshotRequest {
    gate.inbound
        .send(GateTransportMessage::Text(bbo("100", "101", 2)))
        .await
        .unwrap();
    let candidate = next_message(control, "order_candidate")
        .await
        .order_candidate()
        .clone();
    write_frame(
        control,
        &ClientFrame {
            header: header(3),
            message: ClientMessage::CandidatePrepared(CandidatePrepared {
                candidate_id: candidate.candidate_id.clone(),
                trigger_identity: candidate.trigger_identity,
                intent_id: "intent-version-gap".to_owned(),
                aggregate_allocations: vec![],
            }),
        },
    )
    .await;
    let update = FillUpdate::version_only(
        "gen-1",
        &candidate.candidate_id,
        "intent-version-gap",
        101,
        3,
        2,
        true,
    );
    let mut payload = serde_json::to_value(update).unwrap();
    payload.as_object_mut().unwrap().remove("engine_generation");
    payload.as_object_mut().unwrap().insert(
        "outcome_identity".to_owned(),
        serde_json::json!("order:version-gap:cumulative:1:terminal:1"),
    );
    write_frame(
        control,
        &ClientFrame {
            header: header(4),
            message: ClientMessage::ApplyFill(payload),
        },
    )
    .await;
    let request = typed_resnapshot_before_reason_health(control, "version_gap").await;
    assert_eq!(request.reason, "version_gap");
    request
}

async fn assert_no_candidate_for(stream: &mut UnixStream, duration: Duration) {
    let deadline = tokio::time::Instant::now() + duration;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return;
        }
        match tokio::time::timeout(remaining, read_frame(stream)).await {
            Err(_) => return,
            Ok(frame) => {
                assert!(
                    !matches!(frame.message, EngineMessage::OrderCandidate(_)),
                    "candidate was published before a post-ready trigger"
                );
            }
        }
    }
}

#[tokio::test]
async fn full_handshake_requires_ack_and_fresh_bbo_then_disconnect_stops_server() {
    let path = socket_path("ready");
    let mut gate = fake_gate();
    let task = tokio::spawn(run_with_connector(
        config(&path),
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", true)).await;

    assert!(
        tokio::time::timeout(Duration::from_millis(30), read_frame(&mut control))
            .await
            .is_err()
    );
    acknowledge_and_quote(&mut gate, "100", "101").await;

    let ready = next_message(&mut control, "engine_ready").await;
    let EngineMessage::EngineReady(payload) = ready.message else {
        unreachable!();
    };
    assert_eq!(
        payload["desired_contracts"],
        serde_json::json!(["SOXL_USDT"])
    );
    assert_eq!(payload["ws_generation"], 1);

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
    assert!(!path.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn control_resnapshot_is_typed_before_short_interval_health_exposes_reason() {
    let path = socket_path("control-resnapshot-publication");
    let mut gate = fake_gate();
    let mut server_config = config(&path);
    server_config.health_interval = Duration::from_millis(1);
    let task = tokio::spawn(run_with_connector(
        server_config,
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", false)).await;
    acknowledge_and_quote(&mut gate, "99", "100").await;
    let _ = next_message(&mut control, "engine_ready").await;

    tokio::time::sleep(Duration::from_millis(20)).await;
    let request = trigger_fill_version_gap(&mut control, &mut gate).await;
    assert_eq!(request.reason, "version_gap");
    reason_health_after_typed_without_duplicate(&mut control, "version_gap").await;

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test]
async fn fill_version_gap_never_acknowledges_the_durable_outcome() {
    let path = socket_path("fill-version-gap-no-ack");
    let mut gate = fake_gate();
    let task = tokio::spawn(run_with_connector(
        config(&path),
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", false)).await;
    acknowledge_and_quote(&mut gate, "99", "100").await;
    let _ = next_message(&mut control, "engine_ready").await;

    let request = trigger_fill_version_gap(&mut control, &mut gate).await;
    assert_eq!(request.reason, "version_gap");
    let deadline = tokio::time::Instant::now() + Duration::from_millis(150);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        match tokio::time::timeout(remaining, read_frame(&mut control)).await {
            Err(_) => break,
            Ok(frame) => assert!(
                !matches!(frame.message, EngineMessage::FillAccepted(_)),
                "version-gap ApplyFill acknowledged an unapplied durable outcome"
            ),
        }
    }

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_resnapshot_is_typed_before_short_interval_health_exposes_reason() {
    let path = socket_path("batch-resnapshot-publication");
    let mut gate = fake_gate();
    let mut server_config = config(&path);
    server_config.health_interval = Duration::from_millis(1);
    let task = tokio::spawn(run_with_connector(
        server_config,
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", false)).await;
    acknowledge_and_quote(&mut gate, "10000", "10001").await;
    let _ = next_message(&mut control, "engine_ready").await;

    tokio::time::sleep(Duration::from_millis(20)).await;
    gate.inbound
        .send(GateTransportMessage::Text(bbo("10001", "10002", 2)))
        .await
        .unwrap();
    let request = typed_resnapshot_before_reason_health(&mut control, "domain_fault").await;
    assert_eq!(request.reason, "domain_fault");
    reason_health_after_typed_without_duplicate(&mut control, "domain_fault").await;

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test]
async fn pre_ready_quote_seeds_the_engine_without_triggering_until_a_later_bbo() {
    let path = socket_path("candidate");
    let mut gate = fake_gate();
    let task = tokio::spawn(run_with_connector(
        config(&path),
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", false)).await;
    acknowledge_and_quote(&mut gate, "100", "101").await;

    let ready = next_message(&mut control, "engine_ready").await;
    assert!(matches!(ready.message, EngineMessage::EngineReady(_)));
    assert_no_candidate_for(&mut control, Duration::from_millis(150)).await;
    gate.inbound
        .send(GateTransportMessage::Text(bbo("101", "102", 2)))
        .await
        .unwrap();
    let candidate = next_message(&mut control, "order_candidate").await;
    assert_eq!(candidate.order_candidate().purpose, "initial");
    assert_eq!(candidate.order_candidate().contract, "SOXL_USDT");

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test]
async fn default_mode_candidate_does_not_wait_for_the_micro_batch_timer() {
    let path = socket_path("event-driven-candidate");
    let mut gate = fake_gate();
    let server_config = ServerConfig {
        socket_path: path.clone(),
        ..ServerConfig::default()
    };
    let task = tokio::spawn(run_with_connector(
        server_config,
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", false)).await;
    acknowledge_and_quote(&mut gate, "100", "101").await;
    let _ = next_message(&mut control, "engine_ready").await;

    gate.inbound
        .send(GateTransportMessage::Text(bbo("101", "102", 2)))
        .await
        .unwrap();
    let candidate = tokio::time::timeout(
        Duration::from_millis(50),
        next_message(&mut control, "order_candidate"),
    )
    .await
    .expect("event-driven candidate waited for a micro-batch timer");
    assert_eq!(candidate.order_candidate().quote_sequence, 2);

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test]
async fn three_contracts_seed_quiet_quotes_and_ready_precedes_the_first_candidate() {
    let path = socket_path("three-seeded");
    let mut gate = fake_gate();
    let task = tokio::spawn(run_with_connector(
        config(&path),
        Arc::new(gate.connector.clone()),
    ));
    let mut state = snapshot("gen-1", false);
    add_empty_contract(&mut state, "BTC_USDT", 1);
    add_empty_contract(&mut state, "ETH_USDT", 2);
    let mut control = connect(&path).await;
    send_handshake(&mut control, state).await;

    let request = gate.outbound.recv().await.unwrap();
    let GateTransportMessage::Text(request) = request else {
        panic!("expected subscription request");
    };
    let request: serde_json::Value = serde_json::from_str(&request).unwrap();
    assert_eq!(
        request["payload"],
        serde_json::json!(["BTC_USDT", "ETH_USDT", "SOXL_USDT"])
    );
    gate.inbound
        .send(GateTransportMessage::Text(ack_contracts(
            "subscribe",
            "success",
            &["BTC_USDT", "ETH_USDT", "SOXL_USDT"],
        )))
        .await
        .unwrap();
    gate.inbound
        .send(GateTransportMessage::Text(bbo_contract(
            "BTC_USDT", "100", "101", 1,
        )))
        .await
        .unwrap();
    gate.inbound
        .send(GateTransportMessage::Text(bbo_contract(
            "ETH_USDT", "100", "101", 2,
        )))
        .await
        .unwrap();
    gate.inbound
        .send(GateTransportMessage::Text(bbo("100", "101", 3)))
        .await
        .unwrap();

    loop {
        let frame = read_frame(&mut control).await;
        match frame.message {
            EngineMessage::EngineReady(payload) => {
                assert_eq!(payload["ws_generation"], 1);
                break;
            }
            EngineMessage::OrderCandidate(_) => {
                panic!("candidate overtook EngineReady on the critical output stream")
            }
            _ => {}
        }
    }
    assert_no_candidate_for(&mut control, Duration::from_millis(150)).await;
    gate.inbound
        .send(GateTransportMessage::Text(bbo("101", "102", 4)))
        .await
        .unwrap();
    let candidate = next_message(&mut control, "order_candidate").await;
    assert_eq!(candidate.order_candidate().contract, "SOXL_USDT");

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test]
async fn duplicate_control_message_id_is_a_fatal_protocol_error() {
    let path = socket_path("duplicate");
    let gate = fake_gate();
    let task = tokio::spawn(run_with_connector(config(&path), Arc::new(gate.connector)));
    let mut control = connect(&path).await;
    let hello = ClientFrame {
        header: header(1),
        message: ClientMessage::Hello(serde_json::json!({})),
    };
    write_frame(&mut control, &hello).await;
    write_frame(&mut control, &hello).await;

    assert_eq!(task.await.unwrap(), Err(ServerFault::DuplicateControlFrame));
    assert!(!path.exists());
}

#[tokio::test]
async fn bounded_control_reader_fails_closed_when_handler_queue_overflows() {
    let path = socket_path("control-overflow");
    let gate = fake_gate();
    let mut server_config = config(&path);
    server_config.control_queue_capacity = 1;
    let task = tokio::spawn(run_with_connector(server_config, Arc::new(gate.connector)));
    let mut control = connect(&path).await;
    let mut burst = Vec::new();
    for index in 1..=64 {
        burst.extend_from_slice(
            &encode_frame(&ClientFrame {
                header: header(index),
                message: ClientMessage::Hello(serde_json::json!({})),
            })
            .unwrap(),
        );
    }
    control.write_all(&burst).await.unwrap();

    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlQueueOverflow));
    assert!(!path.exists());
}

#[tokio::test]
async fn malformed_frame_fails_closed_and_removes_the_owned_socket() {
    let path = socket_path("malformed");
    let gate = fake_gate();
    let task = tokio::spawn(run_with_connector(config(&path), Arc::new(gate.connector)));
    let mut control = connect(&path).await;
    control.write_u32(2).await.unwrap();
    control.write_all(b"{}").await.unwrap();

    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlProtocol));
    assert!(!path.exists());
}

#[tokio::test]
async fn injected_shutdown_closes_listener_and_client_and_same_path_restarts() {
    let path = socket_path("shutdown-restart");
    for connect_client in [false, true] {
        let gate = fake_gate();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(run_with_connector_and_shutdown(
            config(&path),
            Arc::new(gate.connector),
            shutdown.clone(),
        ));
        for _ in 0..100 {
            if path.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(path.exists());
        let control = if connect_client {
            Some(connect(&path).await)
        } else {
            None
        };
        shutdown.cancel();
        assert_eq!(task.await.unwrap(), Ok(()));
        assert!(!path.exists());
        drop(control);
    }
}

#[tokio::test]
async fn spawned_process_sigterm_removes_owned_socket_and_restarts_same_path() {
    let path = socket_path("sigterm-process");
    for _ in 0..2 {
        let mut child = Command::new(env!("CARGO_BIN_EXE_market-engine"))
            .env("MARKET_ENGINE_SOCKET_PATH", &path)
            .spawn()
            .unwrap();
        for _ in 0..200 {
            if path.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(path.exists());
        assert!(
            Command::new("kill")
                .arg("-TERM")
                .arg(child.id().to_string())
                .status()
                .unwrap()
                .success()
        );
        assert!(child.wait().unwrap().success());
        assert!(!path.exists());
    }
}

#[tokio::test(start_paused = true)]
async fn malformed_gate_frame_racing_a_buffered_trigger_publishes_no_candidate_after_fault() {
    let path = socket_path("gate-fault-race");
    let fault_barrier = Arc::new(Barrier::new(2));
    let mut gate = fake_gate_with_malformed_receive_barrier(Arc::clone(&fault_barrier));
    let task = tokio::spawn(run_with_connector(
        config(&path),
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", false)).await;
    acknowledge_and_quote(&mut gate, "100", "101").await;
    let _ = next_message(&mut control, "engine_ready").await;

    gate.inbound
        .send(GateTransportMessage::Text(bbo("101", "102", 2)))
        .await
        .unwrap();
    gate.inbound
        .send(GateTransportMessage::Text("{malformed".to_owned()))
        .await
        .unwrap();
    // The fake receiver only reaches this barrier after returning the trigger
    // BBO to Gate ingestion. Paused time prevents the 100 ms batch tick from
    // advancing while the malformed frame and the buffered trigger are raced.
    fault_barrier.wait().await;

    assert_eq!(task.await.unwrap(), Err(ServerFault::GateProtocol));
    loop {
        let length = match tokio::time::timeout(Duration::from_millis(50), control.read_u32()).await
        {
            Ok(Ok(length)) => length as usize,
            Ok(Err(_)) | Err(_) => break,
        };
        let mut body = vec![0; length];
        control.read_exact(&mut body).await.unwrap();
        let frame: EngineFrame = decode_frame(&body).unwrap();
        assert!(
            !matches!(frame.message, EngineMessage::OrderCandidate(_)),
            "candidate remained publishable after the Gate fault"
        );
    }
    assert!(!path.exists());
}

#[tokio::test]
async fn subscription_rejection_fails_closed_without_readiness() {
    let path = socket_path("ack-reject");
    let mut gate = fake_gate();
    let task = tokio::spawn(run_with_connector(
        config(&path),
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", true)).await;
    let _ = gate.outbound.recv().await.unwrap();
    gate.inbound
        .send(GateTransportMessage::Text(ack("subscribe", "fail")))
        .await
        .unwrap();

    assert_eq!(task.await.unwrap(), Err(ServerFault::GateSubscription));
    assert!(!path.exists());
}

#[tokio::test]
async fn market_buffer_overflow_is_fatal_and_never_overwrites_an_event() {
    let path = socket_path("overflow");
    let mut gate = fake_gate();
    let mut server_config = config(&path);
    server_config.market_buffer_capacity = 1;
    let task = tokio::spawn(run_with_connector(
        server_config,
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", true)).await;
    let _ = gate.outbound.recv().await.unwrap();
    gate.inbound
        .send(GateTransportMessage::Text(ack("subscribe", "success")))
        .await
        .unwrap();
    gate.inbound
        .send(GateTransportMessage::Text(bbo("100", "101", 1)))
        .await
        .unwrap();
    gate.inbound
        .send(GateTransportMessage::Text(bbo("101", "102", 2)))
        .await
        .unwrap();
    gate.inbound
        .send(GateTransportMessage::Text(bbo("102", "103", 3)))
        .await
        .unwrap();

    assert_eq!(task.await.unwrap(), Err(ServerFault::MarketBufferOverflow));
    assert!(!path.exists());
}

#[tokio::test]
async fn cleanup_does_not_remove_a_path_replaced_after_bind() {
    let path = socket_path("ownership");
    let gate = fake_gate();
    let task = tokio::spawn(run_with_connector(config(&path), Arc::new(gate.connector)));
    let control = connect(&path).await;
    std::fs::remove_file(&path).unwrap();
    std::fs::write(&path, b"replacement").unwrap();
    drop(control);

    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
    assert_eq!(std::fs::read(&path).unwrap(), b"replacement");
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn supervised_task_panic_trips_the_latch_and_cleans_up_the_socket() {
    let path = socket_path("task-panic");
    let task = tokio::spawn(run_with_connector(
        config(&path),
        Arc::new(PanickingConnector),
    ));
    let _control = connect(&path).await;

    assert_eq!(task.await.unwrap(), Err(ServerFault::TaskPanicked));
    assert!(!path.exists());
}

#[tokio::test]
async fn skipped_config_version_emits_resnapshot_and_matching_full_snapshot_restores_readiness() {
    let path = socket_path("version-gap");
    let mut gate = fake_gate();
    let task = tokio::spawn(run_with_connector(
        config(&path),
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", true)).await;
    acknowledge_and_quote(&mut gate, "100", "101").await;
    let _ = next_message(&mut control, "engine_ready").await;

    let mut skipped = snapshot("gen-1", true);
    skipped.config_version = 3;
    skipped.state_version = 3;
    write_frame(
        &mut control,
        &ClientFrame {
            header: header(3),
            message: ClientMessage::ReplaceConfig(serde_json::to_value(skipped).unwrap()),
        },
    )
    .await;
    let resnapshot = next_message(&mut control, "resnapshot_required").await;
    let EngineMessage::ResnapshotRequired(request) = resnapshot.message else {
        unreachable!();
    };
    assert_eq!(request.reason, "version_gap");
    assert_eq!(request.expected_config_version, 1);
    assert_eq!(request.expected_state_version, 1);

    gate.inbound
        .send(GateTransportMessage::Text(bbo("101", "102", 2)))
        .await
        .unwrap();
    loop {
        let health = next_message(&mut control, "engine_health").await;
        let EngineMessage::EngineHealth(payload) = health.message else {
            unreachable!();
        };
        if payload["resnapshot_reason"] == "version_gap"
            && !payload["last_public_frame_at"].is_null()
        {
            break;
        }
    }

    write_frame(
        &mut control,
        &ClientFrame {
            header: header(4),
            message: ClientMessage::StateSnapshot(Box::new(snapshot("gen-1", true))),
        },
    )
    .await;
    loop {
        let frame = read_frame(&mut control).await;
        match frame.message {
            EngineMessage::EngineReady(_) => {
                panic!("pre-snapshot BBO incorrectly restored engine readiness")
            }
            EngineMessage::EngineHealth(payload)
                if payload["resnapshot_reason"].is_null()
                    && payload["gate_plan_epoch"] == payload["plan_epoch"] =>
            {
                break;
            }
            _ => {}
        }
    }
    gate.inbound
        .send(GateTransportMessage::Text(bbo("102", "103", 3)))
        .await
        .unwrap();
    let restored = next_message(&mut control, "engine_ready").await;
    let EngineMessage::EngineReady(payload) = restored.message else {
        unreachable!();
    };
    assert_eq!(payload["config_version"], 1);

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test]
async fn python_recovery_required_echoes_exact_floors_and_waits_for_engine_ready() {
    let path = socket_path("python-recovery-required");
    let mut gate = fake_gate();
    let task = tokio::spawn(run_with_connector(
        config(&path),
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", false)).await;
    acknowledge_and_quote(&mut gate, "100", "101").await;
    let _ = next_message(&mut control, "engine_ready").await;
    gate.inbound
        .send(GateTransportMessage::Text(bbo("101", "102", 2)))
        .await
        .unwrap();
    let pending_candidate = next_message(&mut control, "order_candidate")
        .await
        .order_candidate()
        .candidate_id
        .clone();
    let required = RecoveryRequired {
        request_id: "recovery:batch-7".to_owned(),
        reason: "private_event_recovery".to_owned(),
        engine_generation: "gen-1".to_owned(),
        strategy_group_id: 1,
        expected_config_version: 1,
        expected_state_version: 1,
    };
    write_frame(
        &mut control,
        &ClientFrame {
            header: header(3),
            message: ClientMessage::RecoveryRequired(required.clone()),
        },
    )
    .await;

    let request =
        typed_resnapshot_before_reason_health(&mut control, "private_event_recovery").await;
    assert_eq!(
        request,
        ResnapshotRequest {
            request_id: required.request_id,
            reason: required.reason,
            engine_generation: required.engine_generation,
            strategy_group_id: required.strategy_group_id,
            expected_config_version: required.expected_config_version,
            expected_state_version: required.expected_state_version,
            aggregate: None,
            transition: None,
        }
    );
    write_frame(
        &mut control,
        &ClientFrame {
            header: header(4),
            message: ClientMessage::StateSnapshot(Box::new(snapshot("gen-1", false))),
        },
    )
    .await;
    loop {
        match read_frame(&mut control).await.message {
            EngineMessage::EngineReady(_) => {
                panic!("pre-recovery BBO incorrectly restored engine readiness")
            }
            EngineMessage::EngineHealth(payload)
                if payload["resnapshot_reason"].is_null()
                    && payload["gate_plan_epoch"] == payload["plan_epoch"] =>
            {
                break;
            }
            _ => {}
        }
    }
    gate.inbound
        .send(GateTransportMessage::Text(bbo("102", "103", 3)))
        .await
        .unwrap();
    let ready = next_message(&mut control, "engine_ready").await;
    assert!(matches!(ready.message, EngineMessage::EngineReady(_)));

    write_frame(
        &mut control,
        &ClientFrame {
            header: header(5),
            message: ClientMessage::CandidateRejected(serde_json::json!({
                "candidate_id": pending_candidate,
                "intent_id": null
            })),
        },
    )
    .await;
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlState));
}

#[tokio::test]
async fn pending_resnapshot_folds_fifo_replace_config_before_full_recovery_snapshot() {
    let path = socket_path("pending-resnapshot-replace");
    let mut gate = fake_gate();
    let task = tokio::spawn(run_with_connector(
        config(&path),
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", false)).await;
    acknowledge_and_quote(&mut gate, "99", "100").await;
    let _ = next_message(&mut control, "engine_ready").await;

    let request = trigger_fill_version_gap(&mut control, &mut gate).await;
    assert_eq!(request.expected_config_version, 1);
    assert_eq!(request.expected_state_version, 1);
    let mut replacement = snapshot("gen-1", false);
    replacement.config_version = 2;
    replacement.state_version = 3;
    write_frame(
        &mut control,
        &ClientFrame {
            header: header(5),
            message: ClientMessage::ReplaceConfig(serde_json::to_value(&replacement).unwrap()),
        },
    )
    .await;
    write_frame(
        &mut control,
        &ClientFrame {
            header: header(6),
            message: ClientMessage::StateSnapshot(Box::new(replacement)),
        },
    )
    .await;

    loop {
        match read_frame(&mut control).await.message {
            EngineMessage::ResnapshotRequired(_) => {
                panic!("folded replace emitted a duplicate resnapshot request")
            }
            EngineMessage::EngineHealth(payload)
                if payload["resnapshot_reason"].is_null()
                    && payload["gate_plan_epoch"] == payload["plan_epoch"] =>
            {
                break;
            }
            _ => {}
        }
    }
    gate.inbound
        .send(GateTransportMessage::Text(bbo("101", "102", 3)))
        .await
        .unwrap();
    let ready = next_message(&mut control, "engine_ready").await;
    let EngineMessage::EngineReady(payload) = ready.message else {
        unreachable!();
    };
    assert_eq!(payload["config_version"], 2);
    assert_eq!(payload["state_version"], 3);

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test]
async fn pending_resnapshot_rejects_full_snapshot_below_folded_replace_floor() {
    let path = socket_path("pending-stale-floor");
    let mut gate = fake_gate();
    let task = tokio::spawn(run_with_connector(
        config(&path),
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", false)).await;
    acknowledge_and_quote(&mut gate, "99", "100").await;
    let _ = next_message(&mut control, "engine_ready").await;

    let _ = trigger_fill_version_gap(&mut control, &mut gate).await;
    let mut replacement = snapshot("gen-1", false);
    replacement.config_version = 2;
    replacement.state_version = 3;
    write_frame(
        &mut control,
        &ClientFrame {
            header: header(5),
            message: ClientMessage::ReplaceConfig(serde_json::to_value(replacement).unwrap()),
        },
    )
    .await;
    let mut stale = snapshot("gen-1", false);
    stale.config_version = 2;
    stale.state_version = 2;
    write_frame(
        &mut control,
        &ClientFrame {
            header: header(6),
            message: ClientMessage::StateSnapshot(Box::new(stale)),
        },
    )
    .await;

    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlState));
    assert!(!path.exists());
}

#[tokio::test]
async fn prepared_then_rejected_candidate_releases_the_frozen_trigger() {
    let path = socket_path("candidate-control");
    let mut gate = fake_gate();
    let task = tokio::spawn(run_with_connector(
        config(&path),
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", false)).await;
    acknowledge_and_quote(&mut gate, "100", "101").await;
    let _ = next_message(&mut control, "engine_ready").await;
    gate.inbound
        .send(GateTransportMessage::Text(bbo("101", "102", 2)))
        .await
        .unwrap();
    let first = next_message(&mut control, "order_candidate")
        .await
        .order_candidate()
        .clone();

    write_frame(
        &mut control,
        &ClientFrame {
            header: header(3),
            message: ClientMessage::CandidatePrepared(CandidatePrepared {
                candidate_id: first.candidate_id.clone(),
                trigger_identity: first.trigger_identity.clone(),
                intent_id: "intent-1".to_owned(),
                aggregate_allocations: vec![],
            }),
        },
    )
    .await;
    write_frame(
        &mut control,
        &ClientFrame {
            header: header(4),
            message: ClientMessage::CandidateRejected(serde_json::json!({
                "candidate_id": first.candidate_id,
                "intent_id": "intent-1"
            })),
        },
    )
    .await;
    gate.inbound
        .send(GateTransportMessage::Text(bbo("102", "103", 3)))
        .await
        .unwrap();

    let second = next_message(&mut control, "order_candidate").await;
    assert_eq!(second.order_candidate().purpose, "initial");
    assert_ne!(
        second.order_candidate().quote_sequence,
        first.quote_sequence
    );

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test]
async fn ping_timeout_reconnects_with_new_ws_generation_and_requires_resnapshot() {
    let path = socket_path("ping-timeout");
    let (connector, mut gates) = fake_gate_connections(2);
    let mut first_gate = gates.remove(0);
    let mut second_gate = gates.remove(0);
    let mut server_config = config(&path);
    server_config.ping_interval = Duration::from_millis(10);
    server_config.ping_timeout = Duration::from_millis(25);
    server_config.health_interval = Duration::from_millis(1);
    let task = tokio::spawn(run_with_connector(server_config, Arc::new(connector)));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", true)).await;

    let _ = first_gate.outbound.recv().await.unwrap();
    first_gate
        .inbound
        .send(GateTransportMessage::Text(ack("subscribe", "success")))
        .await
        .unwrap();
    first_gate
        .inbound
        .send(GateTransportMessage::Text(bbo("100", "101", 1)))
        .await
        .unwrap();
    let _ = next_message(&mut control, "engine_ready").await;

    let request = typed_resnapshot_before_reason_health(&mut control, "public_ws_reconnect").await;
    assert_eq!(request.reason, "public_ws_reconnect");
    reason_health_after_typed_without_duplicate(&mut control, "public_ws_reconnect").await;

    write_frame(
        &mut control,
        &ClientFrame {
            header: header(3),
            message: ClientMessage::StateSnapshot(Box::new(snapshot("gen-1", true))),
        },
    )
    .await;
    let request = second_gate.outbound.recv().await.unwrap();
    assert!(matches!(request, GateTransportMessage::Text(_)));
    second_gate
        .inbound
        .send(GateTransportMessage::Text(ack("subscribe", "success")))
        .await
        .unwrap();
    second_gate
        .inbound
        .send(GateTransportMessage::Text(bbo("100", "101", 1)))
        .await
        .unwrap();
    let ready = next_message(&mut control, "engine_ready").await;
    let EngineMessage::EngineReady(payload) = ready.message else {
        unreachable!();
    };
    assert_eq!(payload["ws_generation"], 2);

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test]
async fn documented_empty_book_reconnects_without_terminating_the_engine() {
    let path = socket_path("empty-book-reconnect");
    let (connector, mut gates) = fake_gate_connections(2);
    let mut first_gate = gates.remove(0);
    let mut second_gate = gates.remove(0);
    let task = tokio::spawn(run_with_connector(config(&path), Arc::new(connector)));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", true)).await;
    let request = first_gate.outbound.recv().await.unwrap();
    assert!(matches!(request, GateTransportMessage::Text(_)));
    first_gate
        .inbound
        .send(GateTransportMessage::Text(ack("subscribe", "success")))
        .await
        .unwrap();
    first_gate
        .inbound
        .send(GateTransportMessage::Text(bbo("100", "101", 1)))
        .await
        .unwrap();
    let _ = next_message(&mut control, "engine_ready").await;

    first_gate
        .inbound
        .send(GateTransportMessage::Text(empty_book(2)))
        .await
        .unwrap();
    let request = typed_resnapshot_before_reason_health(&mut control, "public_ws_reconnect").await;
    assert_eq!(request.reason, "public_ws_reconnect");
    write_frame(
        &mut control,
        &ClientFrame {
            header: header(3),
            message: ClientMessage::StateSnapshot(Box::new(snapshot("gen-1", true))),
        },
    )
    .await;
    let request = second_gate.outbound.recv().await.unwrap();
    assert!(matches!(request, GateTransportMessage::Text(_)));
    second_gate
        .inbound
        .send(GateTransportMessage::Text(ack("subscribe", "success")))
        .await
        .unwrap();
    second_gate
        .inbound
        .send(GateTransportMessage::Text(bbo("100", "101", 1)))
        .await
        .unwrap();
    let ready = next_message(&mut control, "engine_ready").await;
    let EngineMessage::EngineReady(payload) = ready.message else {
        unreachable!();
    };
    assert_eq!(payload["ws_generation"], 2);
    assert!(!task.is_finished());

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test]
async fn health_reports_batch_and_buffer_counters_without_tick_level_socket_writes() {
    let path = socket_path("health");
    let mut gate = fake_gate();
    let mut server_config = config(&path);
    server_config.health_interval = Duration::from_millis(20);
    server_config.evaluation_mode = EvaluationMode::EventDriven;
    let task = tokio::spawn(run_with_connector(
        server_config,
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", true)).await;
    acknowledge_and_quote(&mut gate, "100", "101").await;
    let _ = next_message(&mut control, "engine_ready").await;
    gate.inbound
        .send(GateTransportMessage::Text(bbo("101", "102", 2)))
        .await
        .unwrap();

    loop {
        let frame = next_message(&mut control, "engine_health").await;
        let EngineMessage::EngineHealth(payload) = frame.message else {
            unreachable!();
        };
        if payload["batch_count"].as_u64().unwrap() > 0 {
            assert_eq!(payload["evaluation_mode"], "event_driven");
            assert_eq!(payload["market_event_count"], 1);
            assert_eq!(payload["evaluation_count"], 1);
            assert_eq!(payload["market_queue_capacity"], 16);
            assert!(payload["last_evaluated_sequence"].as_u64().unwrap() >= 2);
            assert_eq!(payload["execution_fence_open"], true);
            assert_eq!(payload["ws_generation"], 1);
            assert_eq!(payload["subscription_count"], 1);
            assert_eq!(payload["subscriptions"], serde_json::json!(["SOXL_USDT"]));
            assert_eq!(payload["symbol_quotes"][0]["contract"], "SOXL_USDT");
            assert_eq!(payload["symbol_quotes"][0]["bid"], "101.000000000000000000");
            assert_eq!(payload["symbol_quotes"][0]["ask"], "102.000000000000000000");
            assert!(payload["symbol_quotes"][0]["received_at"].as_u64().unwrap() > 0);
            assert_eq!(payload["strategy_audits"][0]["contract"], "SOXL_USDT");
            assert_eq!(payload["strategy_audits"][0]["side"], "long");
            assert_eq!(payload["strategy_audits"][0]["dynamic_layer"], 0);
            assert_eq!(payload["strategy_audits"][0]["replenishment_armed"], false);
            assert_eq!(
                payload["strategy_audits"][0]["take_profit_peak_rate"],
                "1.000000000000000000"
            );
            assert!(payload["buffer_high_water"].as_u64().unwrap() >= 1);
            assert!(payload["last_control_frame_at"].as_u64().unwrap() > 0);
            assert!(payload["last_public_receipt_at"].as_u64().unwrap() > 0);
            break;
        }
    }

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test]
async fn pre_subscription_health_omits_contract_scoped_audits() {
    let path = socket_path("health-before-subscription");
    let mut gate = fake_gate();
    let mut server_config = config(&path);
    server_config.health_interval = Duration::from_millis(10);
    let task = tokio::spawn(run_with_connector(
        server_config,
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", true)).await;
    let _subscription_request = gate.outbound.recv().await.unwrap();

    loop {
        let frame = next_message(&mut control, "engine_health").await;
        let EngineMessage::EngineHealth(payload) = frame.message else {
            unreachable!();
        };
        if payload["plan_epoch"] == 1 {
            assert_eq!(payload["subscriptions"], serde_json::json!([]));
            assert_eq!(payload["strategy_audits"], serde_json::json!([]));
            assert_eq!(payload["aggregate_audits"], serde_json::json!([]));
            break;
        }
    }

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test]
async fn websocket_ping_updates_public_socket_activity_without_quote_freshness_side_effects() {
    let path = socket_path("ping-health");
    let mut gate = fake_gate();
    let mut server_config = config(&path);
    server_config.health_interval = Duration::from_millis(10);
    let task = tokio::spawn(run_with_connector(
        server_config,
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", true)).await;
    acknowledge_and_quote(&mut gate, "100", "101").await;
    let _ = next_message(&mut control, "engine_ready").await;
    let initial = loop {
        let frame = next_message(&mut control, "engine_health").await;
        let EngineMessage::EngineHealth(payload) = frame.message else {
            unreachable!();
        };
        if let Some(value) = payload["last_public_receipt_at"].as_u64() {
            break value;
        }
    };

    tokio::time::sleep(Duration::from_millis(2)).await;
    gate.inbound
        .send(GateTransportMessage::Ping(vec![1, 2, 3]))
        .await
        .unwrap();
    assert_eq!(
        gate.outbound.recv().await.unwrap(),
        GateTransportMessage::Pong(vec![1, 2, 3])
    );
    let updated = tokio::time::timeout(Duration::from_millis(200), async {
        loop {
            let frame = next_message(&mut control, "engine_health").await;
            let EngineMessage::EngineHealth(payload) = frame.message else {
                unreachable!();
            };
            let value = payload["last_public_receipt_at"].as_u64().unwrap();
            if value > initial {
                break value;
            }
        }
    })
    .await
    .expect("WebSocket Ping did not update socket activity");
    assert!(updated > initial);

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test]
async fn slow_health_delivery_coalesces_and_never_consumes_candidate_capacity() {
    let path = socket_path("slow-health");
    let mut gate = fake_gate();
    let mut server_config = config(&path);
    server_config.candidate_queue_capacity = 1;
    server_config.health_interval = Duration::from_millis(1);
    let task = tokio::spawn(run_with_connector(
        server_config,
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", false)).await;
    acknowledge_and_quote(&mut gate, "100", "101").await;
    let _ = next_message(&mut control, "engine_ready").await;

    tokio::time::sleep(Duration::from_millis(800)).await;
    assert!(
        !task.is_finished(),
        "health delivery exhausted the critical candidate queue"
    );
    gate.inbound
        .send(GateTransportMessage::Text(bbo("101", "102", 2)))
        .await
        .unwrap();
    let candidate = next_message(&mut control, "order_candidate").await;
    assert_eq!(candidate.order_candidate().purpose, "initial");

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test]
async fn replace_config_subscribes_only_the_delta_and_waits_for_its_ack_and_fresh_quote() {
    let path = socket_path("dynamic-subscription");
    let mut gate = fake_gate();
    let task = tokio::spawn(run_with_connector(
        config(&path),
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", true)).await;
    acknowledge_and_quote(&mut gate, "100", "101").await;
    let _ = next_message(&mut control, "engine_ready").await;

    let mut replaced = snapshot("gen-1", true);
    replaced.config_version = 2;
    replaced.state_version = 2;
    add_empty_btc(&mut replaced);
    write_frame(
        &mut control,
        &ClientFrame {
            header: header(3),
            message: ClientMessage::ReplaceConfig(serde_json::to_value(replaced).unwrap()),
        },
    )
    .await;
    let request = gate.outbound.recv().await.unwrap();
    let GateTransportMessage::Text(request) = request else {
        panic!("expected dynamic subscription request");
    };
    let request: serde_json::Value = serde_json::from_str(&request).unwrap();
    assert_eq!(request["event"], "subscribe");
    assert_eq!(request["payload"], serde_json::json!(["BTC_USDT"]));
    gate.inbound
        .send(GateTransportMessage::Text(ack_contracts(
            "subscribe",
            "success",
            &["BTC_USDT"],
        )))
        .await
        .unwrap();
    gate.inbound
        .send(GateTransportMessage::Text(bbo_contract(
            "BTC_USDT", "68000", "68001", 2,
        )))
        .await
        .unwrap();
    gate.inbound
        .send(GateTransportMessage::Text(bbo("101", "102", 3)))
        .await
        .unwrap();

    let ready = next_message(&mut control, "engine_ready").await;
    let EngineMessage::EngineReady(payload) = ready.message else {
        unreachable!();
    };
    assert_eq!(
        payload["desired_contracts"],
        serde_json::json!(["BTC_USDT", "SOXL_USDT"])
    );

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test]
async fn replace_config_retains_quiet_same_ws_quotes_and_only_waits_for_the_new_contract() {
    let path = socket_path("replace-retains-quotes");
    let mut gate = fake_gate();
    let task = tokio::spawn(run_with_connector(
        config(&path),
        Arc::new(gate.connector.clone()),
    ));
    let mut initial = snapshot("gen-1", false);
    add_empty_contract(&mut initial, "BTC_USDT", 1);
    add_empty_contract(&mut initial, "ETH_USDT", 2);
    let mut control = connect(&path).await;
    send_handshake(&mut control, initial).await;

    let _ = gate.outbound.recv().await.unwrap();
    gate.inbound
        .send(GateTransportMessage::Text(ack_contracts(
            "subscribe",
            "success",
            &["BTC_USDT", "ETH_USDT", "SOXL_USDT"],
        )))
        .await
        .unwrap();
    for (contract, bid, ask, sequence) in [
        ("BTC_USDT", "68000", "68001", 1),
        ("ETH_USDT", "3000", "3001", 2),
        ("SOXL_USDT", "100", "101", 3),
    ] {
        gate.inbound
            .send(GateTransportMessage::Text(bbo_contract(
                contract, bid, ask, sequence,
            )))
            .await
            .unwrap();
    }
    let _ = next_message(&mut control, "engine_ready").await;

    let mut replacement = snapshot("gen-1", false);
    replacement.config_version = 2;
    replacement.state_version = 2;
    add_empty_contract(&mut replacement, "BTC_USDT", 1);
    add_empty_contract(&mut replacement, "ETH_USDT", 2);
    add_empty_contract(&mut replacement, "SOL_USDT", 3);
    write_frame(
        &mut control,
        &ClientFrame {
            header: header(3),
            message: ClientMessage::ReplaceConfig(serde_json::to_value(replacement).unwrap()),
        },
    )
    .await;

    let request = gate.outbound.recv().await.unwrap();
    let GateTransportMessage::Text(request) = request else {
        panic!("expected SOL subscription request");
    };
    let request: serde_json::Value = serde_json::from_str(&request).unwrap();
    assert_eq!(request["payload"], serde_json::json!(["SOL_USDT"]));
    gate.inbound
        .send(GateTransportMessage::Text(ack_contracts(
            "subscribe",
            "success",
            &["SOL_USDT"],
        )))
        .await
        .unwrap();
    gate.inbound
        .send(GateTransportMessage::Text(bbo_contract(
            "SOL_USDT", "200", "201", 4,
        )))
        .await
        .unwrap();

    let ready = next_message(&mut control, "engine_ready").await;
    let EngineMessage::EngineReady(payload) = ready.message else {
        unreachable!();
    };
    assert_eq!(
        payload["desired_contracts"],
        serde_json::json!(["BTC_USDT", "ETH_USDT", "SOL_USDT", "SOXL_USDT"])
    );

    gate.inbound
        .send(GateTransportMessage::Text(bbo_contract(
            "SOXL_USDT",
            "100",
            "101",
            5,
        )))
        .await
        .unwrap();
    assert_no_candidate_for(&mut control, Duration::from_millis(150)).await;
    gate.inbound
        .send(GateTransportMessage::Text(bbo_contract(
            "SOXL_USDT",
            "101",
            "102",
            6,
        )))
        .await
        .unwrap();
    let candidate = next_message(&mut control, "order_candidate").await;
    assert_eq!(candidate.order_candidate().contract, "SOXL_USDT");

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test]
async fn prepared_submitted_and_committed_fill_advance_the_engine_before_next_config() {
    let path = socket_path("apply-fill");
    let mut gate = fake_gate();
    let task = tokio::spawn(run_with_connector(
        config(&path),
        Arc::new(gate.connector.clone()),
    ));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", false)).await;
    acknowledge_and_quote(&mut gate, "99", "100").await;
    let _ = next_message(&mut control, "engine_ready").await;
    gate.inbound
        .send(GateTransportMessage::Text(bbo("100", "101", 2)))
        .await
        .unwrap();
    let candidate = next_message(&mut control, "order_candidate")
        .await
        .order_candidate()
        .clone();

    let prepared_header = header(3);
    write_frame(
        &mut control,
        &ClientFrame {
            header: prepared_header.clone(),
            message: ClientMessage::CandidatePrepared(CandidatePrepared {
                candidate_id: candidate.candidate_id.clone(),
                trigger_identity: candidate.trigger_identity.clone(),
                intent_id: "intent-fill-1".to_owned(),
                aggregate_allocations: vec![],
            }),
        },
    )
    .await;
    let accepted = next_message(&mut control, "candidate_prepared_accepted").await;
    let EngineMessage::CandidatePreparedAccepted(accepted) = accepted.message else {
        unreachable!();
    };
    assert_eq!(accepted.request_message_id, prepared_header.message_id);
    assert_eq!(accepted.candidate_id, candidate.candidate_id);
    assert_eq!(accepted.trigger_identity, candidate.trigger_identity);
    assert_eq!(accepted.intent_id, "intent-fill-1");
    assert!(accepted.aggregate_allocations.is_empty());
    write_frame(
        &mut control,
        &ClientFrame {
            header: header(4),
            message: ClientMessage::OrderDispatchResult(serde_json::json!({
                "candidate_id": candidate.candidate_id,
                "intent_id": "intent-fill-1",
                "outcome": "submitted"
            })),
        },
    )
    .await;

    let filled = filled_snapshot_after_initial();
    let update = FillUpdate {
        engine_generation: "gen-1".to_owned(),
        candidate_id: candidate.candidate_id.clone(),
        intent_id: "intent-fill-1".to_owned(),
        position_id: 101,
        position_version: 2,
        state_version: 2,
        terminal: true,
        position: Some(filled.positions[0].clone()),
        cycles: filled.cycles.clone(),
        cycle_trackers: filled.cycle_trackers.clone(),
        virtual_batches: filled.virtual_batches.clone(),
        same_symbol_aggregate_groups: vec![],
        same_symbol_allocations: vec![],
        cross_symbol_aggregate_groups: vec![],
        cross_symbol_legs: vec![],
        cross_symbol_allocations: vec![],
        quantity_locks: vec![],
        aggregate_dependencies: vec![],
        aggregate_transition: None,
    };
    let mut fill_payload = serde_json::to_value(update).unwrap();
    fill_payload
        .as_object_mut()
        .unwrap()
        .remove("engine_generation");
    fill_payload.as_object_mut().unwrap().insert(
        "outcome_identity".to_owned(),
        serde_json::json!("order:51:cumulative:1"),
    );
    let fill_header = header(5);
    write_frame(
        &mut control,
        &ClientFrame {
            header: fill_header.clone(),
            message: ClientMessage::ApplyFill(fill_payload),
        },
    )
    .await;
    let accepted = next_message(&mut control, "fill_accepted").await;
    let EngineMessage::FillAccepted(accepted) = accepted.message else {
        unreachable!();
    };
    assert_eq!(accepted.request_message_id, fill_header.message_id);
    assert_eq!(accepted.candidate_id, candidate.candidate_id);
    assert_eq!(accepted.intent_id, "intent-fill-1");
    assert_eq!(accepted.outcome_identity, "order:51:cumulative:1");
    assert_eq!(accepted.post_position_version, 2);
    assert_eq!(accepted.post_state_version, 2);

    let mut replaced = filled;
    replaced.config_version = 2;
    replaced.state_version = 3;
    write_frame(
        &mut control,
        &ClientFrame {
            header: header(6),
            message: ClientMessage::ReplaceConfig(serde_json::to_value(replaced).unwrap()),
        },
    )
    .await;
    let ready = next_message(&mut control, "engine_ready").await;
    let EngineMessage::EngineReady(payload) = ready.message else {
        unreachable!();
    };
    assert_eq!(payload["config_version"], 2);
    assert_eq!(payload["state_version"], 3);

    drop(control);
    assert_eq!(task.await.unwrap(), Err(ServerFault::ControlDisconnected));
}

#[tokio::test]
async fn stale_control_generation_fails_closed() {
    let path = socket_path("stale-generation");
    let gate = fake_gate();
    let task = tokio::spawn(run_with_connector(config(&path), Arc::new(gate.connector)));
    let mut control = connect(&path).await;
    send_handshake(&mut control, snapshot("gen-1", true)).await;
    let mut stale_header = header(3);
    stale_header.engine_generation = "gen-old".to_owned();
    write_frame(
        &mut control,
        &ClientFrame {
            header: stale_header,
            message: ClientMessage::CandidateRejected(serde_json::json!({
                "candidate_id": "cand:stale",
                "intent_id": null
            })),
        },
    )
    .await;

    assert_eq!(task.await.unwrap(), Err(ServerFault::UnexpectedControl));
    assert!(!path.exists());
}
