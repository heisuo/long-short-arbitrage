use std::{
    collections::BTreeSet,
    time::{Duration, Instant},
};

use market_engine::gate::{Contract, GateFault, GateInbound, GatePublicStream, SocketControl};

const RECEIVED_AT: u64 = 1_786_330_923_223;

fn contract(raw: &str) -> Contract {
    Contract::parse(raw).unwrap()
}

fn contracts(values: &[&str]) -> BTreeSet<Contract> {
    values.iter().map(|value| contract(value)).collect()
}

fn bbo(contract: &str, bid: &str, ask: &str, exchange_time_ms: u64) -> String {
    format!(
        r#"{{"time":1786330923,"time_ms":1786330923223,"channel":"futures.book_ticker","event":"update","result":{{"t":{exchange_time_ms},"u":2517661076,"s":"{contract}","b":"{bid}","B":"2.5","a":"{ask}","A":"3.5"}}}}"#
    )
}

fn ack(event: &str, status: &str, payload: &[&str]) -> String {
    serde_json::json!({
        "time": 1_786_330_923,
        "time_ms": 1_786_330_923_223_u64,
        "conn_id": "0123456789abcdef",
        "trace_id": "0123456789abcdef0123456789abcdef",
        "channel": "futures.book_ticker",
        "event": event,
        "payload": payload,
        "result": {"status": status}
    })
    .to_string()
}

fn ack_with_error(event: &str, status: &str, payload: &[&str]) -> String {
    serde_json::json!({
        "time": 1_786_330_923,
        "time_ms": 1_786_330_923_223_u64,
        "conn_id": "0123456789abcdef",
        "trace_id": "0123456789abcdef0123456789abcdef",
        "channel": "futures.book_ticker",
        "event": event,
        "payload": payload,
        "result": {"status": status},
        "error": {"code": 2, "message": "invalid argument"}
    })
    .to_string()
}

fn rejected_ack(event: &str, payload: &[&str]) -> String {
    ack_with_error(event, "fail", payload)
}

#[test]
fn connection_settings_use_the_fixed_gate_origin_and_decimal_size_header() {
    let settings = GatePublicStream::connection_settings();

    assert_eq!(settings.endpoint, "wss://fx-ws.gateio.ws/v4/ws/usdt");
    assert_eq!(
        settings.headers,
        [("X-Gate-Size-Decimal", "1")].into_iter().collect()
    );
}

#[test]
fn strict_decoder_assigns_one_local_sequence_before_each_valid_bbo() {
    let mut stream = GatePublicStream::new();
    let requests = stream
        .replace_contracts_at(contracts(&["BTC_USDT", "ETH_USDT"]), 1_786_330_923)
        .unwrap();
    assert_eq!(requests.len(), 1);
    stream
        .decode_text(
            &ack("subscribe", "success", &["BTC_USDT", "ETH_USDT"]),
            RECEIVED_AT,
        )
        .unwrap();

    let first = stream
        .decode_text(&bbo("BTC_USDT", "68000", "68001", RECEIVED_AT), RECEIVED_AT)
        .unwrap();
    let second = stream
        .decode_text(
            &bbo("ETH_USDT", "4000", "4001", RECEIVED_AT - 100),
            RECEIVED_AT,
        )
        .unwrap();

    let GateInbound::Bbo(first) = first else {
        panic!("expected first BBO");
    };
    let GateInbound::Bbo(second) = second else {
        panic!("expected second BBO");
    };
    assert_eq!(first.receive_sequence, 1);
    assert_eq!(second.receive_sequence, 2);
    assert_eq!(first.contract, contract("BTC_USDT"));
    assert_eq!(first.bid.to_string(), "68000.000000000000000000");
    assert_eq!(first.ask.to_string(), "68001.000000000000000000");
    assert_eq!(first.exchange_time_ms, RECEIVED_AT);
}

#[test]
fn decoder_rejects_invalid_or_non_bbo_messages_without_spending_a_sequence() {
    let mut stream = GatePublicStream::new();
    stream
        .replace_contracts_at(contracts(&["BTC_USDT"]), 1_786_330_923)
        .unwrap();
    stream
        .decode_text(&ack("subscribe", "success", &["BTC_USDT"]), RECEIVED_AT)
        .unwrap();

    let valid = bbo("BTC_USDT", "68000", "68001", RECEIVED_AT);
    let invalid_messages = [
        bbo("BTC_USDT", "0", "68001", RECEIVED_AT),
        bbo("BTC_USDT", "68002", "68001", RECEIVED_AT),
        bbo("btc_usdt", "68000", "68001", RECEIVED_AT),
        valid.replace("\"68000\"", "68000.0"),
        valid.replace("\"b\":\"68000\"", "\"b\":\"68000\",\"b\":\"68000\""),
        valid.replace("\"time_ms\":1786330923223", "\"time_ms\":1"),
        valid.replace("\"A\":\"3.5\"", "\"A\":\"3.5\",\"extra\":1"),
        valid.replace("futures.book_ticker", "futures.trades"),
    ];
    for raw in invalid_messages {
        assert_eq!(
            stream.decode_text(&raw, RECEIVED_AT),
            Err(GateFault::Protocol),
            "{raw}"
        );
    }

    let GateInbound::Bbo(event) = stream.decode_text(&valid, RECEIVED_AT).unwrap() else {
        panic!("expected BBO");
    };
    assert_eq!(event.receive_sequence, 1);
}

#[test]
fn documented_empty_book_and_service_upgrade_request_a_clean_reconnect() {
    let mut stream = GatePublicStream::new();
    stream
        .replace_contracts_at(contracts(&["SOXL_USDT"]), 1_786_330_923)
        .unwrap();
    stream
        .decode_text(&ack("subscribe", "success", &["SOXL_USDT"]), RECEIVED_AT)
        .unwrap();
    let empty_book = serde_json::json!({
        "time": 1_786_330_923,
        "time_ms": 1_786_330_923_223_u64,
        "channel": "futures.book_ticker",
        "event": "update",
        "result": {
            "t": 1_786_330_923_223_u64,
            "u": 2_517_661_076_u64,
            "s": "SOXL_USDT",
            "b": "",
            "B": "0",
            "a": "101",
            "A": "3.5"
        }
    })
    .to_string();
    let service_upgrade = serde_json::json!({
        "time": 1_786_330_923,
        "time_ms": 1_786_330_923_223_u64,
        "channel": "futures.system",
        "event": "update",
        "result": {
            "type": "upgrade",
            "msg": "The connection will soon be closed for a service upgrade."
        }
    })
    .to_string();

    assert_eq!(
        stream.decode_text(&empty_book, RECEIVED_AT),
        Ok(GateInbound::ReconnectRequired)
    );
    assert_eq!(
        stream.decode_text(&service_upgrade, RECEIVED_AT),
        Ok(GateInbound::ReconnectRequired)
    );
    let GateInbound::Bbo(event) = stream
        .decode_text(&bbo("SOXL_USDT", "100", "101", RECEIVED_AT), RECEIVED_AT)
        .unwrap()
    else {
        panic!("expected BBO after transient reconnect signal");
    };
    assert_eq!(event.receive_sequence, 1);
}

#[test]
fn decoder_rejects_exchange_timestamp_rollback_per_contract_only() {
    let mut stream = GatePublicStream::new();
    stream
        .replace_contracts_at(contracts(&["BTC_USDT", "ETH_USDT"]), 1_786_330_923)
        .unwrap();
    stream
        .decode_text(
            &ack("subscribe", "success", &["BTC_USDT", "ETH_USDT"]),
            RECEIVED_AT,
        )
        .unwrap();
    stream
        .decode_text(&bbo("BTC_USDT", "100", "101", 200), RECEIVED_AT)
        .unwrap();
    stream
        .decode_text(&bbo("ETH_USDT", "50", "51", 100), RECEIVED_AT)
        .unwrap();

    assert_eq!(
        stream.decode_text(&bbo("BTC_USDT", "99", "100", 199), RECEIVED_AT),
        Err(GateFault::ExchangeTimeRollback)
    );
}

#[test]
fn replacement_sends_only_deltas_and_changes_effective_set_after_success_acks() {
    let mut stream = GatePublicStream::new();
    let initial = stream
        .replace_contracts_at(contracts(&["BTC_USDT", "ETH_USDT"]), 100)
        .unwrap();
    assert_eq!(initial.len(), 1);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&initial[0]).unwrap(),
        serde_json::json!({
            "time": 100,
            "channel": "futures.book_ticker",
            "event": "subscribe",
            "payload": ["BTC_USDT", "ETH_USDT"]
        })
    );
    assert!(stream.subscribed_contracts().is_empty());
    assert_eq!(
        stream.replace_contracts_at(contracts(&["ETH_USDT"]), 101),
        Err(GateFault::SubscriptionsPending)
    );

    stream
        .decode_text(
            &ack("subscribe", "success", &["BTC_USDT", "ETH_USDT"]),
            RECEIVED_AT,
        )
        .unwrap();
    assert_eq!(
        stream.subscribed_contracts(),
        &contracts(&["BTC_USDT", "ETH_USDT"])
    );

    let changed = stream
        .replace_contracts_at(contracts(&["ETH_USDT", "SOXL_USDT"]), 102)
        .unwrap();
    assert_eq!(changed.len(), 2);
    let messages: Vec<serde_json::Value> = changed
        .iter()
        .map(|raw| serde_json::from_str(raw).unwrap())
        .collect();
    assert_eq!(messages[0]["event"], "subscribe");
    assert_eq!(messages[0]["payload"], serde_json::json!(["SOXL_USDT"]));
    assert_eq!(messages[1]["event"], "unsubscribe");
    assert_eq!(messages[1]["payload"], serde_json::json!(["BTC_USDT"]));

    stream
        .decode_text(&ack("unsubscribe", "success", &["BTC_USDT"]), RECEIVED_AT)
        .unwrap();
    stream
        .decode_text(&ack("subscribe", "success", &["SOXL_USDT"]), RECEIVED_AT)
        .unwrap();
    assert_eq!(
        stream.subscribed_contracts(),
        &contracts(&["ETH_USDT", "SOXL_USDT"])
    );
}

#[test]
fn subscription_acknowledgements_are_required_and_rejections_fail_closed() {
    let mut stream = GatePublicStream::new();
    stream
        .replace_contracts_at(contracts(&["SOXL_USDT"]), 100)
        .unwrap();

    assert_eq!(
        stream.decode_text(&bbo("SOXL_USDT", "10", "11", RECEIVED_AT), RECEIVED_AT),
        Err(GateFault::SubscriptionNotAcknowledged)
    );
    assert_eq!(
        stream.decode_text(&ack("subscribe", "fail", &["SOXL_USDT"]), RECEIVED_AT),
        Err(GateFault::Protocol)
    );
    assert!(stream.is_faulted());
    assert_eq!(
        stream.decode_text(&ack("subscribe", "success", &["SOXL_USDT"]), RECEIVED_AT),
        Err(GateFault::Protocol)
    );
    assert_eq!(
        stream.replace_contracts_at(contracts(&["BTC_USDT"]), 101),
        Err(GateFault::Protocol)
    );
}

#[test]
fn gate_error_envelope_rejects_the_pending_subscription_fail_closed() {
    let mut stream = GatePublicStream::new();
    stream
        .replace_contracts_at(contracts(&["SOXL_USDT"]), 100)
        .unwrap();
    let rejection = rejected_ack("subscribe", &["SOXL_USDT"]);

    assert_eq!(
        stream.decode_text(&rejection, RECEIVED_AT),
        Err(GateFault::SubscriptionRejected)
    );
    assert!(stream.is_faulted());
}

#[test]
fn inconsistent_rejection_result_combinations_latch_protocol_without_mutation() {
    let malformed = ack("subscribe", "success", &["SOXL_USDT"]).replace(
        "\"status\":\"success\"",
        "\"status\":\"success\",\"extra\":true",
    );
    let inconsistent = [
        ack("subscribe", "fail", &["SOXL_USDT"]),
        ack_with_error("subscribe", "success", &["SOXL_USDT"]),
        malformed,
    ];

    for raw in inconsistent {
        let mut stream = GatePublicStream::new();
        stream
            .replace_contracts_at(contracts(&["SOXL_USDT"]), 100)
            .unwrap();
        assert_eq!(
            stream.decode_text(&raw, RECEIVED_AT),
            Err(GateFault::Protocol),
            "{raw}"
        );
        assert!(stream.is_faulted());
        assert!(stream.subscribed_contracts().is_empty());
    }
}

#[test]
fn actual_gate_ack_metadata_is_allowed_but_unrelated_fields_remain_rejected() {
    let mut stream = GatePublicStream::new();
    stream
        .replace_contracts_at(contracts(&["BTC_USDT"]), 100)
        .unwrap();
    let actual = ack("subscribe", "success", &["BTC_USDT"]);

    let unrelated = actual.replace("\"trace_id\":", "\"unrelated\":true,\"trace_id\":");
    assert_eq!(
        stream.decode_text(&unrelated, RECEIVED_AT),
        Err(GateFault::Protocol)
    );
    assert!(stream.subscribed_contracts().is_empty());
    stream.decode_text(&actual, RECEIVED_AT).unwrap();
    assert_eq!(stream.subscribed_contracts(), &contracts(&["BTC_USDT"]));
}

#[test]
fn mismatched_ack_payload_fails_closed_without_applying_the_pending_delta() {
    let mut stream = GatePublicStream::new();
    stream
        .replace_contracts_at(contracts(&["BTC_USDT", "ETH_USDT"]), 100)
        .unwrap();

    assert_eq!(
        stream.decode_text(&ack("subscribe", "success", &["BTC_USDT"]), RECEIVED_AT),
        Err(GateFault::UnexpectedAcknowledgement)
    );
    assert!(stream.is_faulted());
    assert!(stream.subscribed_contracts().is_empty());
    assert_eq!(
        stream.decode_text(
            &ack("subscribe", "success", &["BTC_USDT", "ETH_USDT"]),
            RECEIVED_AT
        ),
        Err(GateFault::UnexpectedAcknowledgement)
    );
}

#[test]
fn stale_action_and_duplicate_acknowledgements_fail_closed_without_state_mutation() {
    let mut stale = GatePublicStream::new();
    stale
        .replace_contracts_at(contracts(&["BTC_USDT"]), 100)
        .unwrap();
    assert_eq!(
        stale.decode_text(&ack("unsubscribe", "success", &["BTC_USDT"]), RECEIVED_AT),
        Err(GateFault::UnexpectedAcknowledgement)
    );
    assert!(stale.is_faulted());
    assert!(stale.subscribed_contracts().is_empty());

    let mut duplicate = GatePublicStream::new();
    duplicate
        .replace_contracts_at(contracts(&["BTC_USDT"]), 100)
        .unwrap();
    let accepted = ack("subscribe", "success", &["BTC_USDT"]);
    duplicate.decode_text(&accepted, RECEIVED_AT).unwrap();
    assert_eq!(duplicate.subscribed_contracts(), &contracts(&["BTC_USDT"]));
    assert_eq!(
        duplicate.decode_text(&accepted, RECEIVED_AT),
        Err(GateFault::UnexpectedAcknowledgement)
    );
    assert!(duplicate.is_faulted());
    assert_eq!(duplicate.subscribed_contracts(), &contracts(&["BTC_USDT"]));
}

#[test]
fn websocket_ping_pong_controls_liveness_and_quiet_symbols_do_not() {
    let mut stream = GatePublicStream::new();
    let started = Instant::now();
    assert!(!stream.socket_alive(started, Duration::from_secs(5)));

    assert_eq!(
        stream.observe_socket_control(SocketControl::Ping(vec![1, 2]), started),
        Some(SocketControl::Pong(vec![1, 2]))
    );
    assert!(stream.socket_alive(started + Duration::from_secs(5), Duration::from_secs(5)));
    assert!(!stream.socket_alive(started + Duration::from_secs(6), Duration::from_secs(5)));

    stream.observe_socket_control(
        SocketControl::Pong(Vec::new()),
        started + Duration::from_secs(7),
    );
    assert!(stream.socket_alive(started + Duration::from_secs(12), Duration::from_secs(5)));
}
