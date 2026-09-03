use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::{self, Display, Formatter},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};

use crate::{Fixed18, market::BboEvent};

pub const GATE_PUBLIC_WS_ENDPOINT: &str = "wss://fx-ws.gateio.ws/v4/ws/usdt";
pub const GATE_SIZE_DECIMAL_HEADER: (&str, &str) = ("X-Gate-Size-Decimal", "1");
const BOOK_TICKER_CHANNEL: &str = "futures.book_ticker";

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Contract(String);

impl Contract {
    pub fn parse(raw: &str) -> Result<Self, GateFault> {
        let mut parts = raw.split('_');
        let valid_part = |part: &str| {
            (2..=20).contains(&part.len())
                && part
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
        };
        if parts.next().is_some_and(valid_part)
            && parts.next().is_some_and(valid_part)
            && parts.next().is_none()
        {
            Ok(Self(raw.to_owned()))
        } else {
            Err(GateFault::Protocol)
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Display for Contract {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GateFault {
    Protocol,
    Clock,
    SubscriptionNotAcknowledged,
    SubscriptionRejected,
    UnexpectedAcknowledgement,
    SubscriptionsPending,
    ExchangeTimeRollback,
    ReceiveSequenceOverflow,
}

impl Display for GateFault {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::Protocol => "invalid Gate public WebSocket message",
            Self::Clock => "system clock is before the Unix epoch",
            Self::SubscriptionNotAcknowledged => "book ticker subscription is not acknowledged",
            Self::SubscriptionRejected => "Gate rejected a book ticker subscription change",
            Self::UnexpectedAcknowledgement => "unexpected Gate subscription acknowledgement",
            Self::SubscriptionsPending => "a Gate subscription change is awaiting acknowledgement",
            Self::ExchangeTimeRollback => "Gate exchange timestamp moved backwards",
            Self::ReceiveSequenceOverflow => "local market receive sequence overflowed",
        };
        formatter.write_str(message)
    }
}

impl std::error::Error for GateFault {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GateConnectionSettings {
    pub endpoint: &'static str,
    pub headers: BTreeMap<&'static str, &'static str>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum SubscriptionAction {
    Subscribe,
    Unsubscribe,
}

impl SubscriptionAction {
    fn event(self) -> &'static str {
        match self {
            Self::Subscribe => "subscribe",
            Self::Unsubscribe => "unsubscribe",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GateInbound {
    Bbo(BboEvent),
    SubscriptionAcknowledged(SubscriptionAction),
    ApplicationPong,
    ReconnectRequired,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SocketControl {
    Ping(Vec<u8>),
    Pong(Vec<u8>),
}

#[derive(Debug)]
pub struct GatePublicStream {
    desired_contracts: BTreeSet<Contract>,
    subscribed_contracts: BTreeSet<Contract>,
    pending: BTreeMap<SubscriptionAction, BTreeSet<Contract>>,
    exchange_times: BTreeMap<Contract, u64>,
    next_receive_sequence: u64,
    last_socket_control_at: Option<Instant>,
    fault: Option<GateFault>,
}

impl Default for GatePublicStream {
    fn default() -> Self {
        Self::new()
    }
}

impl GatePublicStream {
    pub fn new() -> Self {
        Self {
            desired_contracts: BTreeSet::new(),
            subscribed_contracts: BTreeSet::new(),
            pending: BTreeMap::new(),
            exchange_times: BTreeMap::new(),
            next_receive_sequence: 1,
            last_socket_control_at: None,
            fault: None,
        }
    }

    pub fn connection_settings() -> GateConnectionSettings {
        GateConnectionSettings {
            endpoint: GATE_PUBLIC_WS_ENDPOINT,
            headers: [GATE_SIZE_DECIMAL_HEADER].into_iter().collect(),
        }
    }

    pub fn desired_contracts(&self) -> &BTreeSet<Contract> {
        &self.desired_contracts
    }

    pub fn subscribed_contracts(&self) -> &BTreeSet<Contract> {
        &self.subscribed_contracts
    }

    pub fn is_faulted(&self) -> bool {
        self.fault.is_some()
    }

    pub fn replace_contracts(
        &mut self,
        desired: BTreeSet<Contract>,
    ) -> Result<Vec<String>, GateFault> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| GateFault::Clock)?
            .as_secs();
        self.replace_contracts_at(desired, now)
    }

    pub fn replace_contracts_at(
        &mut self,
        desired: BTreeSet<Contract>,
        now_seconds: u64,
    ) -> Result<Vec<String>, GateFault> {
        if let Some(fault) = self.fault {
            return Err(fault);
        }
        if !self.pending.is_empty() {
            return Err(GateFault::SubscriptionsPending);
        }
        if now_seconds == 0 {
            return Err(GateFault::Clock);
        }

        let added = desired
            .difference(&self.subscribed_contracts)
            .cloned()
            .collect::<BTreeSet<_>>();
        let removed = self
            .subscribed_contracts
            .difference(&desired)
            .cloned()
            .collect::<BTreeSet<_>>();
        self.desired_contracts = desired;

        let mut requests = Vec::with_capacity(2);
        for (action, delta) in [
            (SubscriptionAction::Subscribe, added),
            (SubscriptionAction::Unsubscribe, removed),
        ] {
            if delta.is_empty() {
                continue;
            }
            let payload = delta.iter().map(Contract::as_str).collect::<Vec<_>>();
            let request = json!({
                "time": now_seconds,
                "channel": BOOK_TICKER_CHANNEL,
                "event": action.event(),
                "payload": payload,
            });
            requests.push(serde_json::to_string(&request).expect("Gate request is serializable"));
            self.pending.insert(action, delta);
        }
        Ok(requests)
    }

    pub fn decode_text(&mut self, raw: &str, received_at: u64) -> Result<GateInbound, GateFault> {
        if let Some(fault) = self.fault {
            return Err(fault);
        }
        let _: RejectDuplicateKeys = serde_json::from_str(raw).map_err(|_| GateFault::Protocol)?;
        let envelope: GateEnvelope = serde_json::from_str(raw).map_err(|_| GateFault::Protocol)?;
        if envelope.time == 0
            || envelope.time_ms == 0
            || envelope.time > i64::MAX as u64
            || envelope.time_ms > i64::MAX as u64
            || (envelope.time_ms / 1_000).abs_diff(envelope.time) > 1
        {
            return Err(GateFault::Protocol);
        }
        validate_connection_metadata(envelope.conn_id.as_deref(), envelope.trace_id.as_deref())?;
        match (envelope.channel.as_str(), envelope.event.as_str()) {
            (BOOK_TICKER_CHANNEL, "subscribe") => self.apply_ack(
                SubscriptionAction::Subscribe,
                envelope.payload,
                envelope.result,
                envelope.error,
            ),
            (BOOK_TICKER_CHANNEL, "unsubscribe") => self.apply_ack(
                SubscriptionAction::Unsubscribe,
                envelope.payload,
                envelope.result,
                envelope.error,
            ),
            (BOOK_TICKER_CHANNEL, "update")
                if envelope.payload.is_none() && envelope.error.is_none() =>
            {
                self.decode_bbo(envelope.result.ok_or(GateFault::Protocol)?, received_at)
            }
            ("futures.pong", "")
                if envelope.payload.is_none()
                    && envelope.result.is_none()
                    && envelope.error.is_none() =>
            {
                Ok(GateInbound::ApplicationPong)
            }
            ("futures.system", "update")
                if envelope.payload.is_none() && envelope.error.is_none() =>
            {
                let notification: SystemNotification =
                    serde_json::from_value(envelope.result.ok_or(GateFault::Protocol)?)
                        .map_err(|_| GateFault::Protocol)?;
                if notification.kind != "upgrade"
                    || notification.message.is_empty()
                    || notification.message.len() > 1_024
                    || notification
                        .data
                        .as_ref()
                        .is_some_and(|value| !value.is_object())
                {
                    return Err(GateFault::Protocol);
                }
                Ok(GateInbound::ReconnectRequired)
            }
            _ => Err(GateFault::Protocol),
        }
    }

    pub fn observe_socket_control(
        &mut self,
        control: SocketControl,
        received_at: Instant,
    ) -> Option<SocketControl> {
        self.last_socket_control_at = Some(received_at);
        match control {
            SocketControl::Ping(payload) => Some(SocketControl::Pong(payload)),
            SocketControl::Pong(_) => None,
        }
    }

    pub fn socket_alive(&self, now: Instant, timeout: Duration) -> bool {
        self.last_socket_control_at
            .and_then(|last| now.checked_duration_since(last))
            .is_some_and(|elapsed| elapsed <= timeout)
    }

    fn apply_ack(
        &mut self,
        action: SubscriptionAction,
        payload: Option<Vec<String>>,
        result: Option<Value>,
        error: Option<GateError>,
    ) -> Result<GateInbound, GateFault> {
        let echoed = match parse_echoed_contracts(payload) {
            Ok(contracts) => contracts,
            Err(fault) => return self.latch(fault),
        };
        let expected = match self.pending.get(&action) {
            Some(expected) => expected,
            None => return self.latch(GateFault::UnexpectedAcknowledgement),
        };
        if &echoed != expected {
            return self.latch(GateFault::UnexpectedAcknowledgement);
        }
        let Some(result) = result else {
            return self.latch(GateFault::Protocol);
        };
        let acknowledgement: SubscriptionAcknowledgement = match serde_json::from_value(result) {
            Ok(acknowledgement) => acknowledgement,
            Err(_) => return self.latch(GateFault::Protocol),
        };
        match (error, acknowledgement.status.as_str()) {
            (None, "success") => {}
            (Some(error), "fail")
                if error.code != 0 && !error.message.is_empty() && error.message.len() <= 1_024 =>
            {
                return self.latch(GateFault::SubscriptionRejected);
            }
            _ => return self.latch(GateFault::Protocol),
        }
        let delta = self
            .pending
            .remove(&action)
            .expect("pending acknowledgement was validated");
        match action {
            SubscriptionAction::Subscribe => self.subscribed_contracts.extend(delta),
            SubscriptionAction::Unsubscribe => {
                for contract in delta {
                    self.subscribed_contracts.remove(&contract);
                    self.exchange_times.remove(&contract);
                }
            }
        }
        Ok(GateInbound::SubscriptionAcknowledged(action))
    }

    fn latch<T>(&mut self, fault: GateFault) -> Result<T, GateFault> {
        self.fault = Some(fault);
        Err(fault)
    }

    fn decode_bbo(&mut self, result: Value, received_at: u64) -> Result<GateInbound, GateFault> {
        let update: BookTicker = serde_json::from_value(result).map_err(|_| GateFault::Protocol)?;
        let contract = Contract::parse(&update.contract)?;
        if !self.subscribed_contracts.contains(&contract) {
            return Err(GateFault::SubscriptionNotAcknowledged);
        }
        let zero = Fixed18::parse("0").expect("zero is representable");
        if received_at == 0
            || update.update_id == 0
            || update.exchange_time_ms == 0
            || update.exchange_time_ms > i64::MAX as u64
        {
            return Err(GateFault::Protocol);
        }
        let bid_empty = update.bid.is_none() && update.bid_size == zero;
        let ask_empty = update.ask.is_none() && update.ask_size == zero;
        if bid_empty || ask_empty {
            if (update.bid.is_none() != (update.bid_size == zero))
                || (update.ask.is_none() != (update.ask_size == zero))
            {
                return Err(GateFault::Protocol);
            }
            return Ok(GateInbound::ReconnectRequired);
        }
        let (Some(bid), Some(ask)) = (update.bid, update.ask) else {
            return Err(GateFault::Protocol);
        };
        if bid <= zero
            || ask <= zero
            || update.bid_size <= zero
            || update.ask_size <= zero
            || bid > ask
        {
            return Err(GateFault::Protocol);
        }
        if self
            .exchange_times
            .get(&contract)
            .is_some_and(|previous| update.exchange_time_ms < *previous)
        {
            return Err(GateFault::ExchangeTimeRollback);
        }
        let receive_sequence = self.next_receive_sequence;
        self.next_receive_sequence = self
            .next_receive_sequence
            .checked_add(1)
            .ok_or(GateFault::ReceiveSequenceOverflow)?;
        self.exchange_times
            .insert(contract.clone(), update.exchange_time_ms);
        Ok(GateInbound::Bbo(BboEvent {
            receive_sequence,
            contract,
            bid,
            ask,
            exchange_time_ms: update.exchange_time_ms,
            received_at,
        }))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GateEnvelope {
    time: u64,
    time_ms: u64,
    channel: String,
    event: String,
    #[serde(default)]
    conn_id: Option<String>,
    #[serde(default)]
    trace_id: Option<String>,
    #[serde(default)]
    payload: Option<Vec<String>>,
    #[serde(default)]
    result: Option<Value>,
    #[serde(default)]
    error: Option<GateError>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GateError {
    code: i64,
    message: String,
}

fn validate_connection_metadata(
    conn_id: Option<&str>,
    trace_id: Option<&str>,
) -> Result<(), GateFault> {
    let lowercase_hex = |value: &str, length: usize| {
        value.len() == length
            && value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
    };
    if conn_id.is_some_and(|value| !lowercase_hex(value, 16))
        || trace_id.is_some_and(|value| !lowercase_hex(value, 32))
    {
        return Err(GateFault::Protocol);
    }
    Ok(())
}

fn parse_echoed_contracts(payload: Option<Vec<String>>) -> Result<BTreeSet<Contract>, GateFault> {
    let payload = payload.ok_or(GateFault::UnexpectedAcknowledgement)?;
    if !(1..=30).contains(&payload.len()) {
        return Err(GateFault::Protocol);
    }
    let mut contracts = BTreeSet::new();
    for raw in payload {
        let contract = Contract::parse(&raw)?;
        if !contracts.insert(contract) {
            return Err(GateFault::Protocol);
        }
    }
    Ok(contracts)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubscriptionAcknowledgement {
    status: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BookTicker {
    #[serde(rename = "t")]
    exchange_time_ms: u64,
    #[serde(rename = "u")]
    #[serde(deserialize_with = "deserialize_gate_u64")]
    update_id: u64,
    #[serde(rename = "s")]
    contract: String,
    #[serde(rename = "b", deserialize_with = "deserialize_gate_optional_fixed18")]
    bid: Option<Fixed18>,
    #[serde(rename = "B", deserialize_with = "deserialize_gate_fixed18")]
    bid_size: Fixed18,
    #[serde(rename = "a", deserialize_with = "deserialize_gate_optional_fixed18")]
    ask: Option<Fixed18>,
    #[serde(rename = "A", deserialize_with = "deserialize_gate_fixed18")]
    ask_size: Fixed18,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SystemNotification {
    #[serde(rename = "type")]
    kind: String,
    #[serde(rename = "msg")]
    message: String,
    #[serde(default)]
    data: Option<Value>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum GateUnsigned {
    Integer(u64),
    Text(String),
}

fn deserialize_gate_u64<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    match GateUnsigned::deserialize(deserializer)? {
        GateUnsigned::Integer(value) => Ok(value),
        GateUnsigned::Text(value) => value.parse().map_err(serde::de::Error::custom),
    }
}

fn deserialize_gate_optional_fixed18<'de, D>(deserializer: D) -> Result<Option<Fixed18>, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = String::deserialize(deserializer)?;
    if raw.is_empty() {
        Ok(None)
    } else {
        Fixed18::parse(&raw)
            .map(Some)
            .map_err(serde::de::Error::custom)
    }
}

fn deserialize_gate_fixed18<'de, D>(deserializer: D) -> Result<Fixed18, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = String::deserialize(deserializer)?;
    Fixed18::parse(&raw).map_err(serde::de::Error::custom)
}

struct RejectDuplicateKeys;

impl<'de> Deserialize<'de> for RejectDuplicateKeys {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(RejectDuplicateKeyVisitor)
    }
}

struct RejectDuplicateKeyVisitor;

impl<'de> serde::de::Visitor<'de> for RejectDuplicateKeyVisitor {
    type Value = RejectDuplicateKeys;

    fn expecting(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("valid JSON without duplicate object keys")
    }

    fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
        Ok(RejectDuplicateKeys)
    }

    fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
        Ok(RejectDuplicateKeys)
    }

    fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
        Ok(RejectDuplicateKeys)
    }

    fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
        Ok(RejectDuplicateKeys)
    }

    fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
        Ok(RejectDuplicateKeys)
    }

    fn visit_string<E>(self, _: String) -> Result<Self::Value, E> {
        Ok(RejectDuplicateKeys)
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(RejectDuplicateKeys)
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(RejectDuplicateKeys)
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: serde::de::SeqAccess<'de>,
    {
        while sequence.next_element::<RejectDuplicateKeys>()?.is_some() {}
        Ok(RejectDuplicateKeys)
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: serde::de::MapAccess<'de>,
    {
        let mut keys = BTreeSet::new();
        while let Some(key) = map.next_key::<String>()? {
            if !keys.insert(key) {
                return Err(serde::de::Error::custom("duplicate JSON object key"));
            }
            map.next_value::<RejectDuplicateKeys>()?;
        }
        Ok(RejectDuplicateKeys)
    }
}
