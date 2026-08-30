use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};

use tokio::sync::{Notify, watch};

use crate::{Fixed18, gate::Contract};

pub const MICRO_BATCH_PERIOD: Duration = Duration::from_millis(100);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BboEvent {
    pub receive_sequence: u64,
    pub contract: Contract,
    pub bid: Fixed18,
    pub ask: Fixed18,
    pub exchange_time_ms: u64,
    /// Unix epoch milliseconds captured by the local receiver.
    pub received_at: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueuedBbo {
    pub event: BboEvent,
    pub generation: u64,
    enqueued_at: Instant,
}

impl QueuedBbo {
    pub fn queued_for(&self) -> Duration {
        self.enqueued_at.elapsed()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MarketFault {
    BufferOverflow,
    GenerationOverflow,
    ReceiveSequenceOutOfOrder,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct QuoteIdentity {
    bid: Fixed18,
    ask: Fixed18,
    exchange_time_ms: u64,
}

struct BufferState {
    active: VecDeque<QueuedEvent>,
    latest_quotes: BTreeMap<Contract, QuoteIdentity>,
    last_receive_sequence: Option<u64>,
    high_water_mark: usize,
    generation: u64,
    fault: Option<MarketFault>,
}

struct QueuedEvent {
    event: BboEvent,
    enqueued_at: Instant,
    generation: u64,
}

pub struct MicroBatchBuffer {
    capacity: usize,
    state: Mutex<BufferState>,
    ready: Notify,
}

impl MicroBatchBuffer {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            state: Mutex::new(BufferState {
                active: VecDeque::with_capacity(capacity),
                latest_quotes: BTreeMap::new(),
                last_receive_sequence: None,
                high_water_mark: 0,
                generation: 0,
                fault: None,
            }),
            ready: Notify::new(),
        }
    }

    pub fn push(&self, event: BboEvent) -> Result<(), MarketFault> {
        self.push_with_outcome(event).map(|_| ())
    }

    pub fn push_with_outcome(&self, event: BboEvent) -> Result<bool, MarketFault> {
        {
            let mut state = self.lock();
            if let Some(fault) = state.fault {
                return Err(fault);
            }
            if state
                .last_receive_sequence
                .is_some_and(|previous| event.receive_sequence <= previous)
            {
                state.fault = Some(MarketFault::ReceiveSequenceOutOfOrder);
                return Err(MarketFault::ReceiveSequenceOutOfOrder);
            }
            state.last_receive_sequence = Some(event.receive_sequence);

            let identity = QuoteIdentity {
                bid: event.bid,
                ask: event.ask,
                exchange_time_ms: event.exchange_time_ms,
            };
            if state.latest_quotes.get(&event.contract) == Some(&identity) {
                return Ok(false);
            }
            if state.active.len() >= self.capacity {
                state.fault = Some(MarketFault::BufferOverflow);
                return Err(MarketFault::BufferOverflow);
            }
            state.latest_quotes.insert(event.contract.clone(), identity);
            let generation = state.generation;
            state.active.push_back(QueuedEvent {
                event,
                enqueued_at: Instant::now(),
                generation,
            });
            state.high_water_mark = state.high_water_mark.max(state.active.len());
        }
        self.ready.notify_one();
        Ok(true)
    }

    pub fn swap(&self) -> Vec<BboEvent> {
        self.take_batch().unwrap_or_default()
    }

    pub fn take_batch(&self) -> Result<Vec<BboEvent>, MarketFault> {
        let mut state = self.lock();
        if let Some(fault) = state.fault {
            return Err(fault);
        }
        Ok(state.active.drain(..).map(|queued| queued.event).collect())
    }

    pub async fn next_event(&self) -> Result<QueuedBbo, MarketFault> {
        loop {
            let notified = self.ready.notified();
            if let Some(queued) = self.pop_event()? {
                return Ok(QueuedBbo {
                    event: queued.event,
                    generation: queued.generation,
                    enqueued_at: queued.enqueued_at,
                });
            }
            notified.await;
        }
    }

    pub const fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn depth(&self) -> usize {
        self.lock().active.len()
    }

    pub fn high_water_mark(&self) -> usize {
        self.lock().high_water_mark
    }

    pub fn is_faulted(&self) -> bool {
        self.lock().fault.is_some()
    }

    pub fn fault(&self) -> Option<MarketFault> {
        self.lock().fault
    }

    pub fn is_current_generation(&self, generation: u64) -> bool {
        let state = self.lock();
        state.fault.is_none() && state.generation == generation
    }

    /// Starts a new public-WebSocket receive-sequence domain after a full
    /// authoritative resnapshot has closed the execution fence.
    pub fn reset_generation(&self) -> Result<(), MarketFault> {
        let mut state = self.lock();
        if let Some(fault) = state.fault {
            return Err(fault);
        }
        state.generation = match state.generation.checked_add(1) {
            Some(generation) => generation,
            None => {
                state.fault = Some(MarketFault::GenerationOverflow);
                return Err(MarketFault::GenerationOverflow);
            }
        };
        state.active.clear();
        state.latest_quotes.clear();
        state.last_receive_sequence = None;
        Ok(())
    }

    /// Discards trigger events rendered obsolete by a control-plan transition
    /// while preserving the public receive-sequence domain.
    pub fn clear_active(&self) -> Result<(), MarketFault> {
        let mut state = self.lock();
        if let Some(fault) = state.fault {
            return Err(fault);
        }
        state.generation = match state.generation.checked_add(1) {
            Some(generation) => generation,
            None => {
                state.fault = Some(MarketFault::GenerationOverflow);
                return Err(MarketFault::GenerationOverflow);
            }
        };
        state.active.clear();
        state.latest_quotes.clear();
        Ok(())
    }

    fn lock(&self) -> MutexGuard<'_, BufferState> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn pop_event(&self) -> Result<Option<QueuedEvent>, MarketFault> {
        let mut state = self.lock();
        if let Some(fault) = state.fault {
            return Err(fault);
        }
        Ok(state.active.pop_front())
    }
}

pub async fn run_event_driven_loop<F>(
    buffer: Arc<MicroBatchBuffer>,
    mut processor: F,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), MarketFault>
where
    F: FnMut(QueuedBbo) -> Result<(), MarketFault> + Send,
{
    loop {
        if let Some(fault) = buffer.fault() {
            return Err(fault);
        }
        if *shutdown.borrow() {
            return Ok(());
        }
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
            }
            queued = buffer.next_event() => {
                processor(queued?)?;
            }
        }
    }
}

pub async fn run_micro_batch_loop<F>(
    buffer: Arc<MicroBatchBuffer>,
    mut processor: F,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), MarketFault>
where
    F: FnMut(Vec<BboEvent>) -> Result<(), MarketFault> + Send,
{
    let mut interval = tokio::time::interval(MICRO_BATCH_PERIOD);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        if let Some(fault) = buffer.fault() {
            return Err(fault);
        }
        if *shutdown.borrow() {
            return Ok(());
        }
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
            }
            _ = interval.tick() => {
                let batch = buffer.take_batch()?;
                if !batch.is_empty() {
                    processor(batch)?;
                }
            }
        }
    }
}
