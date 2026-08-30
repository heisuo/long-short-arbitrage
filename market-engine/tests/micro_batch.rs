use std::{sync::Arc, time::Duration};

use market_engine::{
    Fixed18,
    gate::Contract,
    market::{
        BboEvent, MarketFault, MicroBatchBuffer, run_event_driven_loop, run_micro_batch_loop,
    },
};
use tokio::sync::{mpsc, watch};

fn bbo(sequence: u64, contract: &str, bid: &str, ask: &str) -> BboEvent {
    BboEvent {
        receive_sequence: sequence,
        contract: Contract::parse(contract).unwrap(),
        bid: Fixed18::parse(bid).unwrap(),
        ask: Fixed18::parse(ask).unwrap(),
        exchange_time_ms: sequence,
        received_at: 1_786_330_923_000 + sequence,
    }
}

#[test]
fn batch_preserves_global_cross_contract_receive_order() {
    let buffer = MicroBatchBuffer::new(4);
    buffer.push(bbo(1, "ETH_USDT", "100", "101")).unwrap();
    buffer.push(bbo(2, "BTC_USDT", "200", "201")).unwrap();

    assert_eq!(
        buffer
            .swap()
            .iter()
            .map(|event| event.receive_sequence)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
}

#[test]
fn changed_quote_overflow_latches_a_fail_closed_fault() {
    let buffer = MicroBatchBuffer::new(1);
    buffer.push(bbo(1, "SOXL_USDT", "100", "101")).unwrap();

    assert_eq!(
        buffer.push(bbo(2, "SOXL_USDT", "101", "102")),
        Err(MarketFault::BufferOverflow)
    );
    assert!(buffer.is_faulted());
    assert_eq!(
        buffer.push(bbo(3, "BTC_USDT", "200", "201")),
        Err(MarketFault::BufferOverflow)
    );
}

#[test]
fn only_exact_duplicates_may_coalesce_when_the_buffer_is_full() {
    let buffer = MicroBatchBuffer::new(2);
    buffer.push(bbo(1, "SOXL_USDT", "100", "101")).unwrap();
    let mut duplicate = bbo(2, "SOXL_USDT", "100", "101");
    duplicate.exchange_time_ms = 1;
    assert!(!buffer.push_with_outcome(duplicate).unwrap());
    let unchanged_but_newer = bbo(3, "SOXL_USDT", "100", "101");
    assert!(buffer.push_with_outcome(unchanged_but_newer).unwrap());

    assert_eq!(
        buffer
            .swap()
            .iter()
            .map(|event| event.receive_sequence)
            .collect::<Vec<_>>(),
        vec![1, 3]
    );
}

#[test]
fn receive_sequence_regression_fails_closed_instead_of_reordering() {
    let buffer = MicroBatchBuffer::new(4);
    buffer.push(bbo(2, "ETH_USDT", "100", "101")).unwrap();

    assert_eq!(
        buffer.push(bbo(1, "BTC_USDT", "200", "201")),
        Err(MarketFault::ReceiveSequenceOutOfOrder)
    );
    assert!(buffer.is_faulted());
}

#[tokio::test(start_paused = true)]
async fn event_driven_loop_delivers_without_waiting_for_a_timer() {
    let buffer = Arc::new(MicroBatchBuffer::new(4));
    let (seen_tx, mut seen_rx) = mpsc::unbounded_channel();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task_buffer = Arc::clone(&buffer);
    let task = tokio::spawn(async move {
        run_event_driven_loop(
            task_buffer,
            move |queued| {
                seen_tx.send(queued.event.receive_sequence).unwrap();
                Ok(())
            },
            shutdown_rx,
        )
        .await
    });

    buffer.push(bbo(1, "ETH_USDT", "100", "101")).unwrap();
    buffer.push(bbo(2, "BTC_USDT", "200", "201")).unwrap();
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    assert_eq!(seen_rx.try_recv().unwrap(), 1);
    assert_eq!(seen_rx.try_recv().unwrap(), 2);
    shutdown_tx.send(true).unwrap();
    assert_eq!(task.await.unwrap(), Ok(()));
}

#[tokio::test(start_paused = true)]
async fn event_driven_overflow_latches_before_queued_event_is_evaluated() {
    let buffer = Arc::new(MicroBatchBuffer::new(1));
    let (seen_tx, mut seen_rx) = mpsc::unbounded_channel();
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let task_buffer = Arc::clone(&buffer);
    let task = tokio::spawn(async move {
        run_event_driven_loop(
            task_buffer,
            move |queued| {
                seen_tx.send(queued.event.receive_sequence).unwrap();
                Ok(())
            },
            shutdown_rx,
        )
        .await
    });

    buffer.push(bbo(1, "SOXL_USDT", "100", "101")).unwrap();
    assert_eq!(
        buffer.push(bbo(2, "SOXL_USDT", "101", "102")),
        Err(MarketFault::BufferOverflow)
    );
    tokio::task::yield_now().await;

    assert_eq!(task.await.unwrap(), Err(MarketFault::BufferOverflow));
    assert!(seen_rx.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn clear_active_wakes_no_spurious_event_driven_processor() {
    let buffer = Arc::new(MicroBatchBuffer::new(4));
    let (seen_tx, mut seen_rx) = mpsc::unbounded_channel();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task_buffer = Arc::clone(&buffer);
    let task = tokio::spawn(async move {
        run_event_driven_loop(
            task_buffer,
            move |queued| {
                seen_tx.send(queued.event.receive_sequence).unwrap();
                Ok(())
            },
            shutdown_rx,
        )
        .await
    });

    buffer.push(bbo(1, "SOXL_USDT", "100", "101")).unwrap();
    buffer.clear_active().unwrap();
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    assert!(seen_rx.try_recv().is_err());
    shutdown_tx.send(true).unwrap();
    assert_eq!(task.await.unwrap(), Ok(()));
}

#[tokio::test]
async fn control_transition_invalidates_an_event_already_popped_by_the_evaluator() {
    let buffer = MicroBatchBuffer::new(4);
    buffer.push(bbo(1, "SOXL_USDT", "100", "101")).unwrap();
    let queued = buffer.next_event().await.unwrap();

    buffer.clear_active().unwrap();

    assert!(!buffer.is_current_generation(queued.generation));
}

#[tokio::test]
async fn identical_quote_retransmission_is_queued_again_after_a_control_transition() {
    let buffer = MicroBatchBuffer::new(4);
    buffer.push(bbo(1, "SOXL_USDT", "100", "101")).unwrap();
    let _popped = buffer.next_event().await.unwrap();
    buffer.clear_active().unwrap();
    let mut retransmission = bbo(2, "SOXL_USDT", "100", "101");
    retransmission.exchange_time_ms = 1;

    assert!(buffer.push_with_outcome(retransmission).unwrap());
    assert_eq!(buffer.next_event().await.unwrap().event.receive_sequence, 2);
}

#[tokio::test(start_paused = true)]
async fn event_driven_burst_drains_five_thousand_events_without_loss() {
    let buffer = Arc::new(MicroBatchBuffer::new(5_000));
    for sequence in 1..=5_000 {
        let contract = if sequence % 2 == 0 {
            "BTC_USDT"
        } else {
            "ETH_USDT"
        };
        let bid = sequence.to_string();
        let ask = (sequence + 1).to_string();
        buffer.push(bbo(sequence, contract, &bid, &ask)).unwrap();
    }
    assert_eq!(buffer.high_water_mark(), 5_000);

    let (seen_tx, mut seen_rx) = mpsc::unbounded_channel();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(run_event_driven_loop(
        Arc::clone(&buffer),
        move |queued| {
            seen_tx.send(queued.event.receive_sequence).unwrap();
            Ok(())
        },
        shutdown_rx,
    ));
    let mut seen = Vec::with_capacity(5_000);
    while seen.len() < 5_000 {
        seen.push(seen_rx.recv().await.unwrap());
    }
    assert_eq!(seen, (1..=5_000).collect::<Vec<_>>());
    assert_eq!(buffer.depth(), 0);

    shutdown_tx.send(true).unwrap();
    assert_eq!(task.await.unwrap(), Ok(()));
}

#[tokio::test(start_paused = true)]
async fn loop_swaps_non_empty_batches_on_the_100_millisecond_interval() {
    let buffer = Arc::new(MicroBatchBuffer::new(4));
    let (batch_tx, mut batch_rx) = mpsc::unbounded_channel();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task_buffer = Arc::clone(&buffer);
    let task = tokio::spawn(async move {
        run_micro_batch_loop(
            task_buffer,
            move |batch| {
                batch_tx.send(batch).unwrap();
                Ok(())
            },
            shutdown_rx,
        )
        .await
    });
    tokio::task::yield_now().await;
    buffer.push(bbo(1, "SOXL_USDT", "100", "101")).unwrap();

    tokio::time::advance(Duration::from_millis(99)).await;
    tokio::task::yield_now().await;
    assert!(batch_rx.try_recv().is_err());
    tokio::time::advance(Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    let batch = batch_rx.try_recv().unwrap();
    assert_eq!(batch[0].receive_sequence, 1);

    shutdown_tx.send(true).unwrap();
    tokio::task::yield_now().await;
    assert_eq!(task.await.unwrap(), Ok(()));
}

#[tokio::test(start_paused = true)]
async fn loop_stops_before_processing_any_batch_after_overflow() {
    let buffer = Arc::new(MicroBatchBuffer::new(1));
    buffer.push(bbo(1, "SOXL_USDT", "100", "101")).unwrap();
    assert_eq!(
        buffer.push(bbo(2, "SOXL_USDT", "101", "102")),
        Err(MarketFault::BufferOverflow)
    );
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let result = run_micro_batch_loop(
        buffer,
        move |_batch| {
            shutdown_tx.send(true).unwrap();
            Ok(())
        },
        shutdown_rx,
    )
    .await;

    assert_eq!(result, Err(MarketFault::BufferOverflow));
}

#[tokio::test(start_paused = true)]
async fn producer_fault_while_loop_waits_prevents_the_ready_batch_from_reaching_processor() {
    let buffer = Arc::new(MicroBatchBuffer::new(1));
    let (batch_tx, mut batch_rx) = mpsc::unbounded_channel();
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let task_buffer = Arc::clone(&buffer);
    let task = tokio::spawn(async move {
        run_micro_batch_loop(
            task_buffer,
            move |batch| {
                batch_tx.send(batch).unwrap();
                Ok(())
            },
            shutdown_rx,
        )
        .await
    });
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    buffer.push(bbo(1, "SOXL_USDT", "100", "101")).unwrap();
    assert_eq!(
        buffer.push(bbo(2, "SOXL_USDT", "101", "102")),
        Err(MarketFault::BufferOverflow)
    );

    tokio::time::advance(Duration::from_millis(100)).await;
    tokio::task::yield_now().await;

    assert_eq!(task.await.unwrap(), Err(MarketFault::BufferOverflow));
    assert!(batch_rx.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn sequence_regression_while_loop_waits_also_blocks_the_ready_batch() {
    let buffer = Arc::new(MicroBatchBuffer::new(4));
    let (batch_tx, mut batch_rx) = mpsc::unbounded_channel();
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let task_buffer = Arc::clone(&buffer);
    let task = tokio::spawn(async move {
        run_micro_batch_loop(
            task_buffer,
            move |batch| {
                batch_tx.send(batch).unwrap();
                Ok(())
            },
            shutdown_rx,
        )
        .await
    });
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    buffer.push(bbo(2, "SOXL_USDT", "100", "101")).unwrap();
    assert_eq!(
        buffer.push(bbo(1, "BTC_USDT", "200", "201")),
        Err(MarketFault::ReceiveSequenceOutOfOrder)
    );

    tokio::time::advance(Duration::from_millis(100)).await;
    tokio::task::yield_now().await;

    assert_eq!(
        task.await.unwrap(),
        Err(MarketFault::ReceiveSequenceOutOfOrder)
    );
    assert!(batch_rx.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn missed_intervals_are_skipped_instead_of_burst_replayed() {
    let buffer = Arc::new(MicroBatchBuffer::new(4));
    let processor_buffer = Arc::clone(&buffer);
    let task_buffer = Arc::clone(&buffer);
    let (batch_tx, mut batch_rx) = mpsc::unbounded_channel();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(async move {
        run_micro_batch_loop(
            task_buffer,
            move |batch| {
                let sequence = batch[0].receive_sequence;
                batch_tx.send(sequence).unwrap();
                if sequence == 1 {
                    processor_buffer
                        .push(bbo(2, "SOXL_USDT", "101", "102"))
                        .unwrap();
                }
                Ok(())
            },
            shutdown_rx,
        )
        .await
    });
    tokio::task::yield_now().await;
    buffer.push(bbo(1, "SOXL_USDT", "100", "101")).unwrap();

    tokio::time::advance(Duration::from_millis(500)).await;
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert_eq!(batch_rx.try_recv().unwrap(), 1);
    assert!(batch_rx.try_recv().is_err());

    shutdown_tx.send(true).unwrap();
    tokio::task::yield_now().await;
    assert_eq!(task.await.unwrap(), Ok(()));
}
