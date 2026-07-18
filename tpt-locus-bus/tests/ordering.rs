//! Ordering + backpressure guarantees on the live NATS bus. Requires a running
//! broker (`docker compose up -d`); skips gracefully otherwise so
//! `cargo test` stays green without infra.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tpt_locus_bus::{subject, Backpressure, Bus, BusMessage, DEFAULT_NATS_URL};
use tpt_locus_core::agent::AgentId;

#[tokio::test]
async fn messages_on_a_subject_arrive_in_publish_order() {
    let bus = match Bus::connect(DEFAULT_NATS_URL, 1).await {
        Ok(b) => b,
        Err(_) => {
            eprintln!("NATS not reachable; skipping ordering test (run `docker compose up -d`)");
            return;
        }
    };

    let agent = AgentId::new();
    let sub = bus.subscribe(&subject::status(agent)).await.unwrap();

    let count = 50usize;
    for i in 0..count {
        bus.publish(
            &subject::status(agent),
            &BusMessage::StatusUpdate {
                agent_id: agent,
                state: tpt_locus_core::agent::AgentState::Thinking,
                detail: Some(i.to_string()),
                traceparent: None,
            },
        )
        .await
        .unwrap();
    }

    let mut received = Vec::new();
    let collect = tokio::spawn(async move {
        let mut sub = sub;
        while let Some(Ok(BusMessage::StatusUpdate { detail, .. })) = sub.next().await {
            if let Some(d) = detail {
                received.push(d.parse::<usize>().unwrap());
                if received.len() == count {
                    break;
                }
            }
        }
        received
    });

    let received = tokio::time::timeout(Duration::from_secs(5), collect)
        .await
        .expect("timed out collecting messages")
        .unwrap();

    let expected: Vec<usize> = (0..count).collect();
    assert_eq!(
        received, expected,
        "messages must be delivered in FIFO order per subject"
    );
}

#[tokio::test]
async fn backpressure_bounds_unacked_publishes() {
    let bus = match Bus::connect(DEFAULT_NATS_URL, 1).await {
        Ok(b) => b,
        Err(_) => {
            eprintln!(
                "NATS not reachable; skipping backpressure test (run `docker compose up -d`)"
            );
            return;
        }
    };

    let agent = AgentId::new();
    let bp = Backpressure::new(4);
    let in_flight = Arc::new(AtomicUsize::new(0));

    let mut tasks = Vec::new();
    for i in 0..16usize {
        let bus = bus.clone();
        let bp = bp.clone();
        let in_flight = in_flight.clone();
        tasks.push(tokio::spawn(async move {
            let _permit = bp.acquire().await.unwrap();
            in_flight.fetch_add(1, Ordering::SeqCst);
            let peak = in_flight.load(Ordering::SeqCst);
            bus.publish(
                &subject::status(agent),
                &BusMessage::StatusUpdate {
                    agent_id: agent,
                    state: tpt_locus_core::agent::AgentState::Thinking,
                    detail: Some(i.to_string()),
                    traceparent: None,
                },
            )
            .await
            .unwrap();
            in_flight.fetch_sub(1, Ordering::SeqCst);
            peak
        }));
    }

    let mut max_observed = 0;
    for t in tasks {
        max_observed = max_observed.max(t.await.unwrap());
    }
    assert!(
        max_observed <= 4,
        "in-flight publishes should never exceed capacity (saw {max_observed})"
    );
}
