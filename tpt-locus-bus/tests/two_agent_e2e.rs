//! End-to-end test: two concurrent agents communicate over the NATS bus and
//! update shared state. This is the Phase 2 "two concurrent agent processes
//! exchange messages" check, expressed as two concurrent agent loops over a
//! real NATS connection. Run `docker compose up -d` first; the test skips
//! gracefully if no broker is reachable so `cargo test` stays green locally.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use tpt_locus_bus::{subject, Bus, BusMessage, DEFAULT_NATS_URL};
use tpt_locus_core::agent::{AgentId, AgentState};
use tokio::sync::Mutex;

async fn run_agent(bus: Bus, id: AgentId, done: Arc<Mutex<HashSet<String>>>) {
    let mut sub = bus.subscribe(&subject::task_assigned(id)).await.unwrap();
    while let Some(Ok(msg)) = sub.next().await {
        if let BusMessage::TaskAssigned {
            agent_id: _,
            task_id,
            goal,
            ..
        } = msg
        {
            bus.publish(
                &subject::status(id),
                &BusMessage::StatusUpdate {
                    agent_id: id,
                    state: AgentState::Thinking,
                    detail: Some(format!("starting: {goal}")),
                    traceparent: None,
                },
            )
            .await
            .unwrap();
            // Tool execution would happen here (Phase 6); simulate completion.
            bus.publish(
                &subject::results(id),
                &BusMessage::Result {
                    agent_id: id,
                    task_id: task_id.clone(),
                    payload: serde_json::json!({ "ok": true }),
                    traceparent: None,
                },
            )
            .await
            .unwrap();
            done.lock().await.insert(task_id);
        }
    }
}

#[tokio::test]
async fn two_agents_exchange_over_nats_and_update_shared_state() {
    let bus = match Bus::connect(DEFAULT_NATS_URL, 1).await {
        Ok(b) => b,
        Err(_) => {
            eprintln!("NATS not reachable; skipping two_agent_e2e (run `docker compose up -d`)");
            return;
        }
    };

    let done: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let searcher = AgentId::new();
    let coder = AgentId::new();

    let h1 = tokio::spawn(run_agent(bus.clone(), searcher, done.clone()));
    let h2 = tokio::spawn(run_agent(bus.clone(), coder, done.clone()));

    // Let both agents subscribe before dispatching.
    tokio::time::sleep(Duration::from_millis(300)).await;

    bus.publish(
        &subject::task_assigned(searcher),
        &BusMessage::TaskAssigned {
            agent_id: searcher,
            task_id: "research".into(),
            goal: "research the topic".into(),
            traceparent: None,
        },
    )
    .await
    .unwrap();
    bus.publish(
        &subject::task_assigned(coder),
        &BusMessage::TaskAssigned {
            agent_id: coder,
            task_id: "implement".into(),
            goal: "implement the solution".into(),
            traceparent: None,
        },
    )
    .await
    .unwrap();

    // Await propagation + result handling.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let completed = done.lock().await;
    assert!(completed.contains("research"), "searcher must report done");
    assert!(completed.contains("implement"), "coder must report done");
    assert_eq!(completed.len(), 2);

    h1.abort();
    h2.abort();
}
