//! Soak test of the publisher: batches and single messages sent from several tasks at once to a
//! standard and a FIFO queue while SQS throttles and slows calls, fails batch entries and loses the
//! answers of batch calls that applied ([`ChaosSqs`]). Checked: every message reported sent is in
//! the queue exactly once; one reported failed is in it only when a lost answer explains it;
//! results come back in input order, with their message ids; FIFO messages of a group are stored in
//! the order they were given.
//!
//! The clock is paused. `FANFERRO_SOAK_SEEDS=100` runs seeds 1-100, `FANFERRO_SOAK_SEED=7` one,
//! and `FANFERRO_SOAK_MESSAGES` sets the messages per run, as for the consumer soak.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;

use super::*;
use crate::backend::StringMap;
use crate::backend::memory::MemoryBroker;
use crate::backend::testing::{ChaosRates, ChaosSqs};
use crate::client::ClientConfig;
use crate::types::MessageAttributes;

/// The faults of a soak run.
const RATES: ChaosRates = ChaosRates {
    slow: 0.2,
    max_delay: Duration::from_millis(800),
    receive_error: 0.0,
    batch_call_error: 0.05,
    entry_error: 0.1,
    lost_answer: 0.03,
    send_error: 0.05,
    lookup_time: Duration::ZERO,
};

fn env_number(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|value| value.parse().ok())
}

/// What one run sent: the outcome of each message, by its index.
#[derive(Default)]
struct Outcomes {
    sent: BTreeMap<usize, Receipt>,
    failed: BTreeMap<usize, Error>,
}

fn outgoing(index: usize, groups: Option<usize>, seed: u64) -> OutgoingMessage {
    OutgoingMessage {
        wire: WireMessage::new(Bytes::from(format!("{index}")), MessageAttributes::new()),
        message_id: format!("{seed}-{index}"),
        group_id: groups.map(|groups| format!("g{}", index % groups)),
        ..OutgoingMessage::default()
    }
}

async fn run(seed: u64, messages: usize, fifo: bool) {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let chaos = Arc::new(ChaosSqs::new(backend.sqs.clone(), RATES, seed));
    backend.sqs = chaos.clone();
    let config = ClientConfig::default();
    let client = Client::with_backend(backend, config).unwrap();
    let (name, attributes) = if fifo {
        ("out.fifo", StringMap::from([("FifoQueue".to_string(), "true".to_string())]))
    } else {
        ("out", StringMap::new())
    };
    let url = broker.backend().sqs.create_queue(name, &attributes, &StringMap::new()).await.unwrap();
    let destination =
        Destination::Queue { url: url.clone(), fifo, content_based_deduplication: false, max_message_size: None };
    let groups = fifo.then_some(1 + (seed % 5) as usize);

    // Several publishers at once, each with its own slice of the messages: batches of random
    // sizes, and single messages.
    let publishers = 1 + (seed % 4) as usize;
    let mut tasks = tokio::task::JoinSet::new();
    for publisher in 0..publishers {
        let client = client.clone();
        let destination = destination.clone();
        let chaos = chaos.clone();
        tasks.spawn(async move {
            let mine: Vec<usize> = (publisher..messages).step_by(publishers).collect();
            let mut outcomes = Outcomes::default();
            let mut rest = mine.as_slice();
            while !rest.is_empty() {
                let take = 1 + (chaos.random() * 30.0) as usize;
                let (now, later) = rest.split_at(take.min(rest.len()));
                rest = later;
                if chaos.random() < 0.2 {
                    for &index in now {
                        match client.publish(&destination, outgoing(index, groups, seed)).await {
                            Ok(receipt) => {
                                outcomes.sent.insert(index, receipt);
                            }
                            Err(error) => {
                                outcomes.failed.insert(index, error);
                            }
                        }
                    }
                    continue;
                }
                let batch = now.iter().map(|&index| outgoing(index, groups, seed)).collect();
                let results = client.publish_batch(&destination, batch).await.unwrap();
                assert_eq!(results.len(), now.len(), "seed {seed}: a result for each message");
                for (&index, result) in now.iter().zip(results) {
                    match result {
                        Ok(receipt) => {
                            assert_eq!(
                                receipt.message_id,
                                format!("{seed}-{index}"),
                                "seed {seed}: results in input order"
                            );
                            outcomes.sent.insert(index, receipt);
                        }
                        Err(error) => {
                            outcomes.failed.insert(index, error);
                        }
                    }
                }
            }
            outcomes
        });
    }
    let mut outcomes = Outcomes::default();
    while let Some(done) = tasks.join_next().await {
        let done = done.unwrap();
        outcomes.sent.extend(done.sent);
        outcomes.failed.extend(done.failed);
    }
    assert_eq!(outcomes.sent.len() + outcomes.failed.len(), messages, "seed {seed}: an outcome for each message");

    let stored = broker.queue_messages(&url).unwrap();
    let mut copies: BTreeMap<usize, usize> = BTreeMap::new();
    let mut order: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for message in &stored {
        let index: usize = message.body.parse().unwrap();
        *copies.entry(index).or_default() += 1;
        if let Some(groups) = groups {
            order.entry(format!("g{}", index % groups)).or_default().push(index);
        }
    }
    let lost_answers = chaos.counts.lost_answers.load(Ordering::Relaxed);
    let mut unexplained = Vec::new();
    for (index, receipt) in &outcomes.sent {
        let count = copies.get(index).copied().unwrap_or(0);
        assert_eq!(
            count, 1,
            "seed {seed} (fifo: {fifo}): message {index} was reported sent ({receipt:?}) and stored {count} times"
        );
    }
    for (index, error) in &outcomes.failed {
        let count = copies.get(index).copied().unwrap_or(0);
        assert!(
            count <= 1,
            "seed {seed} (fifo: {fifo}): message {index} failed ({error}) and was stored {count} times"
        );
        if count == 1 {
            unexplained.push(*index);
        }
    }
    // Stored though reported failed: only messages of a call whose answer was lost (up to ten each).
    assert!(
        unexplained.len() <= 10 * lost_answers,
        "seed {seed} (fifo: {fifo}): {} failed messages were stored, {lost_answers} answers lost",
        unexplained.len()
    );
    // A FIFO group's messages are stored in the order they were given (each publisher gives its
    // own in ascending order, and a group's messages come from one publisher when there are as
    // many groups as publishers, or a multiple: so check each publisher's share).
    for (group, indexes) in &order {
        for publisher in 0..publishers {
            let mine: Vec<usize> = indexes.iter().copied().filter(|index| index % publishers == publisher).collect();
            let mut sorted = mine.clone();
            sorted.sort_unstable();
            assert_eq!(mine, sorted, "seed {seed}: group {group} of publisher {publisher} stored out of order");
        }
    }
    println!(
        "publish soak seed {seed} (fifo: {fifo}): {messages} messages, {} sent, {} failed ({} stored), \
         chaos: {} call errors, {} entry errors, {} lost answers, {} send errors",
        outcomes.sent.len(),
        outcomes.failed.len(),
        unexplained.len(),
        chaos.counts.batch_call_errors.load(Ordering::Relaxed),
        chaos.counts.entry_errors.load(Ordering::Relaxed),
        lost_answers,
        chaos.counts.send_errors.load(Ordering::Relaxed),
    );
}

#[test]
fn publisher_soak_under_faults() {
    let messages = env_number("FANFERRO_SOAK_MESSAGES").unwrap_or(300) as usize;
    let seeds: Vec<u64> = match (env_number("FANFERRO_SOAK_SEED"), env_number("FANFERRO_SOAK_SEEDS")) {
        (Some(seed), _) => vec![seed],
        (None, Some(count)) => (1..=count).collect(),
        (None, None) => (1..=5).collect(),
    };
    for seed in seeds {
        for fifo in [false, true] {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .unwrap()
                .block_on(run(seed, messages, fifo));
        }
    }
}
