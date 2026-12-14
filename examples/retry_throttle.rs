//! A paginated API pull demonstrating node-level retry, `Retry-After` backoff,
//! state-carrying resumption, and shared throttling across retries.
//!
//! Run with `cargo run --example retry_throttle`.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use berylx::{task, to_mermaid, Backoff, Error, Outcome, RetryPolicy, Root, Throttle};

#[derive(Clone, Debug, Default)]
struct SyncJob {
    cursor: u32,
    items: Vec<String>,
    retry_after_ms: Option<u64>,
}

fn main() {
    let attempts = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&attempts);

    // Shared quota: at most 5 requests per 100ms across every caller sharing it.
    let api_quota = Throttle::rate(NonZeroUsize::new(5).unwrap(), Duration::from_millis(100));

    let fetch_pages = task("fetch_pages", move |mut job: SyncJob| {
        let call = counter.fetch_add(1, Ordering::SeqCst) + 1;
        job.retry_after_ms = None;

        if call == 2 {
            // Transient 429: keep the pages already collected and hand Retry-After to the policy.
            job.retry_after_ms = Some(20);
            return Outcome::Err(job, Error::new("rate_limited", "HTTP 429 Too Many Requests"));
        }

        job.items.push(format!("page-{}", job.cursor));
        job.cursor += 1;

        if job.cursor < 3 {
            Outcome::Err(job, Error::new("timeout", "next page timed out"))
        } else {
            Outcome::Ok(job)
        }
    });

    let policy = RetryPolicy::<SyncJob>::new(5)
        .with_backoff(Backoff::ExponentialJitter)
        .with_base_delay(Duration::from_millis(10))
        .with_max_delay(Duration::from_millis(100))
        .when_codes(["rate_limited", "timeout"])
        .with_delay_for(|job, _err, _attempt| job.retry_after_ms.map(Duration::from_millis))
        .with_throttle(api_quota);

    let workflow = fetch_pages.retry_with(policy).then(task("finalize", Outcome::Ok));

    println!("Workflow graph:\n{}", to_mermaid(&workflow));

    let mut root = Root::new(SyncJob::default());
    let outcome = root.run(&workflow);

    assert!(outcome.is_ok());
    println!("Synced after {} calls: {:?}", attempts.load(Ordering::SeqCst), root.state().items);
}
