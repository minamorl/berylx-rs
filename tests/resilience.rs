//! Node-level retry policies, dynamic backoff, state carry/rewind, and shared throttling.

mod common;

use std::num::NonZeroUsize;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use berylx::{
    run, run_with, task, to_dot, to_mermaid, Audit, Backoff, Conflict, DryRun, Error, Merge, Node,
    Outcome, Real, Retry, RetryPolicy, RetryState, Root, Throttle, ThrottleStrategy, Throttled,
};
use common::Trail;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct FetchState {
    cursor: u32,
    retry_after_ms: Option<u64>,
    pages: Vec<u32>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct PeakCount(usize);

impl Merge for PeakCount {
    fn merge(base: &Self, left: Self, right: Self) -> Result<Self, Conflict> {
        Ok(Self(left.0 + right.0 - base.0))
    }
}

#[test]
fn node_retry_carries_state_by_default_for_cursor_resumption() {
    let fetch = task("fetch_pages", |mut s: FetchState| {
        s.pages.push(s.cursor);
        s.cursor += 1;
        if s.cursor < 3 {
            Outcome::Err(s, Error::new("timeout", "upstream timed out"))
        } else {
            Outcome::Ok(s)
        }
    })
    .retry_with(RetryPolicy::without_backoff(4).when_code("timeout"));

    let outcome = run(&fetch, FetchState::default());
    assert!(outcome.is_ok());
    assert_eq!(outcome.state().pages, vec![0, 1, 2]);
    assert_eq!(outcome.state().cursor, 3);
}

#[test]
fn node_retry_rewind_avoids_duplicate_partial_mutations() {
    let calls = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&calls);

    let build = task("build_batch", move |mut s: FetchState| {
        let attempt = counter.fetch_add(1, Ordering::SeqCst);
        s.pages.push(99);
        if attempt < 2 {
            Outcome::Err(s, Error::new("transient", "retry me"))
        } else {
            Outcome::Ok(s)
        }
    })
    .retry_with(RetryPolicy::without_backoff(3).rewind());

    let outcome = run(&build, FetchState::default());
    assert!(outcome.is_ok());
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(outcome.state().pages, vec![99]);
}

#[test]
fn node_retry_filters_errors_and_stops_immediately_on_non_retryable() {
    let calls = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&calls);

    let validate = task("validate", move |s: Trail| {
        counter.fetch_add(1, Ordering::SeqCst);
        Outcome::Err(s, Error::new("bad_request", "invalid payload"))
    })
    .retry_with(RetryPolicy::without_backoff(5).when_codes(["rate_limited", "timeout"]));

    let outcome = run(&validate, Trail::default());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(outcome.error().map(Error::code), Some("bad_request"));
    assert_eq!(outcome.error().and_then(Error::failed_node), Some("validate"));
    assert_eq!(outcome.error().map(Error::trace), Some(&["validate".to_owned()][..]));
}

#[test]
fn node_retry_honors_dynamic_retry_after_and_max_delay_cap() {
    let calls = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&calls);

    let policy = RetryPolicy::<FetchState>::new(3)
        .with_backoff(Backoff::None)
        .with_max_delay(Duration::from_millis(50))
        .when_code("rate_limited")
        .with_delay_for(|state, _err, _attempt| state.retry_after_ms.map(Duration::from_millis));

    let call = task("api", move |mut s: FetchState| {
        let n = counter.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            // Ask for 200ms, which must be capped to max_delay = 50ms.
            s.retry_after_ms = Some(200);
            Outcome::Err(s, Error::new("rate_limited", "429"))
        } else {
            s.retry_after_ms = None;
            Outcome::Ok(s)
        }
    })
    .retry_with(policy);

    let started = Instant::now();
    let outcome = run(&call, FetchState::default());
    let elapsed = started.elapsed();

    assert!(outcome.is_ok());
    assert!(elapsed >= Duration::from_millis(45), "expected capped delay >= 45ms, got {elapsed:?}");
    assert!(elapsed < Duration::from_millis(160), "expected cap at 50ms, got {elapsed:?}");
}

#[test]
fn backoff_fixed_linear_and_exponential_wait_as_configured() {
    let always = task("always", |t: Trail| Outcome::Err(t, Error::new("e", "err")));

    // Fixed: 2 retries * 25ms = 50ms
    let started = Instant::now();
    let _ = run(
        &always.clone().retry_with(
            RetryPolicy::new(3)
                .with_backoff(Backoff::Fixed)
                .with_base_delay(Duration::from_millis(25)),
        ),
        Trail::default(),
    );
    assert!(started.elapsed() >= Duration::from_millis(45));

    // Linear: 15ms + 30ms = 45ms
    let started = Instant::now();
    let _ = run(
        &always.clone().retry_with(
            RetryPolicy::new(3)
                .with_backoff(Backoff::Linear)
                .with_base_delay(Duration::from_millis(15)),
        ),
        Trail::default(),
    );
    assert!(started.elapsed() >= Duration::from_millis(40));

    // Exponential with max_delay cap: 20ms + min(40ms, 25ms) = 45ms
    let started = Instant::now();
    let _ = run(
        &always.retry_with(
            RetryPolicy::new(3)
                .with_backoff(Backoff::Exponential)
                .with_base_delay(Duration::from_millis(20))
                .with_max_delay(Duration::from_millis(25)),
        ),
        Trail::default(),
    );
    assert!(started.elapsed() >= Duration::from_millis(40));
}

#[test]
fn node_retry_composes_with_rescue_and_root() {
    let calls = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&calls);

    let wf = task("fetch", move |mut t: Trail| {
        counter.fetch_add(1, Ordering::SeqCst);
        t.push("fetch");
        Outcome::Err(t, Error::new("upstream_down", "503"))
    })
    .retry_with(RetryPolicy::without_backoff(2).when_code("upstream_down"))
    .rescue_with("fallback_cache", |mut t: Trail, err| {
        assert_eq!(err.code(), "upstream_down");
        t.push("cached");
        Outcome::Ok(t)
    });

    let mut root = Root::new(Trail::default());
    let outcome = root.run(&wf);
    assert!(outcome.is_ok());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(root.state().as_slice(), ["fetch", "fetch", "cached"]);
}

#[test]
fn throttle_rate_rejects_over_burst_and_waits_when_configured() {
    let reject_limiter = Throttle::rate(NonZeroUsize::new(2).unwrap(), Duration::from_millis(120))
        .reject_when_limited();
    assert_eq!(reject_limiter.strategy(), ThrottleStrategy::Reject);

    let wf = task("hit", |n: u32| Outcome::Ok(n + 1)).throttle(reject_limiter);
    assert_eq!(run(&wf, 0).ok(), Some(1));
    assert_eq!(run(&wf, 1).ok(), Some(2));
    let third = run(&wf, 2);
    assert_eq!(third.error().map(Error::code), Some("rate_limited"));
    assert_eq!(third.error().and_then(Error::failed_node), Some("throttle"));
    assert_eq!(third.state(), &2);

    // Wait mode paces calls past burst without returning an error.
    let wait_limiter = Throttle::rate(NonZeroUsize::new(2).unwrap(), Duration::from_millis(80))
        .with_burst(NonZeroUsize::new(1).unwrap());
    let paced = task("hit", |n: u32| Outcome::Ok(n + 1)).throttle(wait_limiter);

    let started = Instant::now();
    assert_eq!(run(&paced, 0).ok(), Some(1));
    assert_eq!(run(&paced, 1).ok(), Some(2));
    assert_eq!(run(&paced, 2).ok(), Some(3));
    assert!(
        started.elapsed() >= Duration::from_millis(70),
        "expected pacing >= 70ms, got {:?}",
        started.elapsed()
    );
}

#[test]
fn throttle_min_interval_spaces_calls() {
    let limiter = Throttle::min_interval(Duration::from_millis(30));
    let wf = task("ping", |n: u32| Outcome::Ok(n + 1)).throttle(limiter);

    let started = Instant::now();
    assert_eq!(run(&wf, 0).ok(), Some(1));
    assert_eq!(run(&wf, 1).ok(), Some(2));
    assert_eq!(run(&wf, 2).ok(), Some(3));
    assert!(started.elapsed() >= Duration::from_millis(55));
}

#[test]
fn shared_concurrency_throttle_bounds_parallel_branches_and_recovers_on_panic() {
    let limiter = Throttle::concurrency(NonZeroUsize::new(2).unwrap());
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));

    let make_branch = |i: usize| {
        let active = Arc::clone(&active);
        let peak = Arc::clone(&peak);
        task(format!("b{i}"), move |s: PeakCount| {
            let now = active.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(now, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(25));
            active.fetch_sub(1, Ordering::SeqCst);
            Outcome::Ok(PeakCount(s.0 + 1))
        })
        .throttle(limiter.clone())
    };

    let wf = make_branch(0).par(make_branch(1)).par(make_branch(2)).par(make_branch(3));
    let outcome = run(&wf, PeakCount(0));
    assert_eq!(outcome.ok(), Some(PeakCount(4)));
    assert!(peak.load(Ordering::SeqCst) <= 2, "peak exceeded 2: {}", peak.load(Ordering::SeqCst));
    assert_eq!(limiter.in_flight(), 0);

    // A panic inside a throttled task must release the permit on unwind.
    let panicking =
        task("boom", |_: u32| -> Outcome<u32> { panic!("boom") }).throttle(limiter.clone());
    let res = catch_unwind(AssertUnwindSafe(|| run(&panicking, 0)));
    assert!(res.is_err());
    assert_eq!(limiter.in_flight(), 0);
}

#[test]
fn throttle_reject_composes_inside_retry_to_recover_after_wait() {
    let limiter = Throttle::rate(NonZeroUsize::new(1).unwrap(), Duration::from_millis(40))
        .reject_when_limited();
    let call = task("call", |n: u32| Outcome::Ok(n + 1)).throttle(limiter).retry_with(
        RetryPolicy::new(4)
            .with_backoff(Backoff::Fixed)
            .with_base_delay(Duration::from_millis(25))
            .when_code("rate_limited"),
    );

    assert_eq!(run(&call, 0).ok(), Some(1));
    // Second call hits rate_limited immediately, then retries until the bucket refills.
    assert_eq!(run(&call, 1).ok(), Some(2));
}

#[test]
fn retry_policy_with_throttle_gates_every_attempt() {
    let limiter =
        Throttle::rate(NonZeroUsize::new(2).unwrap(), Duration::from_secs(1)).reject_when_limited();
    let calls = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&calls);

    let wf = task("flaky", move |n: u32| {
        counter.fetch_add(1, Ordering::SeqCst);
        Outcome::Err(n + 1, Error::new("flaky", "nope"))
    })
    .retry_with(RetryPolicy::without_backoff(5).with_throttle(limiter));

    let outcome = run(&wf, 0);
    // Attempts 1 and 2 run; attempt 3 is rejected by the throttle and ends because we only stop on attempts=5
    // after retries 3..5 also hit rate_limited. The inner task ran exactly twice.
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(outcome.error().map(Error::code), Some("rate_limited"));
}

#[test]
fn interpreter_retry_filters_codes_and_throttled_interpreter_gates_tasks() {
    let calls = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&calls);
    let fatal_task: Node<u32> = task("bad", move |n: u32| {
        counter.fetch_add(1, Ordering::SeqCst);
        Outcome::Err(n, Error::new("invalid", "stop"))
    });

    let retry = Retry::without_backoff(Real, 4).when_code("transient");
    let outcome = run_with(&fatal_task, 0, &retry);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(outcome.error().map(Error::code), Some("invalid"));

    let limiter =
        Throttle::rate(NonZeroUsize::new(1).unwrap(), Duration::from_secs(1)).reject_when_limited();
    let seq = task("a", |n: u32| Outcome::Ok(n + 1)).then(task("b", |n: u32| Outcome::Ok(n + 1)));
    let audit = Audit::new(Throttled::new(Real, limiter));
    let outcome = run_with(&seq, 0, &audit);
    assert_eq!(outcome.state(), &1);
    assert_eq!(outcome.error().map(Error::code), Some("rate_limited"));
    assert_eq!(outcome.error().and_then(Error::failed_node), Some("b"));
    assert_eq!(audit.seen(), ["a", "b"]);
}

#[test]
fn dry_run_skips_retry_delays_and_does_not_consume_throttle_quota() {
    let limiter = Throttle::rate(NonZeroUsize::new(1).unwrap(), Duration::from_secs(60))
        .reject_when_limited();
    let wf = task("fetch", |n: u32| Outcome::Ok(n + 1))
        .throttle(limiter.clone())
        .retry_with(RetryPolicy::new(5).with_base_delay(Duration::from_secs(60)));

    let plan = DryRun::new();
    let started = Instant::now();
    let outcome = run_with(&wf, 0, &plan);
    assert!(started.elapsed() < Duration::from_millis(50));
    assert!(outcome.is_ok());
    assert_eq!(plan.planned(), ["fetch"]);

    // DryRun must not have consumed the single token in `limiter`.
    assert!(limiter.try_acquire().is_ok());
}

#[test]
fn graph_renders_retry_and_throttle_without_running_tasks() {
    let limiter = Throttle::min_interval(Duration::from_millis(10));
    let wf = task("prepare", |n: u32| Outcome::Ok(n))
        .then(
            task("fetch", |_: u32| -> Outcome<u32> { panic!("must not run") })
                .throttle(limiter)
                .retry(3),
        )
        .then(task("save", |n: u32| Outcome::Ok(n)));

    let names: Vec<&str> = wf.tasks().iter().map(|t| t.name()).collect();
    assert_eq!(names, ["prepare", "fetch", "save"]);

    let dot = to_dot(&wf);
    assert!(dot.contains("retry (x3)"), "{dot}");
    assert!(dot.contains("throttle"), "{dot}");
    assert!(dot.contains("label=\"on error\""), "{dot}");

    let mermaid = to_mermaid(&wf);
    assert!(mermaid.contains("retry (x3)"), "{mermaid}");
    assert!(mermaid.contains("throttle"), "{mermaid}");
    assert!(mermaid.contains("-->|on error|"), "{mermaid}");
}

#[test]
fn retry_policy_accessors_and_default_state_mode() {
    let policy = RetryPolicy::<u32>::new(0)
        .with_backoff(Backoff::Linear)
        .with_base_delay(Duration::from_millis(25))
        .with_max_delay(Duration::from_millis(100));
    assert_eq!(policy.attempts(), 1);
    assert_eq!(policy.backoff(), Backoff::Linear);
    assert_eq!(policy.base_delay(), Duration::from_millis(25));
    assert_eq!(policy.max_delay(), Some(Duration::from_millis(100)));
    assert_eq!(policy.state_mode(), RetryState::Carry);
}
