//! Retry policies, backoff strategies, and shared thread-safe throttling.

use std::collections::hash_map::RandomState;
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::num::NonZeroUsize;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::error::Error;

type RetryPredicate = Arc<dyn Fn(&Error) -> bool + Send + Sync>;
type DelaySelector<S> = Arc<dyn Fn(&S, &Error, u32) -> Option<Duration> + Send + Sync>;

/// How long to wait between retry attempts.
///
/// The default is exponential backoff with jitter, because a retry loop that
/// hammers a struggling dependency with no pause is usually worse than not
/// retrying at all. Jitter matters as much as the backoff: without it, every
/// caller that failed at the same moment retries at the same moment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Backoff {
    /// Wait `base * 2^(attempt - 1)`, scaled by a random factor in `[0.5, 1.5)`.
    #[default]
    ExponentialJitter,
    /// Wait `base * 2^(attempt - 1)` without random jitter.
    Exponential,
    /// Wait `base * attempt` between attempts.
    Linear,
    /// Wait the same `base` duration before every retry.
    Fixed,
    /// Retry immediately. Useful in tests, and for work with no shared
    /// dependency to overwhelm.
    None,
}

impl Backoff {
    /// Computes the delay before retry number `attempt` (`1` is the first retry).
    #[must_use]
    pub(crate) fn compute_delay(
        self,
        base: Duration,
        max_delay: Option<Duration>,
        attempt: u32,
    ) -> Duration {
        let raw = match self {
            Self::None => Duration::ZERO,
            Self::Fixed => base,
            Self::Linear => base.saturating_mul(attempt),
            Self::Exponential => {
                let factor = 1_u32.checked_shl(attempt.saturating_sub(1)).unwrap_or(u32::MAX);
                base.saturating_mul(factor)
            }
            Self::ExponentialJitter => {
                let factor = 1_u32.checked_shl(attempt.saturating_sub(1)).unwrap_or(u32::MAX);
                let stepped = base.saturating_mul(factor);
                let capped = match max_delay {
                    Some(cap) => stepped.min(cap),
                    None => stepped,
                };
                capped.mul_f64(jitter())
            }
        };
        match max_delay {
            Some(cap) => raw.min(cap),
            None => raw,
        }
    }
}

/// A random factor in `[0.5, 1.5)`, without pulling in a random-number crate.
///
/// `RandomState` reseeds per instance — that is the whole reason it exists, so
/// that `HashMap` iteration order cannot be predicted — which is enough entropy
/// to keep simultaneous callers from retrying in lockstep.
fn jitter() -> f64 {
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u8(0);
    let bits = f64::from(u32::try_from(hasher.finish() % 1_000_000).unwrap_or(0));
    0.5 + bits / 1_000_000.0
}

/// Which state a retry passes into the next attempt.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RetryState {
    /// Pass the partial state that the previous failing attempt reached.
    ///
    /// This is berylx's default: progress such as pagination cursors, attempt
    /// counters, or server-supplied retry hints survives into the next attempt
    /// without extra cloning.
    #[default]
    Carry,
    /// Rewind to a clone of the state the retry node started with.
    ///
    /// Choose this when the retried body performs non-idempotent updates (such
    /// as pushing onto a `Vec`) before failing.
    Rewind,
}

/// What a [`Throttle`] does when a caller arrives while no capacity is available.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ThrottleStrategy {
    /// Sleep until a token and concurrency slot become available.
    #[default]
    Wait,
    /// Return immediately with a `rate_limited` error instead of waiting.
    Reject,
}

#[derive(Clone, Copy, Debug)]
struct RateSpec {
    emission_interval: Duration,
    burst_offset: Duration,
}

impl RateSpec {
    fn new(max_requests: NonZeroUsize, interval: Duration, burst: NonZeroUsize) -> Self {
        let rate_u128 = max_requests.get() as u128;
        let nanos = if interval.is_zero() {
            0
        } else {
            // Ceil division keeps the effective throughput at or below `max_requests / interval`.
            interval.as_nanos().saturating_add(rate_u128 - 1) / rate_u128
        };
        let emission_interval = duration_from_nanos_u128(nanos);
        let extra_burst = u32::try_from(burst.get().saturating_sub(1)).unwrap_or(u32::MAX);
        let burst_offset = emission_interval.saturating_mul(extra_burst);
        Self { emission_interval, burst_offset }
    }
}

fn duration_from_nanos_u128(nanos: u128) -> Duration {
    let secs = u64::try_from(nanos / 1_000_000_000).unwrap_or(u64::MAX);
    let subsec_nanos = u32::try_from(nanos % 1_000_000_000).unwrap_or(999_999_999);
    Duration::new(secs, subsec_nanos)
}

#[derive(Debug)]
struct ThrottleConfig {
    rate_raw: Option<(NonZeroUsize, Duration, NonZeroUsize)>,
    rate: Option<RateSpec>,
    min_interval: Option<Duration>,
    max_concurrent: Option<NonZeroUsize>,
    strategy: ThrottleStrategy,
}

#[derive(Debug)]
struct ThrottleState {
    tat: Option<Instant>,
    next_allowed_at: Option<Instant>,
    in_flight: usize,
}

#[derive(Debug)]
struct ThrottleInner {
    config: ThrottleConfig,
    state: Mutex<ThrottleState>,
    condvar: Condvar,
}

/// An active slot held from a [`Throttle`].
///
/// Dropping the permit releases any concurrency slot it reserved, even when a
/// task panics.
#[derive(Debug)]
pub struct ThrottlePermit {
    inner: Option<Arc<ThrottleInner>>,
}

impl Drop for ThrottlePermit {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            let mut state = match inner.state.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            state.in_flight = state.in_flight.saturating_sub(1);
            inner.condvar.notify_one();
        }
    }
}

/// A shareable, thread-safe rate limiter and concurrency gate.
///
/// Cloning a `Throttle` shares the same underlying quota across tasks,
/// parallel branches, and workflow runs.
///
/// ```
/// use std::num::NonZeroUsize;
/// use std::time::Duration;
/// use berylx::{run, task, Outcome, Throttle};
///
/// let limiter = Throttle::rate(NonZeroUsize::new(2).unwrap(), Duration::from_secs(1))
///     .reject_when_limited();
/// let call = task("call", |n: u32| Outcome::Ok(n + 1)).throttle(limiter);
///
/// assert!(run(&call, 0).is_ok());
/// assert!(run(&call, 1).is_ok());
/// assert_eq!(run(&call, 2).error().map(berylx::Error::code), Some("rate_limited"));
/// ```
#[derive(Clone, Debug)]
pub struct Throttle {
    inner: Arc<ThrottleInner>,
}

impl Throttle {
    /// Creates a token-bucket rate limiter (via GCRA) allowing at most
    /// `max_requests` executions per `interval`, with an initial burst equal to
    /// `max_requests`.
    #[must_use]
    pub fn rate(max_requests: NonZeroUsize, interval: Duration) -> Self {
        let rate = RateSpec::new(max_requests, interval, max_requests);
        Self::from_config(ThrottleConfig {
            rate_raw: Some((max_requests, interval, max_requests)),
            rate: Some(rate),
            min_interval: None,
            max_concurrent: None,
            strategy: ThrottleStrategy::Wait,
        })
    }

    /// Creates a pacer enforcing at least `interval` between consecutive starts.
    #[must_use]
    pub fn min_interval(interval: Duration) -> Self {
        Self::from_config(ThrottleConfig {
            rate_raw: None,
            rate: None,
            min_interval: Some(interval),
            max_concurrent: None,
            strategy: ThrottleStrategy::Wait,
        })
    }

    /// Creates a shared concurrency gate allowing at most `limit` simultaneous
    /// executions across all callers sharing this `Throttle`.
    #[must_use]
    pub fn concurrency(limit: NonZeroUsize) -> Self {
        Self::from_config(ThrottleConfig {
            rate_raw: None,
            rate: None,
            min_interval: None,
            max_concurrent: Some(limit),
            strategy: ThrottleStrategy::Wait,
        })
    }

    fn from_config(config: ThrottleConfig) -> Self {
        Self {
            inner: Arc::new(ThrottleInner {
                config,
                state: Mutex::new(ThrottleState { tat: None, next_allowed_at: None, in_flight: 0 }),
                condvar: Condvar::new(),
            }),
        }
    }

    /// Sets the burst capacity on a rate-based limiter. A no-op if no rate was
    /// configured.
    ///
    /// Returns a fresh `Throttle` with the updated configuration.
    #[must_use]
    pub fn with_burst(self, burst: NonZeroUsize) -> Self {
        let mut cfg = self.clone_config();
        if let Some((max_requests, interval, _)) = cfg.rate_raw {
            cfg.rate_raw = Some((max_requests, interval, burst));
            cfg.rate = Some(RateSpec::new(max_requests, interval, burst));
        }
        Self::from_config(cfg)
    }

    /// Adds or replaces the minimum spacing between consecutive starts.
    ///
    /// Returns a fresh `Throttle` with the updated configuration.
    #[must_use]
    pub fn with_min_interval(self, interval: Duration) -> Self {
        let mut cfg = self.clone_config();
        cfg.min_interval = Some(interval);
        Self::from_config(cfg)
    }

    /// Adds or replaces the maximum number of simultaneous executions.
    ///
    /// Returns a fresh `Throttle` with the updated configuration.
    #[must_use]
    pub fn with_max_concurrent(self, limit: NonZeroUsize) -> Self {
        let mut cfg = self.clone_config();
        cfg.max_concurrent = Some(limit);
        Self::from_config(cfg)
    }

    /// Sets whether callers wait or receive a `rate_limited` error when the
    /// quota is full.
    ///
    /// Returns a fresh `Throttle` with the updated configuration.
    #[must_use]
    pub fn with_strategy(self, strategy: ThrottleStrategy) -> Self {
        let mut cfg = self.clone_config();
        cfg.strategy = strategy;
        Self::from_config(cfg)
    }

    /// Shorthand for `self.with_strategy(ThrottleStrategy::Reject)`.
    #[must_use]
    pub fn reject_when_limited(self) -> Self {
        self.with_strategy(ThrottleStrategy::Reject)
    }

    /// The configured strategy ([`ThrottleStrategy::Wait`] or [`ThrottleStrategy::Reject`]).
    #[must_use]
    pub fn strategy(&self) -> ThrottleStrategy {
        self.inner.config.strategy
    }

    /// Number of executions currently holding a concurrency permit on this limiter.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex was poisoned.
    #[must_use]
    pub fn in_flight(&self) -> usize {
        self.inner.state.lock().expect("throttle mutex poisoned").in_flight
    }

    fn clone_config(&self) -> ThrottleConfig {
        ThrottleConfig {
            rate_raw: self.inner.config.rate_raw,
            rate: self.inner.config.rate,
            min_interval: self.inner.config.min_interval,
            max_concurrent: self.inner.config.max_concurrent,
            strategy: self.inner.config.strategy,
        }
    }

    /// Acquires capacity according to [`Self::strategy`].
    ///
    /// Under [`ThrottleStrategy::Wait`], this blocks until capacity is granted
    /// and always returns `Ok`. Under [`ThrottleStrategy::Reject`], this returns
    /// `Err(retry_after)` immediately when no capacity is available.
    ///
    /// # Errors
    ///
    /// Returns the estimated [`Duration`] until capacity is next available when
    /// [`ThrottleStrategy::Reject`] denies the request.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex was poisoned.
    pub fn acquire(&self) -> Result<ThrottlePermit, Duration> {
        self.acquire_with_strategy(self.inner.config.strategy)
    }

    /// Attempts to acquire capacity without blocking, regardless of
    /// [`Self::strategy`].
    ///
    /// # Errors
    ///
    /// Returns the estimated [`Duration`] until capacity is next available when
    /// denied.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex was poisoned.
    pub fn try_acquire(&self) -> Result<ThrottlePermit, Duration> {
        self.acquire_with_strategy(ThrottleStrategy::Reject)
    }

    fn acquire_with_strategy(
        &self,
        strategy: ThrottleStrategy,
    ) -> Result<ThrottlePermit, Duration> {
        let mut guard = self.inner.state.lock().expect("throttle mutex poisoned");
        let cfg = &self.inner.config;

        loop {
            let now = Instant::now();
            let concurrency_full =
                cfg.max_concurrent.is_some_and(|lim| guard.in_flight >= lim.get());

            let wait_min = match (cfg.min_interval, guard.next_allowed_at) {
                (Some(_), Some(next)) if next > now => next.duration_since(now),
                _ => Duration::ZERO,
            };

            let wait_rate = if let Some(spec) = cfg.rate {
                let tat = guard.tat.map_or(now, |t| t.max(now));
                let horizon = now + spec.burst_offset;
                if tat > horizon {
                    tat.duration_since(horizon)
                } else {
                    Duration::ZERO
                }
            } else {
                Duration::ZERO
            };

            let time_wait = wait_min.max(wait_rate);

            if !concurrency_full && time_wait.is_zero() {
                if let Some(spec) = cfg.rate {
                    let tat = guard.tat.map_or(now, |t| t.max(now));
                    guard.tat = Some(tat + spec.emission_interval);
                }
                if let Some(min_iv) = cfg.min_interval {
                    guard.next_allowed_at = Some(now + min_iv);
                }
                let tracked = if cfg.max_concurrent.is_some() {
                    guard.in_flight += 1;
                    Some(Arc::clone(&self.inner))
                } else {
                    None
                };
                return Ok(ThrottlePermit { inner: tracked });
            }

            if strategy == ThrottleStrategy::Reject {
                return Err(time_wait);
            }

            if concurrency_full && time_wait.is_zero() {
                guard = self.inner.condvar.wait(guard).expect("throttle mutex poisoned");
            } else {
                let wait_for =
                    if time_wait.is_zero() { Duration::from_millis(1) } else { time_wait };
                let (next_guard, _) = self
                    .inner
                    .condvar
                    .wait_timeout(guard, wait_for)
                    .expect("throttle mutex poisoned");
                guard = next_guard;
            }
        }
    }
}

/// Configuration for node-level retries attached via [`Node::retry_with`](crate::Node::retry_with).
///
/// Combines attempt limits, backoff strategy, error filtering, dynamic
/// server-hint delays (such as `Retry-After`), optional state rewinding, and
/// optional throttling across attempts.
///
/// ```
/// use std::time::Duration;
/// use berylx::{run, task, Backoff, Error, Outcome, RetryPolicy};
///
/// let policy = RetryPolicy::<u32>::new(3)
///     .with_backoff(Backoff::None)
///     .when_code("transient");
///
/// let flaky = task("fetch", |n: u32| {
///     if n < 2 {
///         Outcome::Err(n + 1, Error::new("transient", "try again"))
///     } else {
///         Outcome::Ok(n)
///     }
/// })
/// .retry_with(policy);
///
/// assert_eq!(run(&flaky, 0).ok(), Some(2));
/// ```
pub struct RetryPolicy<S> {
    attempts: u32,
    backoff: Backoff,
    base_delay: Duration,
    max_delay: Option<Duration>,
    state_mode: RetryState,
    predicate: Option<RetryPredicate>,
    delay_for: Option<DelaySelector<S>>,
    throttle: Option<Throttle>,
}

impl<S> Clone for RetryPolicy<S> {
    fn clone(&self) -> Self {
        Self {
            attempts: self.attempts,
            backoff: self.backoff,
            base_delay: self.base_delay,
            max_delay: self.max_delay,
            state_mode: self.state_mode,
            predicate: self.predicate.clone(),
            delay_for: self.delay_for.clone(),
            throttle: self.throttle.clone(),
        }
    }
}

impl<S> fmt::Debug for RetryPolicy<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RetryPolicy")
            .field("attempts", &self.attempts)
            .field("backoff", &self.backoff)
            .field("base_delay", &self.base_delay)
            .field("max_delay", &self.max_delay)
            .field("state_mode", &self.state_mode)
            .field("has_predicate", &self.predicate.is_some())
            .field("has_delay_for", &self.delay_for.is_some())
            .field("throttle", &self.throttle)
            .finish()
    }
}

impl<S> RetryPolicy<S> {
    /// The default base delay before the first retry (`100ms`).
    pub const DEFAULT_BASE_DELAY: Duration = Duration::from_millis(100);

    /// Creates a policy that tries up to `attempts` times using exponential
    /// backoff with jitter.
    ///
    /// `attempts` counts the first try, so `1` retries nothing and `0` is
    /// treated as `1`.
    #[must_use]
    pub fn new(attempts: u32) -> Self {
        Self {
            attempts: attempts.max(1),
            backoff: Backoff::ExponentialJitter,
            base_delay: Self::DEFAULT_BASE_DELAY,
            max_delay: None,
            state_mode: RetryState::Carry,
            predicate: None,
            delay_for: None,
            throttle: None,
        }
    }

    /// Creates a policy that retries immediately without pausing.
    #[must_use]
    pub fn without_backoff(attempts: u32) -> Self {
        Self::new(attempts).with_backoff(Backoff::None)
    }

    /// Selects the backoff strategy used between attempts.
    #[must_use]
    pub fn with_backoff(mut self, backoff: Backoff) -> Self {
        self.backoff = backoff;
        self
    }

    /// Sets the base delay used by the backoff strategy.
    #[must_use]
    pub fn with_base_delay(mut self, base_delay: Duration) -> Self {
        self.base_delay = base_delay;
        self
    }

    /// Caps any computed or dynamic retry delay at `max_delay`.
    #[must_use]
    pub fn with_max_delay(mut self, max_delay: Duration) -> Self {
        self.max_delay = Some(max_delay);
        self
    }

    /// Chooses whether retries pass the reached state ([`RetryState::Carry`])
    /// or rewind to the state at entry ([`RetryState::Rewind`]).
    #[must_use]
    pub fn with_state_mode(mut self, state_mode: RetryState) -> Self {
        self.state_mode = state_mode;
        self
    }

    /// Shorthand for `self.with_state_mode(RetryState::Rewind)`.
    #[must_use]
    pub fn rewind(self) -> Self {
        self.with_state_mode(RetryState::Rewind)
    }

    /// Shorthand for `self.with_state_mode(RetryState::Carry)`.
    #[must_use]
    pub fn carry(self) -> Self {
        self.with_state_mode(RetryState::Carry)
    }

    /// Retries only when `predicate` returns `true` for the failure.
    #[must_use]
    pub fn when(mut self, predicate: impl Fn(&Error) -> bool + Send + Sync + 'static) -> Self {
        self.predicate = Some(Arc::new(predicate));
        self
    }

    /// Retries only when the failure's [`Error::code`] equals `code`.
    #[must_use]
    pub fn when_code(self, code: impl Into<String>) -> Self {
        let target = code.into();
        self.when(move |err| err.code() == target)
    }

    /// Retries only when the failure's [`Error::code`] matches one of `codes`.
    #[must_use]
    pub fn when_codes<C, It>(self, codes: It) -> Self
    where
        C: Into<String>,
        It: IntoIterator<Item = C>,
    {
        let targets: Vec<String> = codes.into_iter().map(Into::into).collect();
        self.when(move |err| targets.iter().any(|code| code == err.code()))
    }

    /// Overrides the wait before a retry using the state reached and error
    /// produced by the failed attempt (for example, an HTTP `Retry-After` hint).
    ///
    /// Returning `None` falls back to the configured [`Backoff`].
    #[must_use]
    pub fn with_delay_for(
        mut self,
        delay_for: impl Fn(&S, &Error, u32) -> Option<Duration> + Send + Sync + 'static,
    ) -> Self {
        self.delay_for = Some(Arc::new(delay_for));
        self
    }

    /// Acquires capacity from `throttle` before each attempt.
    #[must_use]
    pub fn with_throttle(mut self, throttle: Throttle) -> Self {
        self.throttle = Some(throttle);
        self
    }

    /// Maximum total attempts, including the initial try (always at least `1`).
    #[must_use]
    pub fn attempts(&self) -> u32 {
        self.attempts
    }

    /// The configured backoff strategy.
    #[must_use]
    pub fn backoff(&self) -> Backoff {
        self.backoff
    }

    /// The configured base delay.
    #[must_use]
    pub fn base_delay(&self) -> Duration {
        self.base_delay
    }

    /// The configured maximum delay cap, if any.
    #[must_use]
    pub fn max_delay(&self) -> Option<Duration> {
        self.max_delay
    }

    /// How state is passed across retries.
    #[must_use]
    pub fn state_mode(&self) -> RetryState {
        self.state_mode
    }

    /// The shared throttle acquired before each attempt, if any.
    #[must_use]
    pub fn throttle(&self) -> Option<&Throttle> {
        self.throttle.as_ref()
    }

    /// Returns `true` if `error` qualifies for retry under this policy.
    #[must_use]
    pub(crate) fn should_retry(&self, error: &Error) -> bool {
        self.predicate.as_ref().map_or(true, |pred| pred(error))
    }

    /// Computes the delay before retry number `attempt` (`1` is the first retry).
    #[must_use]
    pub(crate) fn delay_before(&self, state: &S, error: &Error, attempt: u32) -> Duration {
        if let Some(selector) = &self.delay_for {
            if let Some(custom) = selector(state, error, attempt) {
                return match self.max_delay {
                    Some(cap) => custom.min(cap),
                    None => custom,
                };
            }
        }
        self.backoff.compute_delay(self.base_delay, self.max_delay, attempt)
    }
}

pub(crate) fn rate_limited_error(retry_after: Duration) -> Error {
    let millis = retry_after.as_millis();
    if millis == 0 {
        Error::new("rate_limited", "rate limit exceeded")
    } else {
        Error::new("rate_limited", format!("rate limit exceeded; retry after {millis}ms"))
    }
}
