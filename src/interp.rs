//! Running a workflow, and wrapping how it runs.

use std::fmt;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::error::Error;
use crate::merge::Conflict;
use crate::node::{Node, OnErr, Task};
use crate::outcome::Outcome;
use crate::resilience::{rate_limited_error, Backoff, RetryPolicy, RetryState, Throttle};

type InterpPredicate = Arc<dyn Fn(&Error) -> bool + Send + Sync>;
type InterpDelaySelector = Arc<dyn Fn(&Error, u32) -> Option<Duration> + Send + Sync>;

/// How a parallel node joins two branch states, given the state both started from.
type Join<S> = dyn Fn(&S, S, S) -> Result<S, Conflict> + Send + Sync;

/// Decides what actually happens when the walk reaches a task.
///
/// The workflow tree says *what* the work is; an `Interpreter` says what
/// running it means. Because the two are separate, retry, dry-run and audit are
/// added by wrapping the interpreter, never by editing the workflow.
pub trait Interpreter<S> {
    /// Handles one task. [`Real`] calls it; others may not.
    fn run_task(&self, task: &Task<S>, state: S) -> Outcome<S>;

    /// Reports whether this interpreter is only planning without performing work.
    ///
    /// Node-level [`Node::Retry`] and [`Node::Throttle`] check this so dry runs
    /// never sleep or consume rate-limit quota.
    fn is_dry_run(&self) -> bool {
        false
    }
}

/// The interpreter that actually performs the work.
#[derive(Clone, Copy, Debug, Default)]
pub struct Real;

impl<S> Interpreter<S> for Real {
    fn run_task(&self, task: &Task<S>, state: S) -> Outcome<S> {
        task.call(state)
    }
}

/// Walks the workflow without performing any task, recording what it would run.
///
/// Predicates are still evaluated, because which arm a branch takes is part of
/// the plan. Task bodies are not, so a dry run touches nothing.
#[derive(Debug, Default)]
pub struct DryRun {
    planned: Mutex<Vec<String>>,
}

impl DryRun {
    /// Creates an empty plan recorder.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The tasks the walk reached, in the order it reached them.
    ///
    /// # Panics
    ///
    /// Panics if a previous walk panicked while recording.
    #[must_use]
    pub fn planned(&self) -> Vec<String> {
        self.planned.lock().expect("dry-run plan poisoned").clone()
    }

    /// Dry-runs `node` from `state` and returns the plan of that run alone.
    ///
    /// Every call records into a fresh plan, so nothing an earlier run reached
    /// carries over into this one. No task body runs, so branch predicates
    /// see `state` exactly as supplied, and no failure is simulated that a
    /// [`Node::rescue_with`] handler could catch.
    ///
    /// ```
    /// use berylx::{branch, task, DryRun, Outcome};
    ///
    /// let workflow = task("charge", |n: i32| Outcome::Ok(n + 1)).then(
    ///     branch()
    ///         .when("paid", |n: &i32| *n > 0, task("ship", |n: i32| Outcome::Ok(n)))
    ///         .otherwise(task("refund", |n: i32| Outcome::Ok(n))),
    /// );
    ///
    /// assert_eq!(DryRun::plan(&workflow, 1), vec!["charge", "ship"]);
    /// assert_eq!(DryRun::plan(&workflow, 0), vec!["charge", "refund"]);
    /// ```
    #[must_use]
    pub fn plan<S: Clone + Send>(node: &Node<S>, state: S) -> Vec<String> {
        let recorder = Self::new();
        let _ = run_with(node, state, &recorder);
        recorder.planned.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl<S> Interpreter<S> for DryRun {
    fn run_task(&self, task: &Task<S>, state: S) -> Outcome<S> {
        self.planned.lock().expect("dry-run plan poisoned").push(task.name().to_owned());
        Outcome::Ok(state)
    }

    fn is_dry_run(&self) -> bool {
        true
    }
}

/// Records every task an inner interpreter runs, then delegates to it.
#[derive(Debug, Default)]
pub struct Audit<I> {
    inner: I,
    seen: Mutex<Vec<String>>,
}

impl<I> Audit<I> {
    /// Wraps `inner` so that every task it runs is recorded.
    pub fn new(inner: I) -> Self {
        Self { inner, seen: Mutex::new(Vec::new()) }
    }

    /// The tasks that were run, in the order they were run.
    ///
    /// # Panics
    ///
    /// Panics if a previous walk panicked while recording.
    #[must_use]
    pub fn seen(&self) -> Vec<String> {
        self.seen.lock().expect("audit log poisoned").clone()
    }
}

impl<S, I: Interpreter<S>> Interpreter<S> for Audit<I> {
    fn run_task(&self, task: &Task<S>, state: S) -> Outcome<S> {
        self.seen.lock().expect("audit log poisoned").push(task.name().to_owned());
        self.inner.run_task(task, state)
    }

    fn is_dry_run(&self) -> bool {
        self.inner.is_dry_run()
    }
}

/// Retries a failing task, handing each attempt the state the last one reached.
///
/// ```
/// use berylx::{run_with, task, Error, Outcome, Real, Retry};
///
/// // `without_backoff` retries immediately; `new` waits between attempts.
/// let flaky = task("flaky", |n: u32| {
///     if n < 2 { Outcome::Err(n + 1, Error::new("flaky", "not yet")) } else { Outcome::Ok(n) }
/// });
///
/// assert_eq!(run_with(&flaky, 0, &Retry::without_backoff(Real, 3)).ok(), Some(2));
/// ```
#[derive(Clone)]
pub struct Retry<I> {
    inner: I,
    attempts: u32,
    backoff: Backoff,
    base_delay: Duration,
    max_delay: Option<Duration>,
    predicate: Option<InterpPredicate>,
    delay_for: Option<InterpDelaySelector>,
    throttle: Option<Throttle>,
}

impl<I: fmt::Debug> fmt::Debug for Retry<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Retry")
            .field("inner", &self.inner)
            .field("attempts", &self.attempts)
            .field("backoff", &self.backoff)
            .field("base_delay", &self.base_delay)
            .field("max_delay", &self.max_delay)
            .field("has_predicate", &self.predicate.is_some())
            .field("has_delay_for", &self.delay_for.is_some())
            .field("throttle", &self.throttle)
            .finish()
    }
}

impl<I> Retry<I> {
    /// The default base delay before the first retry.
    pub const DEFAULT_BASE_DELAY: Duration = RetryPolicy::<()>::DEFAULT_BASE_DELAY;

    /// Wraps `inner` so each task is tried up to `attempts` times, pausing
    /// between attempts with exponential backoff and jitter.
    ///
    /// `attempts` counts the first try, so `1` retries nothing and `0` is
    /// treated as `1`.
    pub fn new(inner: I, attempts: u32) -> Self {
        Self {
            inner,
            attempts: attempts.max(1),
            backoff: Backoff::ExponentialJitter,
            base_delay: Self::DEFAULT_BASE_DELAY,
            max_delay: None,
            predicate: None,
            delay_for: None,
            throttle: None,
        }
    }

    /// Wraps `inner` and retries immediately, without pausing.
    pub fn without_backoff(inner: I, attempts: u32) -> Self {
        Self { backoff: Backoff::None, ..Self::new(inner, attempts) }
    }

    /// Selects the backoff strategy used between attempts.
    #[must_use]
    pub fn with_backoff(mut self, backoff: Backoff) -> Self {
        self.backoff = backoff;
        self
    }

    /// Sets the delay before the first retry.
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

    /// Overrides the wait before a retry using the failure and retry attempt
    /// number (`1` is the first retry). Returning `None` falls back to
    /// [`Backoff`].
    #[must_use]
    pub fn with_delay_for(
        mut self,
        delay_for: impl Fn(&Error, u32) -> Option<Duration> + Send + Sync + 'static,
    ) -> Self {
        self.delay_for = Some(Arc::new(delay_for));
        self
    }

    /// Acquires capacity from `throttle` before every task attempt.
    #[must_use]
    pub fn with_throttle(mut self, throttle: Throttle) -> Self {
        self.throttle = Some(throttle);
        self
    }

    fn should_retry(&self, error: &Error) -> bool {
        self.predicate.as_ref().map_or(true, |pred| pred(error))
    }

    /// How long to wait before the retry numbered `attempt` (`1` is the first retry).
    fn delay_before(&self, error: &Error, attempt: u32) -> Duration {
        if let Some(selector) = &self.delay_for {
            if let Some(custom) = selector(error, attempt) {
                return match self.max_delay {
                    Some(cap) => custom.min(cap),
                    None => custom,
                };
            }
        }
        self.backoff.compute_delay(self.base_delay, self.max_delay, attempt)
    }
}

impl<S, I: Interpreter<S>> Interpreter<S> for Retry<I> {
    fn run_task(&self, task: &Task<S>, state: S) -> Outcome<S> {
        if self.inner.is_dry_run() {
            return self.inner.run_task(task, state);
        }
        let mut current = state;
        for attempt in 1..=self.attempts {
            let outcome = match self.throttle.as_ref().map(Throttle::acquire) {
                Some(Err(wait)) => {
                    Outcome::Err(current, rate_limited_error(wait).prepend_trace(task.name()))
                }
                Some(Ok(_permit)) => self.inner.run_task(task, current),
                None => self.inner.run_task(task, current),
            };
            match outcome {
                ok @ Outcome::Ok(_) => return ok,
                Outcome::Err(reached, error) => {
                    if attempt == self.attempts || !self.should_retry(&error) {
                        return Outcome::Err(reached, error);
                    }
                    let delay = self.delay_before(&error, attempt);
                    if !delay.is_zero() {
                        std::thread::sleep(delay);
                    }
                    current = reached;
                }
            }
        }
        unreachable!("self.attempts is always at least 1")
    }

    fn is_dry_run(&self) -> bool {
        self.inner.is_dry_run()
    }
}

/// Gates every task executed by an inner [`Interpreter`] behind a shared [`Throttle`].
///
/// ```
/// use std::num::NonZeroUsize;
/// use std::time::Duration;
/// use berylx::{run_with, task, Outcome, Real, Throttle, Throttled};
///
/// let limiter = Throttle::rate(NonZeroUsize::new(1).unwrap(), Duration::from_secs(1))
///     .reject_when_limited();
/// let workflow = task("first", |n: u32| Outcome::Ok(n + 1))
///     .then(task("second", |n: u32| Outcome::Ok(n + 1)));
///
/// let outcome = run_with(&workflow, 0, &Throttled::new(Real, limiter));
/// assert_eq!(outcome.state(), &1);
/// assert_eq!(outcome.error().map(berylx::Error::code), Some("rate_limited"));
/// ```
#[derive(Clone, Debug)]
pub struct Throttled<I> {
    inner: I,
    throttle: Throttle,
}

impl<I> Throttled<I> {
    /// Wraps `inner` so every task acquires capacity from `throttle` before running.
    pub fn new(inner: I, throttle: Throttle) -> Self {
        Self { inner, throttle }
    }

    /// Returns the shared throttle held by this interpreter.
    #[must_use]
    pub fn throttle(&self) -> &Throttle {
        &self.throttle
    }
}

impl<S, I: Interpreter<S>> Interpreter<S> for Throttled<I> {
    fn run_task(&self, task: &Task<S>, state: S) -> Outcome<S> {
        if self.inner.is_dry_run() {
            return self.inner.run_task(task, state);
        }
        match self.throttle.acquire() {
            Ok(_permit) => self.inner.run_task(task, state),
            Err(wait) => Outcome::Err(state, rate_limited_error(wait).prepend_trace(task.name())),
        }
    }

    fn is_dry_run(&self) -> bool {
        self.inner.is_dry_run()
    }
}

/// Runs a workflow for real.
///
/// ```
/// use berylx::{run, task, Outcome};
///
/// let workflow = task("double", |n: i32| Outcome::Ok(n * 2))
///     .then(task("inc", |n: i32| Outcome::Ok(n + 1)));
///
/// assert_eq!(run(&workflow, 20).ok(), Some(41));
/// ```
pub fn run<S: Clone + Send>(node: &Node<S>, state: S) -> Outcome<S> {
    run_with(node, state, &Real)
}

/// Runs a workflow under a chosen interpreter.
///
/// ```
/// use berylx::{run_with, task, DryRun, Outcome};
///
/// let workflow = task("charge", |n: i32| Outcome::Ok(n + 1))
///     .then(task("ship", |n: i32| Outcome::Ok(n + 1)));
///
/// let plan = DryRun::new();
/// let outcome = run_with(&workflow, 0, &plan);
///
/// assert_eq!(plan.planned(), vec!["charge", "ship"]);
/// assert_eq!(outcome.ok(), Some(0)); // nothing actually ran
/// ```
pub fn run_with<S, I>(node: &Node<S>, state: S, interp: &I) -> Outcome<S>
where
    S: Clone + Send,
    I: Interpreter<S> + Sync,
{
    match node {
        Node::Task(task) => interp.run_task(task, state),
        Node::Seq(steps) => run_seq(steps, state, interp),
        Node::Par { branches, merge, on_err, workers } => {
            run_par(branches, state, merge.as_ref(), *on_err, *workers, interp)
        }
        Node::Branch { arms, otherwise } => {
            for arm in arms {
                if arm.matches(&state) {
                    return run_with(arm.body(), state, interp)
                        .prepend_trace(arm.label().to_owned());
                }
            }
            match otherwise {
                Some(fallback) => run_with(fallback, state, interp).prepend_trace("otherwise"),
                None => Outcome::Ok(state),
            }
        }
        Node::Rescue { name, body, recover } => match run_with(body, state, interp) {
            ok @ Outcome::Ok(_) => ok,
            Outcome::Err(reached, error) => recover(reached, error).prepend_trace(name.clone()),
        },
        Node::Retry { body, policy } => run_retry(body, policy, state, interp),
        Node::Throttle { body, throttle } => run_throttle(body, throttle, state, interp),
    }
}

fn run_retry<S, I>(body: &Node<S>, policy: &RetryPolicy<S>, state: S, interp: &I) -> Outcome<S>
where
    S: Clone + Send,
    I: Interpreter<S> + Sync,
{
    if interp.is_dry_run() {
        return run_with(body, state, interp);
    }

    let initial = match policy.state_mode() {
        RetryState::Rewind => Some(state.clone()),
        RetryState::Carry => None,
    };
    let mut current = state;

    for attempt in 1..=policy.attempts() {
        let outcome = match policy.throttle().map(Throttle::acquire) {
            Some(Err(wait)) => Outcome::Err(current, rate_limited_error(wait)),
            Some(Ok(_permit)) => run_with(body, current, interp),
            None => run_with(body, current, interp),
        };
        match outcome {
            ok @ Outcome::Ok(_) => return ok,
            Outcome::Err(reached, error) => {
                if attempt == policy.attempts() || !policy.should_retry(&error) {
                    return Outcome::Err(reached, error);
                }
                let delay = policy.delay_before(&reached, &error, attempt);
                if !delay.is_zero() {
                    std::thread::sleep(delay);
                }
                current = match &initial {
                    Some(start) => start.clone(),
                    None => reached,
                };
            }
        }
    }
    unreachable!("RetryPolicy::attempts is always at least 1")
}

fn run_throttle<S, I>(body: &Node<S>, throttle: &Throttle, state: S, interp: &I) -> Outcome<S>
where
    S: Clone + Send,
    I: Interpreter<S> + Sync,
{
    if interp.is_dry_run() {
        return run_with(body, state, interp);
    }
    match throttle.acquire() {
        Ok(_permit) => run_with(body, state, interp),
        Err(wait) => Outcome::Err(state, rate_limited_error(wait).prepend_trace("throttle")),
    }
}

fn run_seq<S, I>(steps: &[Node<S>], state: S, interp: &I) -> Outcome<S>
where
    S: Clone + Send,
    I: Interpreter<S> + Sync,
{
    let mut current = state;
    for step in steps {
        match run_with(step, current, interp) {
            Outcome::Ok(next) => current = next,
            failed @ Outcome::Err(_, _) => return failed,
        }
    }
    Outcome::Ok(current)
}

fn run_par<S, I>(
    branches: &[Node<S>],
    state: S,
    merge: &Join<S>,
    on_err: OnErr,
    workers: Option<NonZeroUsize>,
    interp: &I,
) -> Outcome<S>
where
    S: Clone + Send,
    I: Interpreter<S> + Sync,
{
    if branches.is_empty() {
        return Outcome::Ok(state);
    }

    // Branches run concurrently (up to `workers`, or all at once when omitted),
    // and their results are folded in the order they were written. Wall-clock
    // order must not reach the state.
    let jobs: Vec<_> = branches
        .iter()
        .map(|branch| {
            let start = state.clone();
            move || run_with(branch, start, interp)
        })
        .collect();

    let outcomes = crate::workers::run(jobs, workers);

    // Every branch started from `state`, so it is the base each join sees and
    // the state a conflict hands back.
    match on_err {
        OnErr::ShortCircuit => fold_short_circuit(outcomes, state, merge),
        OnErr::Accumulate => fold_accumulate(outcomes, state, merge),
    }
}

fn conflict_error(conflict: &Conflict) -> Error {
    Error::new("merge_conflict", conflict.message())
}

fn fold_short_circuit<S>(outcomes: Vec<Outcome<S>>, base: S, merge: &Join<S>) -> Outcome<S> {
    let mut merged: Option<S> = None;
    for outcome in outcomes {
        match outcome {
            Outcome::Ok(state) => {
                merged = Some(match merged {
                    Some(left) => match merge(&base, left, state) {
                        Ok(joined) => joined,
                        Err(conflict) => return Outcome::Err(base, conflict_error(&conflict)),
                    },
                    None => state,
                });
            }
            // The first failure in written order wins, and it keeps the state
            // its own branch reached.
            failed @ Outcome::Err(_, _) => return failed,
        }
    }
    Outcome::Ok(merged.expect("parallel node had no branches"))
}

fn fold_accumulate<S>(outcomes: Vec<Outcome<S>>, base: S, merge: &Join<S>) -> Outcome<S> {
    let mut merged: Option<S> = None;
    let mut conflict = None;
    let mut errors = Vec::new();

    // Every branch contributes its state, including the ones that failed. That
    // is the point of accumulating: nothing that happened is thrown away.
    for outcome in outcomes {
        let (state, error) = match outcome {
            Outcome::Ok(state) => (state, None),
            Outcome::Err(state, error) => (state, Some(error)),
        };
        if conflict.is_none() {
            merged = match merged {
                Some(left) => match merge(&base, left, state) {
                    Ok(joined) => Some(joined),
                    Err(found) => {
                        conflict = Some(found);
                        None
                    }
                },
                None => Some(state),
            };
        }
        if let Some(error) = error {
            errors.push(error);
        }
    }

    // A conflict leaves no joined state to report, so the failure carries the
    // base. The branch failures still travel with it.
    if let Some(conflict) = conflict {
        return Outcome::Err(base, conflict_error(&conflict).with_parallel_errors(errors));
    }

    let state = merged.expect("parallel node had no branches");
    if errors.is_empty() {
        return Outcome::Ok(state);
    }

    let summary = Error::new("parallel_failed", format!("{} branch(es) failed", errors.len()))
        .with_parallel_errors(errors);
    Outcome::Err(state, summary)
}
