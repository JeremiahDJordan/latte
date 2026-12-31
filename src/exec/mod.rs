//! Implementation of the main benchmarking loop

use futures::channel::mpsc::{channel, Receiver, Sender};
use futures::{pin_mut, Future, FutureExt, SinkExt, Stream, StreamExt};
use itertools::Itertools;
use pin_project::pin_project;
use status_line::StatusLine;
use std::f64::consts;
use std::future::ready;
use std::io::IsTerminal;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::signal::ctrl_c;
use tokio::sync::oneshot;

use crate::config::Pacing;
use crate::error::{LatteError, Result};
use crate::stats::histogram::HistogramWriter;
use crate::{
    BenchmarkStats, BoundedCycleCounter, Interval, Progress, Recorder, Workload, WorkloadStats,
};
use chunks::ChunksExt;

mod chunks;
pub mod cycle;
pub mod progress;
pub mod workload;

/// Infinite iterator returning floats that form a sinusoidal wave
pub struct InfiniteSinusoidalIterator {
    rate: f64,
    amplitude: f64,
    step: f64,
    start: Instant,
}

impl InfiniteSinusoidalIterator {
    pub fn new(rate: f64, amplitude: f64, frequency: f64) -> InfiniteSinusoidalIterator {
        let step = consts::PI * 2.0 * frequency;
        InfiniteSinusoidalIterator {
            rate,
            amplitude,
            step,
            start: Instant::now(),
        }
    }
}

impl Iterator for InfiniteSinusoidalIterator {
    type Item = f64;

    fn next(&mut self) -> Option<f64> {
        if self.amplitude == 0.0 {
            return Some(self.rate);
        }
        let elapsed = self.start.elapsed().as_secs_f64();
        let adjusted_rate = self.rate + self.amplitude * (self.step * elapsed).sin();
        Some(adjusted_rate)
    }
}

/// Custom interval stream for sinusoidal ticking.
struct SinusoidalIntervalStream {
    tick_iterator: InfiniteSinusoidalIterator,
    next_expected_tick: Instant,
    sleep: Pin<Box<tokio::time::Sleep>>,
    /// Set with precise pacing, which doesn't use `sleep`
    #[cfg(target_os = "linux")]
    precise: Option<PreciseTimer>,
}

/// A CLOCK_MONOTONIC timerfd in tokio's reactor: nanosecond deadlines, unlike tokio's 1 ms timer.
#[cfg(target_os = "linux")]
struct PreciseTimer {
    fd: tokio::io::unix::AsyncFd<std::os::fd::OwnedFd>,
    armed: Option<Instant>,
}

#[cfg(target_os = "linux")]
impl PreciseTimer {
    fn new() -> Self {
        use std::os::fd::FromRawFd;
        let raw = unsafe {
            libc::timerfd_create(
                libc::CLOCK_MONOTONIC,
                libc::TFD_NONBLOCK | libc::TFD_CLOEXEC,
            )
        };
        assert!(raw >= 0, "timerfd_create failed");
        let fd = unsafe { std::os::fd::OwnedFd::from_raw_fd(raw) };
        PreciseTimer {
            // SAFETY: the OwnedFd is valid and stays in the AsyncFd until it is dropped.
            fd: unsafe { tokio::io::unix::AsyncFd::register(fd) }.expect("timerfd not registered"),
            armed: None,
        }
    }

    /// Ready once `at` has passed, with the waker registered otherwise.
    fn poll_until(&mut self, at: Instant, cx: &mut Context<'_>) -> Poll<()> {
        use std::os::fd::AsRawFd;
        loop {
            let now = Instant::now();
            if at <= now {
                return Poll::Ready(());
            }
            if self.armed != Some(at) {
                let left = at - now;
                let spec = libc::itimerspec {
                    it_interval: libc::timespec {
                        tv_sec: 0,
                        tv_nsec: 0,
                    },
                    it_value: libc::timespec {
                        tv_sec: left.as_secs() as _,
                        tv_nsec: left.subsec_nanos().max(1) as _,
                    },
                };
                let rc = unsafe {
                    libc::timerfd_settime(
                        self.fd.get_ref().as_raw_fd(),
                        0,
                        &spec,
                        std::ptr::null_mut(),
                    )
                };
                assert!(rc == 0, "timerfd_settime failed");
                self.armed = Some(at);
            }
            match self.fd.poll_read_ready(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(guard) => {
                    let mut buf = 0u64;
                    unsafe {
                        libc::read(
                            self.fd.get_ref().as_raw_fd(),
                            &mut buf as *mut u64 as *mut libc::c_void,
                            8,
                        )
                    };
                    guard.expect("timerfd readiness").clear_ready();
                    self.armed = None;
                }
            }
        }
    }
}

impl Unpin for SinusoidalIntervalStream {}

impl SinusoidalIntervalStream {
    fn new(rate: f64, amplitude: f64, frequency: f64, pacing: Pacing) -> Self {
        let tick_iterator = InfiniteSinusoidalIterator::new(rate, amplitude, frequency);
        let now = Instant::now();
        let initial_duration = tokio::time::Duration::from_secs_f64(1.0 / rate);
        Self {
            tick_iterator,
            next_expected_tick: now + initial_duration,
            sleep: Box::pin(tokio::time::sleep(initial_duration)),
            #[cfg(target_os = "linux")]
            precise: (pacing == Pacing::Precise).then(PreciseTimer::new),
        }
    }

    fn next_interval_duration(&mut self) -> tokio::time::Duration {
        let adjusted_rate = self.tick_iterator.next();
        let period_ns = (1_000_000_000.0 / adjusted_rate.unwrap_or(1.0)).max(1.0) as u64;
        tokio::time::Duration::from_nanos(period_ns)
    }
}

/// tokio's timer rounds deadlines up to whole milliseconds. A tick slept for right up to its time
/// would be sent up to a millisecond late, and the delay counted in its cycle latency, so the
/// stream sleeps until a millisecond before a tick and emits the ticks due within that millisecond.
const TIMER_RESOLUTION: Duration = Duration::from_millis(1);

impl Stream for SinusoidalIntervalStream {
    // NOTE: pass through the 'scheduled time' for further
    //       coordinated omission fixed latency calculations.
    type Item = Instant;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        #[cfg(target_os = "linux")]
        {
            let tick = self.next_expected_tick;
            if let Some(timer) = self.precise.as_mut() {
                if timer.poll_until(tick, cx).is_pending() {
                    return Poll::Pending;
                }
                let interval_duration = self.next_interval_duration();
                self.next_expected_tick += interval_duration;
                return Poll::Ready(Some(tick));
            }
        }
        loop {
            let now = Instant::now();
            let tick = self.next_expected_tick;
            if tick <= now + TIMER_RESOLUTION {
                let interval_duration = self.next_interval_duration();
                self.next_expected_tick += interval_duration;
                return Poll::Ready(Some(tick));
            }
            // NOTE: Reuse the pinned Sleep timer instead of spawning a new task per tick
            let wake_time = tokio::time::Instant::from_std(tick - TIMER_RESOLUTION);
            if self.sleep.deadline() != wake_time {
                self.sleep.as_mut().reset(wake_time);
            }
            if self.sleep.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            // NOTE: The timer may complete right in the 'poll' call above, without registering
            //       the waker. Returning 'Pending' then would leave nothing to wake this task up,
            //       so re-check the schedule instead.
        }
    }
}

/// Returns a stream emitting sinusoidally changing number of `rate` events per second.
fn sinusoidal_interval_stream(
    rate: f64,
    amplitude: f64,
    frequency: f64,
    pacing: Pacing,
) -> impl Stream<Item = Instant> {
    SinusoidalIntervalStream::new(rate, amplitude, frequency, pacing)
}

/// Number of workload statistics samples a worker may have queued for the consumer.
/// The worker stops issuing requests while its queue is full, so the queue must be deep enough
/// to absorb a stalled consumer or another worker delaying the consumer.
/// Each sample holds a few latency histograms, so the queue cannot be unbounded.
const STATS_QUEUE_CAPACITY: usize = 16;

/// Runs a stream of workload cycles till completion in the context of the current task.
/// Periodically sends workload statistics to the `out` channel.
///
/// # Parameters
/// - stream: a stream of cycle numbers; None means the end of the stream
/// - workload: defines the function to call
/// - cycle_counter: shared cycle numbers provider
/// - concurrency: the maximum number of pending workload calls
/// - sampling: controls when to output workload statistics
/// - progress: progress bar notified about each successful cycle
/// - interrupted: completes when the user stops the run
/// - out: the channel to receive workload statistics
///
#[allow(clippy::too_many_arguments)]
async fn run_stream(
    stream: impl Stream<Item = Instant> + std::marker::Unpin,
    workload: Workload,
    cycle_counter: BoundedCycleCounter,
    concurrency: NonZeroUsize,
    sampling: Interval,
    progress: Arc<StatusLine<Progress>>,
    interrupted: oneshot::Receiver<()>,
    mut out: Sender<Result<WorkloadStats>>,
) {
    let mut iter_counter = cycle_counter;
    let sample_size = sampling.count().unwrap_or(u64::MAX);
    let sample_duration = sampling.period().unwrap_or(tokio::time::Duration::MAX);

    let stats_stream = stream
        .map(|scheduled_time| {
            iter_counter
                .next(scheduled_time)
                .map(|cycle| (cycle, scheduled_time))
        })
        .take_while(|opt| ready(opt.is_some()))
        .map(|opt| {
            let (cycle, scheduled_time) = opt.unwrap();
            tokio::task::unconstrained(workload.run(cycle, scheduled_time))
        })
        .buffer_unordered(concurrency.get())
        .inspect(|_| progress.tick())
        .take_until(interrupted)
        .terminate_after_error()
        .chunks_aggregated(sample_size, sample_duration, Vec::new, |errors, result| {
            if let Err(e) = result {
                errors.push(e)
            }
        })
        .map(|errors| (workload.take_stats(Instant::now()), errors));

    pin_mut!(stats_stream);

    workload.reset(Instant::now());
    while let Some((stats, errors)) = stats_stream.next().await {
        if out.send(Ok(stats)).await.is_err() {
            return;
        }
        for err in errors {
            if out.send(Err(err)).await.is_err() {
                return;
            }
        }
    }
}

/// Launches a new worker task that runs a series of invocations of the workload function.
///
/// The task will run as long as `deadline` produces new cycle numbers.
/// The task updates the `progress` bar after each successful cycle.
///
/// Returns a stream where workload statistics are published.
#[allow(clippy::too_many_arguments)]
fn spawn_stream(
    concurrency: NonZeroUsize,
    rate: Option<f64>,
    rate_sine_amplitude: Option<f64>, // Enables the sine wave if set
    rate_sine_frequency: f64,
    pacing: Pacing,
    sampling: Interval,
    workload: Workload,
    iter_counter: BoundedCycleCounter,
    progress: Arc<StatusLine<Progress>>,
    interrupted: oneshot::Receiver<()>,
) -> Receiver<Result<WorkloadStats>> {
    let (tx, rx) = channel(STATS_QUEUE_CAPACITY);

    tokio::spawn(async move {
        match rate {
            Some(rate) => {
                // NOTE: if 'rate_sine_amplitude' is empty or 0.0
                //       then it will behave like common uniform rate limiter.
                let stream = sinusoidal_interval_stream(
                    rate,
                    rate_sine_amplitude.unwrap_or(0.0) * rate, // transform to absolute value
                    rate_sine_frequency,
                    pacing,
                );
                run_stream(
                    stream,
                    workload,
                    iter_counter,
                    concurrency,
                    sampling,
                    progress,
                    interrupted,
                    tx,
                )
                .await
            }
            None => {
                let stream = futures::stream::repeat_with(Instant::now);
                run_stream(
                    stream,
                    workload,
                    iter_counter,
                    concurrency,
                    sampling,
                    progress,
                    interrupted,
                    tx,
                )
                .await
            }
        }
    });
    rx
}

/// Receives one item from each of the streams.
/// Streams that are closed are ignored.
async fn receive_one_of_each<Instant, S>(streams: &mut [S]) -> Vec<Instant>
where
    S: Stream<Item = Instant> + Unpin,
{
    let mut items = Vec::with_capacity(streams.len());
    for s in streams {
        if let Some(item) = s.next().await {
            items.push(item);
        }
    }
    items
}

/// Controls the intensity of requests sent to the server
pub struct ExecutionOptions {
    /// How long to execute
    pub duration: Interval,
    /// Range of the cycle counter
    pub cycle_range: (i64, i64),
    /// Maximum rate of requests in requests per second, `None` means no limit
    pub rate: Option<f64>,
    /// Rate sine wave amplitude
    pub rate_sine_amplitude: Option<f64>,
    /// Rate sine wave period
    pub rate_sine_period: Duration,
    /// When cycles are started if there is a rate
    pub pacing: Pacing,
    /// Number of parallel threads of execution
    pub threads: NonZeroUsize,
    /// Number of outstanding async requests per each thread
    pub concurrency: NonZeroUsize,
}

/// Executes the given function many times in parallel.
/// Draws a progress bar.
/// Returns the statistics such as throughput or duration histogram.
///
/// # Parameters
///   - `name`: text displayed next to the progress bar
///   - `count`: number of cycles
///   - `exec_options`: controls execution options such as parallelism level and rate
///   - `workload`: encapsulates a set of queries to execute
pub async fn par_execute(
    name: &str,
    exec_options: &ExecutionOptions,
    sampling: Interval,
    workload: Workload,
    show_progress: bool,
    keep_log: bool,
    hdrh_writer: &mut Option<Box<dyn HistogramWriter>>,
) -> Result<BenchmarkStats> {
    if exec_options.cycle_range.1 <= exec_options.cycle_range.0 {
        return Err(LatteError::Configuration(format!(
            "End cycle {} must not be lower than start cycle {}",
            exec_options.cycle_range.1, exec_options.cycle_range.0
        )));
    }

    let thread_count = exec_options.threads.get();
    let concurrency = exec_options.concurrency;
    let rate = exec_options.rate;
    let rate_sine_amplitude = exec_options.rate_sine_amplitude;
    let rate_sine_frequency = 1.0 / exec_options.rate_sine_period.as_secs_f64();
    // Each worker gets its own channel: polling tokio's `ctrl_c()` in every worker takes a lock
    // they all share. The listener starts before the workers are set up, so it doesn't miss a
    // Ctrl-C pressed meanwhile.
    let (interrupts, interrupted): (Vec<_>, Vec<_>) =
        (0..thread_count).map(|_| oneshot::channel()).unzip();
    let (interrupt_watcher, _interrupt_watcher) = async move {
        if ctrl_c().await.is_err() {
            // Without a listener the run can't be interrupted; dropping the senders would stop it.
            std::future::pending::<()>().await;
        }
        for interrupt in interrupts {
            let _ = interrupt.send(());
        }
    }
    .remote_handle();
    tokio::spawn(interrupt_watcher);

    // The workers are prepared before the clock of the run starts, so that they all start together
    let mut workers = Vec::with_capacity(thread_count);
    for worker_id in 0..thread_count {
        let mut worker = workload.clone()?;
        worker
            .prepare_worker(worker_id as u64, thread_count as u64)
            .await?;
        workers.push(worker);
    }

    let progress = match exec_options.duration {
        Interval::Count(count) => Progress::with_count(name.to_string(), count),
        Interval::Time(duration) => Progress::with_duration(name.to_string(), duration),
        Interval::Unbounded => unreachable!(),
    };
    let is_tty = std::io::stderr().is_terminal();
    let progress_opts = status_line::Options {
        initially_visible: show_progress,
        refresh_period: Duration::from_millis(if is_tty { 100 } else { 1000 }),
        enable_ansi_escapes: is_tty,
    };
    let progress = Arc::new(StatusLine::with_options(progress, progress_opts));
    let deadline = BoundedCycleCounter::new(exec_options.duration, exec_options.cycle_range);
    let mut streams = Vec::with_capacity(thread_count);
    let mut stats = Recorder::start(
        rate,
        concurrency,
        exec_options.threads,
        keep_log,
        hdrh_writer,
    );
    for (worker, interrupted) in workers.into_iter().zip(interrupted) {
        let s = spawn_stream(
            concurrency,
            rate.map(|r| r / (thread_count as f64)),
            rate_sine_amplitude,
            rate_sine_frequency,
            exec_options.pacing,
            sampling,
            worker,
            deadline.share(),
            progress.clone(),
            interrupted,
        );
        streams.push(s);
    }

    loop {
        let partial_stats = receive_one_of_each(&mut streams).await;
        let partial_stats: Vec<_> = partial_stats.into_iter().try_collect()?;
        if partial_stats.is_empty() {
            let context = workload.context();
            break Ok(stats.finish(
                context.report_metadata_snapshot(),
                context.metric_orientations_snapshot(),
            ));
        }

        let aggregate = stats.record(&partial_stats);
        if sampling.is_bounded() {
            progress.set_visible(false);
            println!("{aggregate}");
            progress.set_visible(show_progress);
        }
    }
}

trait TerminateAfterErrorExt: Stream + Sized {
    /// Terminates the stream immediately after returning the first error.
    fn terminate_after_error(self) -> TerminateAfterError<Self>;
}

impl<S, Item, E> TerminateAfterErrorExt for S
where
    S: Stream<Item = std::result::Result<Item, E>>,
{
    fn terminate_after_error(self) -> TerminateAfterError<Self> {
        TerminateAfterError {
            stream: self,
            error: false,
        }
    }
}

#[pin_project]
struct TerminateAfterError<S: Stream> {
    #[pin]
    stream: S,
    error: bool,
}

impl<S, Item, E> Stream for TerminateAfterError<S>
where
    S: Stream<Item = std::result::Result<Item, E>>,
{
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.error {
            return Poll::Ready(None);
        }
        let this = self.project();
        match this.stream.poll_next(cx) {
            Poll::Ready(Some(Err(e))) => {
                *this.error = true;
                Poll::Ready(Some(Err(e)))
            }
            other => other,
        }
    }
}

#[cfg(test)]
mod test {
    use crate::exec::TerminateAfterErrorExt;
    use futures::stream;
    use futures::StreamExt;

    #[tokio::test]
    async fn test_terminate() {
        let s = stream::iter(vec![Ok(1), Ok(2), Err(3), Ok(4), Err(5)]).terminate_after_error();
        assert_eq!(s.collect::<Vec<_>>().await, vec![Ok(1), Ok(2), Err(3)])
    }

    mod spawn_stream_test {
        use crate::config::{Interval, Pacing, RetryInterval, ValidationStrategy};
        use crate::error::LatteError;
        use crate::exec::cycle::BoundedCycleCounter;
        use crate::exec::progress::Progress;
        use crate::exec::workload::{FnRef, Program, Workload};
        use crate::exec::{par_execute, spawn_stream, ExecutionOptions, STATS_QUEUE_CAPACITY};
        use crate::scripting::context::Context;
        use crate::scripting::db_error::DbErrorKind;
        use crate::stats::histogram::HistogramWriter;
        use futures::StreamExt;
        use rune::Source;
        use status_line::StatusLine;
        use std::collections::HashMap;
        use std::num::NonZeroUsize;
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::sync::oneshot;

        #[cfg(feature = "cql")]
        fn test_context(retry_number: u64, validation_strategy: ValidationStrategy) -> Context {
            Context::new(
                None,
                501,
                "dc".to_string(),
                "rack".to_string(),
                retry_number,
                RetryInterval::new("1ms").expect("failed to parse retry interval"),
                validation_strategy,
            )
        }

        #[cfg(all(feature = "alternator", not(feature = "cql")))]
        fn test_context(retry_number: u64, validation_strategy: ValidationStrategy) -> Context {
            Context::new(
                None,
                retry_number,
                RetryInterval::new("1ms").expect("failed to parse retry interval"),
                validation_strategy,
                0,
            )
        }

        fn script_workload(script: &str, context: Context) -> Workload {
            let source = Source::memory(script).unwrap();
            let program = Program::new(source, HashMap::new()).unwrap();
            Workload::new(context, program, &[(FnRef::new("run"), 1.0)])
        }

        fn test_workload() -> Workload {
            script_workload(
                "pub async fn run(ctx, i) {}",
                test_context(0, ValidationStrategy::Ignore),
            )
        }

        struct TestHdrLog {
            base_time: std::time::Instant,
            interval_starts: Arc<std::sync::Mutex<Vec<Duration>>>,
        }

        impl HistogramWriter for TestHdrLog {
            fn base_time(&self) -> std::time::Instant {
                self.base_time
            }

            fn write_histogram(
                &mut self,
                _histogram: &hdrhistogram::Histogram<u64>,
                interval_start_time: Duration,
                _interval_duration: Duration,
                _tag: hdrhistogram::serialization::interval_log::Tag,
            ) -> std::io::Result<()> {
                self.interval_starts
                    .lock()
                    .unwrap()
                    .push(interval_start_time);
                Ok(())
            }
        }

        /// The clock of a run starts when all its workers are prepared.
        #[tokio::test]
        async fn run_is_timed_from_when_workers_are_prepared() {
            // Two workers take 0.25 s each to prepare, longer than the run
            let workload = script_workload(
                "pub async fn prepare_worker(ctx) { \
                     let start = ctx.elapsed_secs(); \
                     while ctx.elapsed_secs() < start + 0.25 {} \
                 } \
                 pub async fn run(ctx, i) {}",
                test_context(0, ValidationStrategy::Ignore),
            );
            let preparation = Duration::from_millis(500);
            let options = ExecutionOptions {
                duration: Interval::Time(Duration::from_millis(250)),
                cycle_range: (0, i64::MAX),
                rate: None,
                rate_sine_amplitude: None,
                rate_sine_period: Duration::from_secs(60),
                pacing: Pacing::default(),
                threads: NonZeroUsize::new(2).unwrap(),
                concurrency: NonZeroUsize::MIN,
            };
            let interval_starts = Arc::new(std::sync::Mutex::new(Vec::new()));
            let mut hdr_log: Option<Box<dyn HistogramWriter>> = Some(Box::new(TestHdrLog {
                base_time: std::time::Instant::now(),
                interval_starts: interval_starts.clone(),
            }));
            let stats = par_execute(
                "test",
                &options,
                Interval::Unbounded,
                workload,
                false,
                false,
                &mut hdr_log,
            )
            .await
            .unwrap();
            assert!(stats.cycle_count > 0);
            assert!(stats.elapsed_time_s < preparation.as_secs_f64());
            assert!(interval_starts.lock().unwrap()[0] >= preparation);
        }

        /// A cycle retried for failed validation counts once: as failed when it runs out of
        /// retries, as completed when an attempt passes.
        #[tokio::test]
        async fn retried_cycle_counts_once() {
            let failing = script_workload(
                "pub async fn run(ctx, i) { ctx.signal_failure(\"invalid\").await }",
                test_context(2, ValidationStrategy::Retry),
            );
            let result = failing.run(0, std::time::Instant::now()).await;
            assert!(matches!(
                result,
                Err(LatteError::Database(e)) if matches!(e.0, DbErrorKind::QueryRetriesExceeded(_))
            ));
            let stats = failing.take_stats(std::time::Instant::now());
            assert_eq!(stats.session_stats.req_retry_count, 2);
            assert_eq!(stats.function_stats[0].call_count, 1);
            assert_eq!(stats.function_stats[0].error_count, 1);

            let passing_on_retry = script_workload(
                "pub async fn run(ctx, i) { \
                     let attempt = ctx.data.get(\"attempt\").unwrap_or(0) + 1; \
                     ctx.data.insert(\"attempt\", attempt); \
                     if attempt < 2 { ctx.signal_failure(\"invalid\").await?; } \
                 }",
                test_context(2, ValidationStrategy::Retry),
            );
            passing_on_retry
                .run(0, std::time::Instant::now())
                .await
                .unwrap();
            let stats = passing_on_retry.take_stats(std::time::Instant::now());
            assert_eq!(stats.session_stats.req_retry_count, 1);
            assert_eq!(stats.function_stats[0].call_count, 1);
            assert_eq!(stats.function_stats[0].error_count, 0);
        }

        /// A cycle sent before it is due is timed from when it starts; a late one from when it
        /// was due.
        #[tokio::test]
        async fn cycle_is_timed_from_the_earlier_of_due_and_start() {
            let workload = test_workload();
            let second = Duration::from_secs(1);
            workload
                .run(0, std::time::Instant::now() + second)
                .await
                .unwrap();
            workload
                .run(1, std::time::Instant::now() - second)
                .await
                .unwrap();
            let stats = workload.take_stats(std::time::Instant::now());
            let latency = &stats.function_stats[0]
                .call_latency
                .distribution()
                .histogram
                .0;
            assert_eq!(latency.len(), 2);
            // A zero duration is recorded as 1 ns
            assert!(latency.min() > 1 && latency.min() < second.as_nanos() as u64);
            assert!(latency.max() >= second.as_nanos() as u64);
        }

        /// An interrupted worker stops at once, also while it waits for its next cycle.
        #[tokio::test]
        async fn interrupted_worker_stops() {
            let (interrupt, interrupted) = oneshot::channel();
            let progress = Progress::with_count("test".to_string(), 10);
            let progress_opts = status_line::Options {
                initially_visible: false,
                ..Default::default()
            };
            let rx = spawn_stream(
                NonZeroUsize::new(1).unwrap(),
                Some(0.1),
                None,
                0.0,
                Pacing::default(),
                Interval::Count(10),
                test_workload(),
                BoundedCycleCounter::new(Interval::Count(10), (0, i64::MAX)),
                Arc::new(StatusLine::with_options(progress, progress_opts)),
                interrupted,
            );
            // Let the worker start waiting for its first cycle
            tokio::task::yield_now().await;
            interrupt.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(5), rx.collect::<Vec<_>>())
                .await
                .expect("worker did not stop");
        }

        /// A worker must keep issuing requests while the consumer does not read its stats,
        /// as long as they fit into the stats queue.
        /// With a single-slot queue all the workers stalled on any delay of the consumer.
        #[tokio::test]
        async fn keeps_running_while_consumer_is_not_reading() {
            let sample_size = 10;
            // NOTE: The worker also sends the last, partially filled sample,
            //       so one cycle less makes it send exactly as many samples as the queue holds
            let cycles = STATS_QUEUE_CAPACITY as u64 * sample_size - 1;
            let runtime = tokio::runtime::Handle::current();
            let progress = Progress::with_count("test".to_string(), cycles);
            let progress_opts = status_line::Options {
                initially_visible: false,
                ..Default::default()
            };
            let (_interrupt, interrupted) = oneshot::channel();
            let rx = spawn_stream(
                NonZeroUsize::new(1).unwrap(),
                None,
                None,
                0.0,
                Pacing::default(),
                Interval::Count(sample_size),
                test_workload(),
                BoundedCycleCounter::new(Interval::Count(cycles), (0, i64::MAX)),
                Arc::new(StatusLine::with_options(progress, progress_opts)),
                interrupted,
            );
            // NOTE: The worker task exits only after its last sample is sent,
            //       so it must finish without anybody reading the samples
            let worker_finished = async {
                while runtime.metrics().num_alive_tasks() > 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(30), worker_finished)
                .await
                .expect("worker stalled on a full stats queue");

            let samples: Vec<_> = rx.map(|s| s.expect("workload failed")).collect().await;
            assert_eq!(samples.len(), STATS_QUEUE_CAPACITY);
            let completed: u64 = samples
                .iter()
                .flat_map(|s| &s.function_stats)
                .map(|s| s.call_count)
                .sum();
            assert_eq!(completed, cycles);
        }
    }

    mod sinusoidal_interval_stream_test {
        use crate::config::Pacing;
        use crate::exec::{SinusoidalIntervalStream, TIMER_RESOLUTION};
        use clap::ValueEnum;
        use futures::StreamExt;
        use std::time::{Duration, Instant};

        /// The stream must emit ticks at approximately the requested rate.
        #[tokio::test]
        async fn emits_ticks_at_expected_rate() {
            for pacing in Pacing::value_variants() {
                let rate = 5000.0; // 5000 ops/sec → 0.2ms per tick
                let mut stream = SinusoidalIntervalStream::new(rate, 0.0, 0.0, *pacing);
                let mut count = 0u32;
                let run_for = Duration::from_millis(50);
                let deadline = Instant::now() + run_for;
                while Instant::now() < deadline {
                    tokio::select! {
                        biased;
                        Some(_) = stream.next() => { count += 1; }
                        _ = tokio::time::sleep(run_for) => { break; }
                    }
                }
                // At 5000 Hz over 50ms, expect ~250 ticks. Wide tolerance for CI.
                assert!(
                    (150..=350).contains(&count),
                    "expected ~250 ticks at 5000 Hz over 50ms, got {count}"
                );
            }
        }

        /// The waker must be properly registered via Sleep::poll(cx) so that
        /// the executor wakes the task when the timer fires. If the waker
        /// were not registered, the stream would hang forever.
        #[tokio::test]
        async fn waker_is_registered_correctly() {
            for pacing in Pacing::value_variants() {
                let mut stream = SinusoidalIntervalStream::new(10.0, 0.0, 0.0, *pacing);
                // In its own task, so that nothing else wakes the stream
                let tick = tokio::spawn(async move { stream.next().await });
                let tick = tokio::time::timeout(Duration::from_secs(1), tick).await;
                assert!(
                    matches!(tick, Ok(Ok(Some(_)))),
                    "stream should emit a tick — waker may not be registered"
                );
            }
        }

        /// When the consumer is slower than the producer, accumulated ticks
        /// must be emitted rapidly without sleeping (catch-up behavior).
        #[tokio::test]
        async fn catches_up_after_delay() {
            for pacing in Pacing::value_variants() {
                let rate = 2000.0; // 0.5ms per tick
                let mut stream = SinusoidalIntervalStream::new(rate, 0.0, 0.0, *pacing);
                // Consume first tick
                let _ = stream.next().await;
                // Simulate a slow consumer: sleep 10ms → ~20 ticks accumulate
                tokio::time::sleep(Duration::from_millis(10)).await;
                // Rapidly consume — catch-up ticks should arrive without delay
                let start = Instant::now();
                let mut catchup = 0u32;
                for _ in 0..30 {
                    tokio::select! {
                        biased;
                        Some(_) = stream.next() => { catchup += 1; }
                        _ = tokio::time::sleep(Duration::from_millis(2)) => { break; }
                    }
                }
                let elapsed = start.elapsed();
                assert!(
                    catchup >= 10,
                    "expected at least 10 catch-up ticks after 10ms pause at 2kHz, got {catchup}"
                );
                // The burst should arrive much faster than the nominal rate
                assert!(
                    elapsed < Duration::from_millis(8),
                    "catch-up took {elapsed:?}, expected near-instant"
                );
            }
        }

        /// Ticks must come by the time they are due, not when the millisecond timer fires.
        #[tokio::test]
        async fn ticks_are_not_late() {
            for pacing in Pacing::value_variants() {
                let mut stream = SinusoidalIntervalStream::new(2000.0, 0.0, 0.0, *pacing);
                let mut lags = Vec::new();
                for _ in 0..200 {
                    let tick = stream.next().await.unwrap();
                    let now = Instant::now();
                    assert!(tick <= now + TIMER_RESOLUTION, "tick emitted too early");
                    lags.push(now.saturating_duration_since(tick));
                }
                lags.sort();
                let median = lags[lags.len() / 2];
                // Sleeping up to the tick makes the median lag about 0.7 ms
                assert!(median < Duration::from_micros(300), "median lag {median:?}");
            }
        }

        /// With zero amplitude, consecutive ticks should be uniformly spaced.
        #[tokio::test]
        async fn constant_rate_produces_uniform_ticks() {
            for pacing in Pacing::value_variants() {
                let rate = 2000.0; // 0.5ms per tick
                let mut stream = SinusoidalIntervalStream::new(rate, 0.0, 0.0, *pacing);
                let mut timestamps = Vec::new();
                for _ in 0..20 {
                    if let Some(tick_time) = stream.next().await {
                        timestamps.push(tick_time);
                    }
                }
                let expected = Duration::from_micros(500);
                for pair in timestamps.windows(2) {
                    let interval = pair[1].duration_since(pair[0]);
                    let diff = interval.abs_diff(expected);
                    assert!(
                        diff < Duration::from_micros(200),
                        "tick interval {interval:?} deviates too much from expected {expected:?}"
                    );
                }
            }
        }

        /// With sinusoidal amplitude, tick intervals should visibly vary.
        #[tokio::test]
        async fn sinusoidal_amplitude_varies_tick_rate() {
            for pacing in Pacing::value_variants() {
                // rate=1000, amplitude=500 → oscillates between 500 and 1500 Hz
                let mut stream = SinusoidalIntervalStream::new(1000.0, 500.0, 2.0, *pacing);
                let mut timestamps = Vec::new();
                // More than half a period, so that a stall can't hide the change
                for _ in 0..300 {
                    if let Some(t) = stream.next().await {
                        timestamps.push(t);
                    }
                }
                let intervals: Vec<Duration> = timestamps
                    .windows(2)
                    .map(|w| w[1].duration_since(w[0]))
                    .collect();
                let min = intervals.iter().min().unwrap();
                let max = intervals.iter().max().unwrap();
                assert!(
                    *max > *min + Duration::from_micros(100),
                    "expected varying tick intervals with amplitude, but min={min:?} max={max:?}"
                );
            }
        }

        /// With precise pacing no tick comes before its time.
        #[cfg(target_os = "linux")]
        #[tokio::test]
        async fn precise_ticks_are_not_early() {
            let mut stream = SinusoidalIntervalStream::new(2000.0, 0.0, 0.0, Pacing::Precise);
            for _ in 0..200 {
                let tick = stream.next().await.unwrap();
                assert!(tick <= Instant::now(), "tick emitted too early");
            }
        }
    }
}
