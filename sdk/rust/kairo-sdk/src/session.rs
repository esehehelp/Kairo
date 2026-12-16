use std::fmt;
use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde_json::{Map, Value};

use crate::client::{Command, Error, ErrorKind, Phase, Transport, WorkerClient};
use crate::env::Attempt;

static LIVE_THREADS: AtomicUsize = AtomicUsize::new(0);

#[doc(hidden)]
pub fn live_heartbeat_threads() -> usize {
    LIVE_THREADS.load(Ordering::SeqCst)
}

#[derive(Clone, Debug)]
pub struct Options {
    pub heartbeat_interval: Duration,
    pub poll_interval: Duration,
    pub timeout: Duration,
    pub rank: u32,
    pub log_failures: bool,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            heartbeat_interval: Duration::from_secs(10),
            poll_interval: Duration::from_secs(1),
            timeout: Duration::from_secs(10),
            rank: 0,
            log_failures: false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Running,
    Retired,
    Fenced,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ProgressEnvelope {
    pub unit: String,
    pub current: f64,
    pub total: Option<f64>,
    pub message: Option<String>,
    pub checkpoint_age_seconds: Option<f64>,
    pub detail: Map<String, Value>,
}

impl ProgressEnvelope {
    pub fn new(unit: impl Into<String>, current: f64) -> ProgressEnvelope {
        ProgressEnvelope { unit: unit.into(), current, ..ProgressEnvelope::default() }
    }

    pub fn to_value(&self) -> Value {
        let mut v = Map::new();
        v.insert("unit".into(), self.unit.clone().into());
        v.insert("current".into(), number(self.current));
        if let Some(total) = self.total {
            v.insert("total".into(), number(total));
        }
        if let Some(message) = &self.message {
            v.insert("message".into(), message.clone().into());
        }
        if let Some(age) = self.checkpoint_age_seconds {
            v.insert("checkpoint_age_seconds".into(), number(age));
        }
        v.insert("detail".into(), Value::Object(self.detail.clone()));
        Value::Object(v)
    }
}

fn number(x: f64) -> Value {
    if x.fract() == 0.0 && x.abs() < 9.007_199_254_740_992e15 {
        Value::from(x as i64)
    } else {
        serde_json::Number::from_f64(x).map_or(Value::Null, Value::Number)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SuspendRequest {
    pub kind: String,
    pub command_id: String,
    pub origin: String,
    pub reason: String,
    pub delivery_count: u64,
    pub execution_id: String,
    pub attempt_id: String,
}

impl SuspendRequest {
    pub fn is_signal(&self) -> bool {
        self.command_id.is_empty() && self.origin == "signal"
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SuspendResult {
    pub continuation_ref: Option<String>,
    pub payload: Map<String, Value>,
}

impl SuspendResult {
    pub fn new(continuation_ref: impl Into<String>) -> SuspendResult {
        SuspendResult { continuation_ref: Some(continuation_ref.into()), payload: Map::new() }
    }

    pub fn with_payload(mut self, payload: Map<String, Value>) -> SuspendResult {
        self.payload = payload;
        self
    }
}

#[derive(Debug)]
pub enum SafePointError<E> {
    Kairo(Error),
    Callback(E),
    NoContinuation,
}

impl<E: fmt::Display> fmt::Display for SafePointError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SafePointError::Kairo(e) => write!(f, "{e}"),
            SafePointError::Callback(e) => write!(f, "checkpoint failed: {e}"),
            SafePointError::NoContinuation => f.write_str("the checkpoint callback returned no continuation_ref"),
        }
    }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for SafePointError<E> {}

pub(crate) type ProgressSource = Arc<dyn Fn() -> Value + Send + Sync>;

enum Progress {
    Fixed(Value),
    Source(ProgressSource),
}

struct State {
    stop: bool,
    finished: bool,
    status: Status,
    terminal: Option<Error>,
    last_error: Option<Error>,
    progress: Progress,
    registered: bool,
    flush_requested: u64,
    flush_done: u64,
}

struct Inner {
    client: WorkerClient,
    options: Options,
    execution_id: String,
    attempt_id: String,
    state: Mutex<State>,
    wake: Condvar,
    done: Condvar,
}

struct SafePointState {
    last_poll: Option<Instant>,
    signal_handled: bool,
    pending_publication: Option<Publication>,
}

struct Publication {
    command_id: String,
    payload: Value,
    checkpoint: bool,
}

pub struct Session {
    inner: Arc<Inner>,
    thread: Mutex<Option<JoinHandle<()>>>,
    safe_point: Mutex<SafePointState>,
}

impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Session")
            .field("execution_id", &self.inner.execution_id)
            .field("attempt_id", &self.inner.attempt_id)
            .field("status", &self.status())
            .finish_non_exhaustive()
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn unavailable(e: &Error) -> bool {
    matches!(e.kind, ErrorKind::Transient | ErrorKind::RetryLater)
}

impl Session {
    pub(crate) fn start(attempt: &Attempt, options: Options) -> Session {
        let inner = Arc::new(Inner {
            client: attempt.client_with_timeout(options.timeout),
            options,
            execution_id: attempt.execution_id().to_string(),
            attempt_id: attempt.attempt_id().to_string(),
            state: Mutex::new(State {
                stop: false,
                finished: false,
                status: Status::Running,
                terminal: None,
                last_error: None,
                progress: Progress::Fixed(Value::Object(Map::new())),
                registered: false,
                flush_requested: 0,
                flush_done: 0,
            }),
            wake: Condvar::new(),
            done: Condvar::new(),
        });
        let worker = Arc::clone(&inner);
        LIVE_THREADS.fetch_add(1, Ordering::SeqCst);
        let thread = match std::thread::Builder::new().name("kairo-heartbeat".into()).spawn(move || worker.run()) {
            Ok(thread) => Some(thread),
            Err(e) => {
                LIVE_THREADS.fetch_sub(1, Ordering::SeqCst);
                let mut s = lock(&inner.state);
                s.finished = true;
                s.last_error =
                    Some(Error::new(ErrorKind::Permanent, format!("cannot start the heartbeat thread: {e}")));
                None
            }
        };
        Session {
            inner,
            thread: Mutex::new(thread),
            safe_point: Mutex::new(SafePointState { last_poll: None, signal_handled: false, pending_publication: None }),
        }
    }

    pub fn execution_id(&self) -> &str {
        &self.inner.execution_id
    }

    pub fn attempt_id(&self) -> &str {
        &self.inner.attempt_id
    }

    pub fn client(&self) -> &WorkerClient {
        &self.inner.client
    }

    pub fn status(&self) -> Status {
        lock(&self.inner.state).status
    }

    pub fn last_error(&self) -> Option<Error> {
        lock(&self.inner.state).last_error.clone()
    }

    pub fn set_progress(&self, progress: Value) {
        lock(&self.inner.state).progress = Progress::Fixed(progress);
    }

    pub fn set_progress_envelope(&self, progress: &ProgressEnvelope) {
        self.set_progress(progress.to_value());
    }

    pub(crate) fn set_progress_source(&self, source: ProgressSource) {
        lock(&self.inner.state).progress = Progress::Source(source);
    }

    pub fn flush(&self) {
        let deadline = Instant::now() + self.inner.options.timeout + Duration::from_millis(500);
        let mut s = lock(&self.inner.state);
        if s.finished || s.stop || s.status != Status::Running {
            return;
        }
        s.flush_requested += 1;
        let target = s.flush_requested;
        self.inner.wake.notify_all();
        while s.flush_done < target && !s.finished {
            let Some(left) = deadline.checked_duration_since(Instant::now()).filter(|d| !d.is_zero()) else {
                return;
            };
            s = self.inner.done.wait_timeout(s, left).unwrap_or_else(PoisonError::into_inner).0;
        }
    }

    pub fn close(&self) {
        let Some(thread) = lock(&self.thread).take() else {
            return;
        };
        let wait = (self.inner.options.timeout + Duration::from_millis(500)).max(Duration::from_secs(1));
        let deadline = Instant::now() + wait;
        let mut s = lock(&self.inner.state);
        s.stop = true;
        self.inner.wake.notify_all();
        while !s.finished {
            let Some(left) = deadline.checked_duration_since(Instant::now()).filter(|d| !d.is_zero()) else {
                return;
            };
            s = self.inner.done.wait_timeout(s, left).unwrap_or_else(PoisonError::into_inner).0;
        }
        drop(s);
        let _ = thread.join();
    }

    pub fn safe_point<E: fmt::Display>(
        &self,
        callback: impl FnOnce(&SuspendRequest) -> Result<SuspendResult, E>,
    ) -> Result<bool, SafePointError<E>> {
        let mut sp = lock(&self.safe_point);
        if let Some(e) = lock(&self.inner.state).terminal.clone() {
            return Err(SafePointError::Kairo(e));
        }
        if let Some(p) = sp.pending_publication.take() {
            match self.inner.client.ack(&p.command_id, Phase::Checkpointed, Some(&p.payload)) {
                Ok(()) if !p.checkpoint => return Ok(true),
                Ok(()) => {}
                Err(e) if e.kind == ErrorKind::Gone => {}
                Err(e) if unavailable(&e) => {
                    sp.pending_publication = Some(p);
                    return Ok(false);
                }
                Err(e) => return Err(SafePointError::Kairo(self.observe(e))),
            }
        }
        let now = Instant::now();
        if sp.last_poll.is_none_or(|last| now.duration_since(last) >= self.inner.options.poll_interval) {
            sp.last_poll = Some(now);
            let commands = match self.inner.client.poll_commands() {
                Ok(commands) => commands,
                Err(e) if unavailable(&e) => Vec::new(),
                Err(e) => return Err(SafePointError::Kairo(self.observe(e))),
            };
            if let Some(command) = commands.into_iter().find(|c| c.kind == "suspend" || c.kind == "checkpoint") {
                return self.suspend(command, callback, &mut sp);
            }
        }
        if crate::signals::stop_requested() {
            if !sp.signal_handled {
                let request = SuspendRequest {
                    kind: "suspend".into(),
                    command_id: String::new(),
                    origin: "signal".into(),
                    reason: "stop_signal".into(),
                    delivery_count: 1,
                    execution_id: self.inner.execution_id.clone(),
                    attempt_id: self.inner.attempt_id.clone(),
                };
                callback(&request).map_err(SafePointError::Callback)?;
                sp.signal_handled = true;
            }
            return Ok(true);
        }
        Ok(false)
    }

    fn suspend<E: fmt::Display>(
        &self,
        command: Command,
        callback: impl FnOnce(&SuspendRequest) -> Result<SuspendResult, E>,
        sp: &mut SafePointState,
    ) -> Result<bool, SafePointError<E>> {
        let client = &self.inner.client;
        let ack = |phase: Phase, payload: Option<&Value>| match client.ack(&command.id, phase, payload) {
            Ok(()) => Ok(true),
            Err(e) if e.kind == ErrorKind::Gone || unavailable(&e) => Ok(false),
            Err(e) => Err(SafePointError::Kairo(self.observe(e))),
        };
        if !ack(Phase::Accepted, None)? || !ack(Phase::Checkpointing, None)? {
            return Ok(false);
        }
        let request = SuspendRequest {
            kind: command.kind.clone(),
            command_id: command.id.clone(),
            origin: command.origin.clone(),
            reason: command.reason.clone(),
            delivery_count: command.delivery_count,
            execution_id: self.inner.execution_id.clone(),
            attempt_id: self.inner.attempt_id.clone(),
        };
        let reject = |reason: String| {
            if let Err(e) = client.ack(&command.id, Phase::Rejected, Some(&serde_json::json!({ "reason": reason }))) {
                self.observe(e);
            }
        };
        let checkpoint = command.kind == "checkpoint";
        let result = match callback(&request) {
            Ok(result) => result,
            Err(e) => {
                reject(e.to_string());
                if checkpoint {
                    return Ok(false);
                }
                return Err(SafePointError::Callback(e));
            }
        };
        let Some(continuation_ref) = result.continuation_ref.filter(|r| !r.is_empty()) else {
            reject("no continuation_ref".into());
            if checkpoint {
                return Ok(false);
            }
            return Err(SafePointError::NoContinuation);
        };
        let mut payload = result.payload;
        payload.insert("continuation_ref".into(), continuation_ref.into());
        let payload = Value::Object(payload);
        match client.ack(&command.id, Phase::Checkpointed, Some(&payload)) {
            Ok(()) => Ok(!checkpoint),
            Err(e) if e.kind == ErrorKind::Gone => Ok(false),
            Err(e) if unavailable(&e) => {
                sp.pending_publication = Some(Publication { command_id: command.id.clone(), payload, checkpoint });
                Ok(false)
            }
            Err(e) => Err(SafePointError::Kairo(self.observe(e))),
        }
    }

    fn observe(&self, e: Error) -> Error {
        self.inner.observe_terminal(&e);
        e
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.close();
    }
}

impl Inner {
    fn observe_terminal(&self, e: &Error) {
        let status = match e.kind {
            ErrorKind::Retired => Status::Retired,
            ErrorKind::Fenced => Status::Fenced,
            _ => return,
        };
        let mut s = lock(&self.state);
        if s.status == Status::Running {
            s.status = status;
            s.terminal = Some(e.clone());
        }
        self.wake.notify_all();
    }

    fn run(self: Arc<Inner>) {
        let mut warnings = Warnings::default();
        loop {
            let (stopping, flush_target) = {
                let s = lock(&self.state);
                if s.status != Status::Running {
                    break;
                }
                (s.stop, s.flush_requested)
            };
            let result = self.beat();
            if let Err(e) = &result {
                self.observe_terminal(e);
            }
            if self.options.log_failures {
                if let Some(message) = warnings.observe(&result) {
                    eprintln!("[kairo] heartbeat failed (the job continues): {message}");
                }
            }
            let mut s = lock(&self.state);
            s.last_error = result.err();
            s.flush_done = s.flush_done.max(flush_target);
            self.done.notify_all();
            if stopping || s.status != Status::Running {
                break;
            }
            let deadline = Instant::now().checked_add(self.options.heartbeat_interval);
            while !s.stop && s.flush_requested == s.flush_done && s.status == Status::Running {
                s = match deadline {
                    None => self.wake.wait(s).unwrap_or_else(PoisonError::into_inner),
                    Some(deadline) => {
                        let Some(left) = deadline.checked_duration_since(Instant::now()).filter(|d| !d.is_zero())
                        else {
                            break;
                        };
                        self.wake.wait_timeout(s, left).unwrap_or_else(PoisonError::into_inner).0
                    }
                };
            }
        }
        let mut s = lock(&self.state);
        s.finished = true;
        self.done.notify_all();
        drop(s);
        LIVE_THREADS.fetch_sub(1, Ordering::SeqCst);
    }

    fn beat(&self) -> Result<(), Error> {
        if !lock(&self.state).registered {
            let pid = std::process::id();
            let identity = crate::identity::process_identity(pid).map_err(|e| {
                Error::new(ErrorKind::Permanent, format!("cannot establish the process identity of pid {pid}: {e}"))
            })?;
            match self.client.register_process(self.options.rank, pid, &identity) {
                Err(e) if e.code.as_deref() == Some("worker_rank_taken") => {
                    if self.options.log_failures {
                        let _ = writeln!(
                            std::io::stderr(),
                            "[kairo] rank {} of this attempt is held by another process, so this one heartbeats unregistered: {}",
                            self.options.rank,
                            e.message
                        );
                    }
                }
                other => other?,
            }
            lock(&self.state).registered = true;
        }
        let progress = match &lock(&self.state).progress {
            Progress::Fixed(v) => Ok(v.clone()),
            Progress::Source(source) => Err(Arc::clone(source)),
        };
        let progress = progress.unwrap_or_else(|source| source());
        self.client.heartbeat(&progress)
    }
}

#[derive(Default)]
pub(crate) struct Warnings {
    last: Option<FailureKey>,
}

type FailureKey = (ErrorKind, Option<u16>, Option<String>, Option<Transport>);

impl Warnings {
    pub(crate) fn observe<'a>(&mut self, result: &'a Result<(), Error>) -> Option<&'a str> {
        match result {
            Ok(()) => {
                self.last = None;
                None
            }
            Err(e) => {
                let key = (e.kind, e.status, e.code.clone(), e.transport);
                if self.last.as_ref() == Some(&key) {
                    return None;
                }
                self.last = Some(key);
                Some(&e.message)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failure_is_warned_about_when_it_appears_or_changes() {
        let refused = || -> Result<(), Error> {
            Err(Error {
                kind: ErrorKind::Transient,
                status: None,
                code: None,
                transport: Some(Transport::Refused),
                message: "refused".into(),
            })
        };
        let status = |code: u16| -> Result<(), Error> {
            Err(Error {
                kind: crate::client::classify_status(code, ""),
                status: Some(code),
                code: None,
                transport: None,
                message: format!("HTTP {code}"),
            })
        };
        let mut w = Warnings::default();
        assert_eq!(w.observe(&refused()), Some("refused"));
        assert_eq!(w.observe(&refused()), None);
        assert_eq!(w.observe(&status(500)), Some("HTTP 500"));
        assert_eq!(w.observe(&status(500)), None);
        assert_eq!(w.observe(&status(503)), Some("HTTP 503"));
        assert_eq!(w.observe(&Ok(())), None);
        assert_eq!(w.observe(&status(503)), Some("HTTP 503"));
    }

    #[test]
    fn an_envelope_leaves_unset_fields_out() {
        let mut p = ProgressEnvelope::new("steps", 3.0);
        assert_eq!(p.to_value(), serde_json::json!({"unit": "steps", "current": 3, "detail": {}}));
        p.total = Some(10.0);
        p.message = Some("train".into());
        p.checkpoint_age_seconds = Some(1.5);
        p.detail.insert("loss".into(), 0.25.into());
        assert_eq!(
            p.to_value(),
            serde_json::json!({
                "unit": "steps", "current": 3, "total": 10, "message": "train",
                "checkpoint_age_seconds": 1.5, "detail": {"loss": 0.25}
            })
        );
    }
}
