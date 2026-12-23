use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use flate2::{Compression, write::GzEncoder};

use crate::cache::CacheStore;
use crate::config::HttpLimits;
use crate::snapshot::{Snapshot, unix_now};
const SSE_KEEPALIVE_SECS: u64 = 15;
const SSE_DATA_FRAGMENT_BYTES: usize = 1024 * 1024;
/// What is still read from a client that was answered early, and for how long.
const UNREAD_BYTES: u64 = 256 * 1024;
const UNREAD_WAIT: Duration = Duration::from_millis(500);
/// A smaller answer fits in a packet or two either way.
const GZIP_MIN_BYTES: usize = 1024;

#[derive(Clone, Debug)]
pub struct ProjectedResponse {
    pub content_type: String,
    pub body: Vec<u8>,
}

impl ProjectedResponse {
    pub fn json<T: serde::Serialize>(value: &T) -> Result<Self> {
        Ok(Self {
            content_type: "application/json".into(),
            body: serde_json::to_vec(value).context("serialize projected snapshot")?,
        })
    }
}

pub type SnapshotProjector<S> =
    Arc<dyn Fn(&S, &str, &str) -> Option<ProjectedResponse> + Send + Sync + 'static>;
pub type RefreshValidator<S> = Arc<dyn Fn(&S, &str) -> bool + Send + Sync + 'static>;
pub type HealthProjector<S> = Arc<dyn Fn(&S) -> ProjectedResponse + Send + Sync + 'static>;
pub type CommandHandler = Arc<
    dyn Fn(&str, serde_json::Value) -> std::result::Result<serde_json::Value, String>
        + Send
        + Sync
        + 'static,
>;

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct CommandRequest {
    pub operation: String,
    pub input: serde_json::Value,
}

/// Single-writer state shared by a host collector and transport threads.
pub struct SharedSnapshot<S: Snapshot> {
    pub(crate) state: Mutex<S>,
    pub(crate) changed: Condvar,
    store: CacheStore<S>,
    /// Serialize commits without holding the snapshot/read lock during I/O.
    persisted_revision: Mutex<Option<u64>>,
    refresh_requests: Mutex<VecDeque<String>>,
    /// When the cache file is written; see [`Self::coalesce_saves`].
    saves: Arc<Saves>,
}

/// The cache file's write schedule, shared with the writer thread.
#[derive(Default)]
struct Saves {
    plan: Mutex<SavePlan>,
    wake: Condvar,
}

#[derive(Default)]
struct SavePlan {
    /// Zero: every change is written before `update` returns (the default).
    every: Duration,
    /// A change is in memory that the file does not have yet.
    dirty: bool,
    last_write: Option<Instant>,
    writer: bool,
    stop: bool,
}

impl Saves {
    fn plan(&self) -> std::sync::MutexGuard<'_, SavePlan> {
        self.plan
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl<S: Snapshot> SharedSnapshot<S> {
    #[must_use]
    pub fn new(state: S, store: CacheStore<S>) -> Self {
        Self {
            state: Mutex::new(state),
            changed: Condvar::new(),
            store,
            persisted_revision: Mutex::new(None),
            refresh_requests: Mutex::new(VecDeque::new()),
            saves: Arc::default(),
        }
    }

    #[must_use]
    pub fn snapshot(&self) -> S {
        self.state.lock().map_or_else(
            |poisoned| poisoned.into_inner().clone(),
            |state| state.clone(),
        )
    }

    /// Look at the state in place. [`Self::snapshot`] copies all of it, which
    /// is wasteful for one field of a large cache; keep `look` short, since
    /// writers and other readers wait for it.
    pub fn read<R>(&self, look: impl FnOnce(&S) -> R) -> R {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        look(&state)
    }

    /// Write the cache file at most once per `every` instead of on each
    /// change. Memory, and so every reader and stream, is current as before;
    /// only the file lags, by at most `every`. The first change after a quiet
    /// spell is written at once; later ones wait for one deadline (the last
    /// write plus `every`). Nothing runs while nothing changes. [`Self::flush`]
    /// writes now, and dropping the snapshot writes what is left.
    ///
    /// For hosts whose cache is large and changes often: a full rewrite per
    /// change then costs more than everything else the host does.
    pub fn coalesce_saves(self: &Arc<Self>, every: Duration) {
        let spawn = {
            let mut plan = self.saves.plan();
            plan.every = every;
            !every.is_zero() && !std::mem::replace(&mut plan.writer, true)
        };
        if spawn {
            let saves = Arc::clone(&self.saves);
            let shared = Arc::downgrade(self);
            let spawned = thread::Builder::new()
                .name(format!("{}-cache-writer", S::APP_NAME))
                .spawn(move || write_when_due(&saves, &shared));
            if spawned.is_err() {
                // No thread: fall back to writing on each change.
                let mut plan = self.saves.plan();
                plan.every = Duration::ZERO;
                plan.writer = false;
            }
        }
    }

    /// Write the cache file now if memory is ahead of it.
    pub fn flush(&self) {
        self.saves.plan().dirty = false;
        self.persist_latest();
        self.saves.plan().last_write = Some(Instant::now());
    }

    /// After a change: write now (the default), or leave it to the writer.
    fn save_changed(&self) {
        let mut plan = self.saves.plan();
        if plan.every.is_zero() {
            drop(plan);
            self.persist_latest();
        } else if !plan.dirty {
            plan.dirty = true;
            drop(plan);
            // Only the first change of a burst wakes the writer.
            self.saves.wake.notify_one();
        }
    }

    pub fn request_refresh(&self, domain: String) {
        let mut requests = self
            .refresh_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !requests.contains(&domain) {
            requests.push_back(domain);
        }
    }

    pub fn take_refresh_request(&self) -> Option<String> {
        self.refresh_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop_front()
    }

    pub fn update(&self, mutate: impl FnOnce(&mut S)) {
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            mutate(&mut state);
            let revision = state.revision().saturating_add(1);
            state.set_revision(revision);
            state.set_saved_at(Some(unix_now()));
        }
        self.changed.notify_all();
        self.save_changed();
    }

    /// Replace a collector-owned payload while allowing a host to preserve
    /// health/notices that changed during an unlocked API request.
    pub fn replace_payload(&self, mut state: S, reconcile: impl FnOnce(&mut S, &S)) {
        {
            let mut current = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            reconcile(&mut state, &current);
            state.set_revision(current.revision().saturating_add(1));
            state.set_saved_at(Some(unix_now()));
            *current = state;
        }
        self.changed.notify_all();
        self.save_changed();
    }

    fn persist_latest(&self) {
        let mut persisted = self
            .persisted_revision
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Nothing new: do not copy the state just to find that out.
        let current = self.read(Snapshot::revision);
        if persisted.is_some_and(|revision| revision >= current) {
            return;
        }
        // Snapshot AFTER acquiring the commit lock. An older caller arriving
        // late must never roll durable state back over a newer revision.
        let snapshot = self.snapshot();
        let revision = snapshot.revision();
        match self.store.save_exact_owned(snapshot) {
            Ok(()) => *persisted = Some(revision),
            Err(error) => eprintln!("{} daemon: cache save failed: {error:#}", S::APP_NAME),
        }
    }
}

impl<S: Snapshot> Drop for SharedSnapshot<S> {
    fn drop(&mut self) {
        let dirty = {
            let mut plan = self.saves.plan();
            plan.stop = true;
            std::mem::take(&mut plan.dirty)
        };
        self.saves.wake.notify_all();
        if dirty {
            self.persist_latest();
        }
    }
}

/// The writer of [`SharedSnapshot::coalesce_saves`]: parked until a change,
/// then one wait until the write is due, then the write.
fn write_when_due<S: Snapshot>(saves: &Saves, shared: &Weak<SharedSnapshot<S>>) {
    loop {
        let mut plan = saves.plan();
        while !plan.dirty && !plan.stop {
            plan = saves
                .wake
                .wait(plan)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        while !plan.stop && plan.dirty {
            let wait = plan
                .last_write
                .map(|at| (at + plan.every).saturating_duration_since(Instant::now()))
                .filter(|wait| !wait.is_zero());
            let Some(wait) = wait else {
                break;
            };
            plan = saves
                .wake
                .wait_timeout(plan, wait)
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .0;
        }
        if plan.stop {
            // Dropping the snapshot writes what is left itself.
            return;
        }
        if !plan.dirty {
            // Flushed while this waited.
            continue;
        }
        plan.dirty = false;
        drop(plan);
        let Some(shared) = shared.upgrade() else {
            return;
        };
        shared.persist_latest();
        saves.plan().last_write = Some(Instant::now());
    }
}

pub struct ServerOptions<S: Snapshot> {
    pub shared: Arc<SharedSnapshot<S>>,
    /// Empty/None disables TCP. Use `127.0.0.1:0` in tests.
    pub bind: Option<String>,
    /// Optional owner-local Unix socket served with the same HTTP/SSE contract.
    pub unix_socket: Option<PathBuf>,
    pub token: String,
    /// Separate header/body bounds. Defaults to 16 KiB headers and 1 MiB body.
    /// Forward `DaemonConfig::http_limits` here when using the shared config.
    pub http_limits: HttpLimits,
    pub projector: Option<SnapshotProjector<S>>,
    pub refresh_validator: RefreshValidator<S>,
    pub health_projector: Option<HealthProjector<S>>,
    /// Optional authenticated application-command conduit. Hosts use this to
    /// keep credentials and source mutations inside the single daemon process.
    pub command_handler: Option<CommandHandler>,
    /// When the explicit `bind` is a specific, non-loopback, non-wildcard
    /// address (e.g. a Tailscale IP), the server ALSO binds the matching
    /// loopback alias (`127.0.0.1`/`::1`) on the same port by default, so
    /// local `127.0.0.1` clients keep working without exposing the wildcard
    /// LAN. Set this to opt out of the automatic loopback alias.
    pub disable_default_loopback: bool,
}

impl<S: Snapshot> ServerOptions<S> {
    #[must_use]
    pub fn new(shared: Arc<SharedSnapshot<S>>, token: String) -> Self {
        Self {
            shared,
            bind: Some("127.0.0.1:0".into()),
            unix_socket: None,
            token,
            http_limits: HttpLimits::default(),
            projector: None,
            refresh_validator: Arc::new(|_, domain| !domain.is_empty()),
            health_projector: None,
            command_handler: None,
            disable_default_loopback: false,
        }
    }
}

pub struct ServerHandle {
    pub http_address: Option<SocketAddr>,
    /// Address of the automatic loopback alias, when one was bound alongside a
    /// non-loopback `http_address` (see `ServerOptions::disable_default_loopback`).
    pub loopback_address: Option<SocketAddr>,
    pub unix_socket: Option<PathBuf>,
    stop: Arc<AtomicBool>,
    wake: Arc<Wake>,
}

impl ServerHandle {
    pub fn stop(&self) {
        self.stop.store(true, Ordering::Release);
        self.wake.wake();
    }
}

/// Ends the accept loops' wait when the server stops. They sleep in the
/// kernel until a client connects; without this they could only notice a
/// stop by looking again every few milliseconds, forty wake-ups a second
/// for an idle listener and up to 25 ms added to every request.
struct Wake {
    #[cfg(unix)]
    ends: Option<(
        std::os::unix::net::UnixStream,
        std::os::unix::net::UnixStream,
    )>,
}

impl Wake {
    fn new() -> Self {
        #[cfg(unix)]
        {
            let ends = std::os::unix::net::UnixStream::pair().ok();
            if let Some((_, write)) = &ends {
                // One byte per stop into an empty buffer; never wait for room.
                write.set_nonblocking(true).ok();
            }
            Self { ends }
        }
        #[cfg(not(unix))]
        Self {}
    }

    /// The byte is never read, so every accept loop sees it.
    fn wake(&self) {
        #[cfg(unix)]
        if let Some(ends) = &self.ends {
            let _ = (&ends.1).write(&[1]);
        }
    }

    /// Wait until `listener` has a client or the server stops. Returning
    /// early (a signal, or no wake socket) only makes the loop look again.
    #[cfg(unix)]
    fn wait_for_client(&self, listener: &impl std::os::fd::AsFd) {
        use rustix::event::{PollFd, PollFlags, poll};
        let Some((read, _)) = &self.ends else {
            thread::sleep(Duration::from_millis(25));
            return;
        };
        let mut waiting = [
            PollFd::new(listener, PollFlags::IN),
            PollFd::new(read, PollFlags::IN),
        ];
        if poll(&mut waiting, None).is_err() {
            thread::sleep(Duration::from_millis(25));
        }
    }

    #[cfg(not(unix))]
    fn wait_for_client<L>(&self, _listener: &L) {
        thread::sleep(Duration::from_millis(25));
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        self.stop();
        if let Some(path) = &self.unix_socket {
            let _ = fs::remove_file(path);
        }
    }
}

pub fn start_server<S: Snapshot>(options: ServerOptions<S>) -> Result<ServerHandle> {
    options.http_limits.validate()?;
    if options.token.len() < 32 {
        bail!("daemon bearer token is empty or too short");
    }
    let stop = Arc::new(AtomicBool::new(false));
    let wake = Arc::new(Wake::new());
    let shared_options = Arc::new(options);
    let mut http_address = None;
    let mut loopback_address = None;

    if let Some(bind) = shared_options
        .bind
        .as_deref()
        .filter(|bind| !bind.is_empty())
    {
        let listener = TcpListener::bind(bind)
            .with_context(|| format!("bind {} daemon HTTP server at {bind}", S::DISPLAY_NAME))?;
        let address = spawn_tcp_listener(listener, &shared_options, &stop, &wake)?;
        http_address = Some(address);

        // Default loopback alias: a specific non-loopback bind (e.g. a Tailscale
        // IP) ALSO serves the matching loopback address on the same port, so
        // `127.0.0.1` local access keeps working without binding the wildcard
        // `0.0.0.0` (which would expose the LAN). Opt out via
        // `disable_default_loopback`.
        if !shared_options.disable_default_loopback {
            if let Some(loop_addr) = default_loopback_alias(address) {
                let listener = TcpListener::bind(loop_addr).with_context(|| {
                    format!(
                        "bind {} daemon loopback alias at {loop_addr}",
                        S::DISPLAY_NAME
                    )
                })?;
                let address = spawn_tcp_listener(listener, &shared_options, &stop, &wake)?;
                loopback_address = Some(address);
            }
        }
    }

    #[cfg(unix)]
    let unix_socket = if let Some(path) = &shared_options.unix_socket {
        use std::os::unix::fs::PermissionsExt;
        use std::os::unix::net::UnixListener;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("create daemon socket directory {}", parent.display()))?;
        }
        if path.exists() {
            // A successful connection proves a live owner; otherwise the path is
            // a stale filesystem entry left by an unclean stop.
            if std::os::unix::net::UnixStream::connect(path).is_ok() {
                bail!("daemon Unix socket is already active: {}", path.display());
            }
            fs::remove_file(path)
                .with_context(|| format!("remove stale daemon socket {}", path.display()))?;
        }
        let listener = UnixListener::bind(path)
            .with_context(|| format!("bind daemon Unix socket {}", path.display()))?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
        listener.set_nonblocking(true)?;
        let options = Arc::clone(&shared_options);
        let listener_stop = Arc::clone(&stop);
        let listener_wake = Arc::clone(&wake);
        thread::spawn(move || accept_unix(listener, options, listener_stop, listener_wake));
        Some(path.clone())
    } else {
        None
    };
    #[cfg(not(unix))]
    let unix_socket = None;

    if http_address.is_none() && unix_socket.is_none() {
        bail!("daemon requires at least one HTTP or Unix-socket bind");
    }
    Ok(ServerHandle {
        http_address,
        loopback_address,
        unix_socket,
        stop,
        wake,
    })
}

/// Bind bookkeeping shared by the explicit HTTP listener and its optional
/// loopback alias: set non-blocking, read the resolved address, and spawn the
/// accept loop.
fn spawn_tcp_listener<S: Snapshot>(
    listener: TcpListener,
    shared_options: &Arc<ServerOptions<S>>,
    stop: &Arc<AtomicBool>,
    wake: &Arc<Wake>,
) -> Result<SocketAddr> {
    listener.set_nonblocking(true)?;
    let address = listener.local_addr().context("read daemon HTTP address")?;
    let options = Arc::clone(shared_options);
    let listener_stop = Arc::clone(stop);
    let listener_wake = Arc::clone(wake);
    thread::spawn(move || accept_tcp(listener, options, listener_stop, listener_wake));
    Ok(address)
}

/// Compute the loopback alias to bind alongside an explicit, resolved HTTP
/// address. Returns `None` when the explicit address already covers loopback
/// (loopback or wildcard/unspecified) or uses an ephemeral (`0`) port, so the
/// alias never double-binds a port the primary listener already owns.
fn default_loopback_alias(address: SocketAddr) -> Option<SocketAddr> {
    if address.port() == 0 {
        return None;
    }
    match address.ip() {
        IpAddr::V4(v4) => {
            if v4.is_loopback() || v4.is_unspecified() {
                None
            } else {
                Some(SocketAddr::new(
                    IpAddr::V4(Ipv4Addr::LOCALHOST),
                    address.port(),
                ))
            }
        }
        IpAddr::V6(v6) => {
            if v6.is_loopback() || v6.is_unspecified() {
                None
            } else {
                Some(SocketAddr::new(
                    IpAddr::V6(Ipv6Addr::LOCALHOST),
                    address.port(),
                ))
            }
        }
    }
}

#[allow(clippy::needless_pass_by_value)]
fn accept_tcp<S: Snapshot>(
    listener: TcpListener,
    options: Arc<ServerOptions<S>>,
    stop: Arc<AtomicBool>,
    wake: Arc<Wake>,
) {
    while !stop.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, _)) => {
                // macOS inherits O_NONBLOCK from the listener on accepted
                // sockets. `write_all` then returns EAGAIN once a response is
                // larger than the kernel send buffer, truncating snapshots.
                // Connection threads are intentionally blocking and bounded by
                // read/write timeouts, so clear inherited nonblocking mode.
                if let Err(error) = stream.set_nonblocking(false) {
                    eprintln!(
                        "{} daemon: configure client stream failed: {error}",
                        S::APP_NAME
                    );
                    continue;
                }
                let options = Arc::clone(&options);
                let stop = Arc::clone(&stop);
                thread::spawn(move || {
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
                    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
                    if let Err(error) = serve_connection(&stream, &options, &stop) {
                        eprintln!(
                            "{} daemon: client connection failed: {error:#}",
                            S::APP_NAME
                        );
                    }
                    finish_answer(&stream);
                });
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                wake.wait_for_client(&listener);
            }
            Err(error) => {
                eprintln!("{} daemon: accept failed: {error}", S::APP_NAME);
                thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

#[cfg(unix)]
#[allow(clippy::needless_pass_by_value)]
fn accept_unix<S: Snapshot>(
    listener: std::os::unix::net::UnixListener,
    options: Arc<ServerOptions<S>>,
    stop: Arc<AtomicBool>,
    wake: Arc<Wake>,
) {
    while !stop.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, _)) => {
                if let Err(error) = stream.set_nonblocking(false) {
                    eprintln!(
                        "{} daemon: configure Unix client stream failed: {error}",
                        S::APP_NAME
                    );
                    continue;
                }
                let options = Arc::clone(&options);
                let stop = Arc::clone(&stop);
                thread::spawn(move || {
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
                    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
                    if let Err(error) = serve_connection(stream, &options, &stop) {
                        eprintln!("{} daemon: Unix client failed: {error:#}", S::APP_NAME);
                    }
                });
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                wake.wait_for_client(&listener);
            }
            Err(error) => {
                eprintln!("{} daemon: Unix accept failed: {error}", S::APP_NAME);
                thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

/// Let the client read its answer before the connection goes.
///
/// A refused request is answered before its body is read. Closing with those
/// bytes unread makes the kernel reset the connection, and a reset can throw
/// away the answer on its way. So say there is no more to come, and read what
/// is left: a little, for a moment.
fn finish_answer(stream: &TcpStream) {
    if stream.shutdown(std::net::Shutdown::Write).is_err()
        || stream.set_read_timeout(Some(UNREAD_WAIT)).is_err()
    {
        return;
    }
    let mut left = stream.take(UNREAD_BYTES);
    let _ = std::io::copy(&mut left, &mut std::io::sink());
}

#[allow(clippy::too_many_lines)]
fn serve_connection<S, T>(
    mut stream: T,
    options: &ServerOptions<S>,
    stop: &AtomicBool,
) -> Result<()>
where
    S: Snapshot,
    T: Read + Write,
{
    let (mut request, content_length) = match read_http_headers(&mut stream, options.http_limits) {
        Ok(request) => request,
        Err(error) => return write_request_error(&mut stream, &error),
    };
    if !authorized(&request.headers, &options.token) {
        return write_http_response(
            &mut stream,
            "401 Unauthorized",
            "text/plain",
            b"unauthorized\n",
        );
    }
    // Authenticate before waiting for the rest of a potentially large body.
    // Header reads can include a small prefetched body prefix, but unauthenticated
    // clients never force a full-body allocation or a wait for that payload.
    if let Err(error) = read_http_body(&mut stream, &mut request.body, content_length) {
        return write_request_error(&mut stream, &error);
    }
    let gzip = accepts_gzip(&request.headers);
    let route = request.path.split('?').next().unwrap_or_default();
    match (request.method.as_str(), route) {
        ("GET", "/snapshot") => {
            let body = serde_json::to_vec(&options.shared.snapshot())
                .context("serialize daemon snapshot")?;
            write_http_answer(&mut stream, gzip, "application/json", &body)
        }
        ("GET", route) if route.starts_with("/snapshot/") => {
            let Some(projector) = &options.projector else {
                return write_http_response(
                    &mut stream,
                    "404 Not Found",
                    "text/plain",
                    b"unknown snapshot surface\n",
                );
            };
            let Some(response) = projector(&options.shared.snapshot(), route, &request.path) else {
                return write_http_response(
                    &mut stream,
                    "404 Not Found",
                    "text/plain",
                    b"unknown snapshot surface\n",
                );
            };
            write_http_answer(&mut stream, gzip, &response.content_type, &response.body)
        }
        ("GET", "/health") => {
            let response = options.health_projector.as_ref().map_or_else(
                || {
                    ProjectedResponse::json(&serde_json::json!({
                        "revision": options.shared.snapshot().revision(),
                        "saved_at": options.shared.snapshot().saved_at(),
                    }))
                },
                |projector| Ok(projector(&options.shared.snapshot())),
            )?;
            write_http_answer(&mut stream, gzip, &response.content_type, &response.body)
        }
        ("GET", "/events") => serve_sse(
            stream,
            &options.shared,
            stop,
            query_parameter(&request.path, "patch").as_deref() == Some("1"),
        ),
        ("POST", "/command") => {
            let Some(handler) = &options.command_handler else {
                return write_http_response(
                    &mut stream,
                    "404 Not Found",
                    "text/plain",
                    b"command conduit disabled\n",
                );
            };
            let command: CommandRequest = match serde_json::from_slice(&request.body) {
                Ok(command) => command,
                Err(error) => {
                    return write_http_response(
                        &mut stream,
                        "400 Bad Request",
                        "application/json",
                        &serde_json::to_vec(&serde_json::json!({"error": error.to_string()}))?,
                    );
                }
            };
            match handler(&command.operation, command.input) {
                Ok(output) => write_http_answer(
                    &mut stream,
                    gzip,
                    "application/json",
                    &serde_json::to_vec(&output)?,
                ),
                Err(error) => write_http_response(
                    &mut stream,
                    "500 Internal Server Error",
                    "application/json",
                    &serde_json::to_vec(&serde_json::json!({"error": error}))?,
                ),
            }
        }
        ("POST", "/refresh") => {
            let domain = query_parameter(&request.path, "domain").unwrap_or_default();
            let snapshot = options.shared.snapshot();
            if domain.is_empty() || !(options.refresh_validator)(&snapshot, &domain) {
                return write_http_response(
                    &mut stream,
                    "400 Bad Request",
                    "text/plain",
                    b"unknown refresh domain\n",
                );
            }
            options.shared.request_refresh(domain);
            write_http_response(
                &mut stream,
                "202 Accepted",
                "application/json",
                b"{\"queued\":true}\n",
            )
        }
        _ => write_http_response(&mut stream, "404 Not Found", "text/plain", b"not found\n"),
    }
}

#[derive(Debug)]
struct HttpRequest {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

#[derive(Debug)]
enum RequestLimit {
    Headers,
    Body,
}
impl std::fmt::Display for RequestLimit {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Headers => "HTTP request headers exceed the configured limit",
            Self::Body => "HTTP request body exceeds the configured limit",
        })
    }
}
impl std::error::Error for RequestLimit {}

fn write_request_error(stream: &mut impl Write, error: &anyhow::Error) -> Result<()> {
    let (status, message): (&str, &[u8]) = match error.downcast_ref::<RequestLimit>() {
        Some(RequestLimit::Headers) => (
            "431 Request Header Fields Too Large",
            b"request headers too large\n",
        ),
        Some(RequestLimit::Body) => ("413 Payload Too Large", b"request body too large\n"),
        None => ("400 Bad Request", b"invalid HTTP request\n"),
    };
    // Never reflect a header value, credential or body fragment in a parse error.
    write_http_response(stream, status, "text/plain", message)
}

fn read_http_headers(stream: &mut impl Read, limits: HttpLimits) -> Result<(HttpRequest, usize)> {
    let mut bytes = Vec::new();
    let mut chunk = [0_u8; 1024];
    let body_start = loop {
        let remaining = limits.max_header_bytes.saturating_sub(bytes.len());
        if remaining == 0 {
            return Err(RequestLimit::Headers.into());
        }
        let amount = remaining.min(chunk.len());
        let read = stream.read(&mut chunk[..amount])?;
        if read == 0 {
            bail!("HTTP request ended before headers");
        }
        let search_start = bytes.len().saturating_sub(3);
        bytes.extend_from_slice(&chunk[..read]);
        if let Some(position) = bytes[search_start..]
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
        {
            break search_start + position + 4;
        }
    };
    let text =
        std::str::from_utf8(&bytes[..body_start - 4]).context("HTTP headers are not UTF-8")?;
    let mut lines = text.split("\r\n");
    let request_line = lines.next().context("missing HTTP request line")?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next().context("missing HTTP method")?.to_string();
    if !matches!(method.as_str(), "GET" | "POST") {
        bail!("only GET and POST are supported");
    }
    let path = parts.next().context("missing HTTP path")?.to_string();
    let mut headers = BTreeMap::new();
    for line in lines {
        let (name, value) = line.split_once(':').context("malformed HTTP header")?;
        let name = name.trim().to_ascii_lowercase();
        if name.is_empty() {
            bail!("empty HTTP header name");
        }
        // Ambiguous framing cannot safely share a transport limit with a proxy.
        if name == "transfer-encoding" {
            bail!("Transfer-Encoding is unsupported; send Content-Length");
        }
        let duplicate = headers
            .insert(name.clone(), value.trim().to_string())
            .is_some();
        if duplicate && name == "content-length" {
            bail!("duplicate Content-Length");
        }
    }
    let content_length = headers.get("content-length").map_or(Ok(0_usize), |value| {
        if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
            bail!("invalid Content-Length");
        }
        value.parse::<usize>().context("invalid Content-Length")
    })?;
    if content_length > limits.max_body_bytes {
        return Err(RequestLimit::Body.into());
    }
    let mut body = bytes.split_off(body_start);
    body.truncate(content_length);
    Ok((
        HttpRequest {
            method,
            path,
            headers,
            body,
        },
        content_length,
    ))
}

fn read_http_body(stream: &mut impl Read, body: &mut Vec<u8>, content_length: usize) -> Result<()> {
    let mut chunk = [0_u8; 8192];
    while body.len() < content_length {
        let amount = (content_length - body.len()).min(chunk.len());
        let read = stream.read(&mut chunk[..amount])?;
        if read == 0 {
            bail!("HTTP request body ended early");
        }
        body.extend_from_slice(&chunk[..read]);
    }
    Ok(())
}

fn authorized(headers: &BTreeMap<String, String>, expected: &str) -> bool {
    let Some(candidate) = headers
        .get("authorization")
        .and_then(|value| value.strip_prefix("Bearer "))
    else {
        return false;
    };
    constant_time_eq(candidate.as_bytes(), expected.as_bytes())
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.iter()
        .zip(right)
        .fold(0_u8, |difference, (left, right)| {
            difference | (left ^ right)
        })
        == 0
}

fn query_parameter(path: &str, key: &str) -> Option<String> {
    path.split_once('?').and_then(|(_, query)| {
        url::form_urlencoded::parse(query.as_bytes())
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.into_owned())
    })
}

/// Whether the client asked for gzip. One that names no encoding gets none.
fn accepts_gzip(headers: &BTreeMap<String, String>) -> bool {
    let mut any = false;
    for offer in headers
        .get("accept-encoding")
        .map_or("", String::as_str)
        .split(',')
    {
        let mut parts = offer.split(';');
        let name = parts.next().unwrap_or_default().trim();
        let refused = parts.any(|part| {
            part.trim()
                .strip_prefix("q=")
                .is_some_and(|weight| weight.trim().parse::<f32>().is_ok_and(|q| q <= 0.0))
        });
        if name.eq_ignore_ascii_case("gzip") || name.eq_ignore_ascii_case("x-gzip") {
            return !refused;
        }
        any |= name == "*" && !refused;
    }
    any
}

/// A successful answer, compressed for a client that asked and when it is worth it.
fn write_http_answer(
    stream: &mut impl Write,
    gzip: bool,
    content_type: &str,
    body: &[u8],
) -> Result<()> {
    if !gzip || body.len() < GZIP_MIN_BYTES {
        return write_http_response(stream, "200 OK", content_type, body);
    }
    // The fastest level: a snapshot of many megabytes is asked for every few seconds.
    let mut packed = GzEncoder::new(Vec::with_capacity(body.len() / 8), Compression::fast());
    packed.write_all(body).context("compress answer")?;
    let packed = packed.finish().context("compress answer")?;
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Encoding: gzip\r\nVary: Accept-Encoding\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        packed.len()
    )?;
    stream.write_all(&packed)?;
    stream.flush()?;
    Ok(())
}

fn write_http_response(
    stream: &mut impl Write,
    status: &str,
    content_type: &str,
    body: &[u8],
) -> Result<()> {
    write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        body.len()
    )?;
    stream.write_all(body)?;
    stream.flush()?;
    Ok(())
}

/// Server-sent snapshots. With `patches`, the first event is the full
/// snapshot (`event: snapshot`) and later ones are JSON merge patches against
/// the previous event (`event: patch`, see [`crate::patch`]); otherwise every
/// event is the full snapshot.
fn serve_sse<S: Snapshot, T: Write>(
    mut stream: T,
    shared: &SharedSnapshot<S>,
    stop: &AtomicBool,
    patches: bool,
) -> Result<()> {
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-store\r\nConnection: keep-alive\r\nX-Accel-Buffering: no\r\n\r\n"
    )?;
    let mut revision = u64::MAX;
    let mut sent: Option<serde_json::Value> = None;
    while !stop.load(Ordering::Acquire) {
        let mut guard = shared
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.revision() == revision {
            let waited = shared
                .changed
                .wait_timeout(guard, Duration::from_secs(SSE_KEEPALIVE_SECS))
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard = waited.0;
            if waited.1.timed_out() {
                drop(guard);
                stream.write_all(b": keepalive\n\n")?;
                stream.flush()?;
                continue;
            }
        }
        let snapshot = guard.clone();
        revision = snapshot.revision();
        drop(guard);
        let (event, data) = if patches {
            let value = serde_json::to_value(&snapshot).context("serialize SSE snapshot")?;
            let event = match sent.as_ref() {
                Some(previous) => (
                    "patch",
                    serde_json::to_string(
                        &crate::patch::diff(previous, &value)
                            .unwrap_or_else(|| serde_json::json!({})),
                    )
                    .context("serialize SSE patch")?,
                ),
                None => (
                    "snapshot",
                    serde_json::to_string(&value).context("serialize SSE snapshot")?,
                ),
            };
            sent = Some(value);
            event
        } else {
            (
                "snapshot",
                serde_json::to_string(&snapshot).context("serialize SSE snapshot")?,
            )
        };
        write!(stream, "id: {revision}\nevent: {event}\n")?;
        write_sse_data(&mut stream, &data)?;
        stream.write_all(b"\n")?;
        stream.flush()?;
    }
    Ok(())
}

fn write_sse_data(stream: &mut impl Write, data: &str) -> Result<()> {
    let mut start = 0;
    while start < data.len() {
        let mut end = (start + SSE_DATA_FRAGMENT_BYTES).min(data.len());
        while !data.is_char_boundary(end) {
            end -= 1;
        }
        stream.write_all(b"data:")?;
        stream.write_all(&data.as_bytes()[start..end])?;
        stream.write_all(b"\n")?;
        start = end;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};
    use std::net::TcpStream;

    #[derive(Clone, Debug, Default, Serialize, Deserialize)]
    struct State {
        revision: u64,
        saved_at: Option<i64>,
        value: String,
    }

    impl Snapshot for State {
        const APP_NAME: &'static str = "remote-cli-test";
        const DISPLAY_NAME: &'static str = "Remote test";
        const CACHE_DIR_ENV: &'static str = "REMOTE_CLI_TEST_CACHE_DIR";
        fn revision(&self) -> u64 {
            self.revision
        }
        fn set_revision(&mut self, value: u64) {
            self.revision = value;
        }
        fn saved_at(&self) -> Option<i64> {
            self.saved_at
        }
        fn set_saved_at(&mut self, value: Option<i64>) {
            self.saved_at = value;
        }
    }

    fn try_raw_http(
        address: SocketAddr,
        token: Option<&str>,
        method: &str,
        path: &str,
    ) -> std::io::Result<String> {
        let mut stream = TcpStream::connect(address)?;
        stream.set_read_timeout(Some(Duration::from_secs(2)))?;
        write!(
            stream,
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n{}\r\n",
            token.map_or_else(String::new, |value| format!(
                "Authorization: Bearer {value}\r\n"
            ))
        )?;
        stream.flush()?;
        let mut response = String::new();
        stream.read_to_string(&mut response)?;
        Ok(response)
    }

    fn raw_http(address: SocketAddr, token: Option<&str>, method: &str, path: &str) -> String {
        try_raw_http(address, token, method, path).unwrap()
    }

    fn serve_value(value: &str) -> (ServerHandle, SocketAddr, String, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let shared = Arc::new(SharedSnapshot::new(
            State {
                value: value.into(),
                ..State::default()
            },
            CacheStore::new(dir.path().join("state.json")),
        ));
        let token = "x".repeat(64);
        let handle = start_server(ServerOptions::new(shared, token.clone())).unwrap();
        let address = handle.http_address.unwrap();
        (handle, address, token, dir)
    }

    #[test]
    fn a_refused_request_with_a_body_gets_its_answer_not_a_reset() {
        let (_handle, address, _token, _dir) = serve_value("hello");
        for size in [40, 4_000, 100_000] {
            for turn in 0..40 {
                let mut stream = TcpStream::connect(address).unwrap();
                write!(
                    stream,
                    "POST /command HTTP/1.1\r\nHost: x\r\nContent-Length: {size}\r\n\r\n"
                )
                .unwrap();
                // As HTTP libraries do: the body leaves on its own, and the
                // refusal can be there first.
                if turn % 2 == 0 {
                    thread::sleep(Duration::from_millis(2));
                }
                stream.write_all(&vec![b' '; size]).unwrap();
                let mut answer = String::new();
                stream.read_to_string(&mut answer).unwrap();
                assert!(answer.starts_with("HTTP/1.1 401"), "{answer}");
            }
        }
    }

    #[test]
    fn a_refused_client_that_says_nothing_more_is_let_go() {
        let (_handle, address, _token, _dir) = serve_value("hello");
        let started = Instant::now();
        let mut stream = TcpStream::connect(address).unwrap();
        write!(
            stream,
            "POST /command HTTP/1.1\r\nContent-Length: 900000\r\n\r\n"
        )
        .unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        assert!(answer.starts_with("HTTP/1.1 401"));
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn authenticated_snapshot_and_refresh_are_generic() {
        let dir = tempfile::tempdir().unwrap();
        let store = CacheStore::new(dir.path().join("state.json"));
        let shared = Arc::new(SharedSnapshot::new(
            State {
                value: "hello".into(),
                ..State::default()
            },
            store,
        ));
        let token = "x".repeat(64);
        let mut options = ServerOptions::new(Arc::clone(&shared), token.clone());
        options.refresh_validator = Arc::new(|_, domain| domain == "mail");
        let handle = start_server(options).unwrap();
        let address = handle.http_address.unwrap();
        assert!(raw_http(address, None, "GET", "/snapshot").starts_with("HTTP/1.1 401"));
        let response = raw_http(address, Some(&token), "GET", "/snapshot");
        assert!(response.contains("hello"));
        assert!(
            raw_http(address, Some(&token), "POST", "/refresh?domain=nope")
                .starts_with("HTTP/1.1 400")
        );
        assert!(
            raw_http(address, Some(&token), "POST", "/refresh?domain=mail")
                .starts_with("HTTP/1.1 202")
        );
        assert_eq!(shared.take_refresh_request().as_deref(), Some("mail"));
    }

    /// The head and the raw body of one request, with the given Accept-Encoding.
    fn answer(
        address: SocketAddr,
        token: &str,
        request: &str,
        encoding: Option<&str>,
        input: &str,
    ) -> (String, Vec<u8>) {
        let mut stream = TcpStream::connect(address).unwrap();
        let encoding = encoding.map_or_else(String::new, |e| format!("Accept-Encoding: {e}\r\n"));
        write!(
            stream,
            "{request} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\n{encoding}Content-Length: {}\r\n\r\n{input}",
            input.len()
        )
        .unwrap();
        let mut bytes = Vec::new();
        stream.read_to_end(&mut bytes).unwrap();
        let end = bytes.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let head = String::from_utf8(bytes[..end].to_vec()).unwrap();
        assert!(head.contains(&format!("Content-Length: {}", bytes.len() - end - 4)));
        (head, bytes[end + 4..].to_vec())
    }

    #[test]
    fn answers_are_compressed_only_for_clients_that_ask() {
        let dir = tempfile::tempdir().unwrap();
        let store = CacheStore::new(dir.path().join("state.json"));
        let shared = Arc::new(SharedSnapshot::new(
            State {
                value: "point,".repeat(100_000),
                ..State::default()
            },
            store,
        ));
        let token_path = dir.path().join("token");
        let token = crate::load_or_create_token(&token_path).unwrap();
        let mut options = ServerOptions::new(shared, token.clone());
        options.command_handler = Some(Arc::new(|_, input| Ok(input)));
        let handle = start_server(options).unwrap();
        let address = handle.http_address.unwrap();

        let (head, plain) = answer(address, &token, "GET /snapshot", None, "");
        assert!(!head.contains("Content-Encoding"));
        for refused in ["identity", "gzip;q=0, *", "gzip; q=0.0", "br"] {
            let (head, body) = answer(address, &token, "GET /snapshot", Some(refused), "");
            assert!(!head.contains("Content-Encoding"), "{refused}");
            assert_eq!(body, plain);
        }
        for asked in ["gzip", "br, GZIP;q=0.5", "*"] {
            let (head, body) = answer(address, &token, "GET /snapshot", Some(asked), "");
            assert!(head.contains("Content-Encoding: gzip"), "{asked}");
            assert!(body.len() * 20 < plain.len());
            let mut unpacked = Vec::new();
            flate2::read::GzDecoder::new(&body[..])
                .read_to_end(&mut unpacked)
                .unwrap();
            assert_eq!(unpacked, plain);
        }
        // Not worth it for a short answer, and errors stay readable.
        let (head, _) = answer(address, &token, "GET /health", Some("gzip"), "");
        assert!(!head.contains("Content-Encoding"));
        let (head, _) = answer(address, "wrong", "GET /snapshot", Some("gzip"), "");
        assert!(head.starts_with("HTTP/1.1 401") && !head.contains("Content-Encoding"));
        let input = format!(
            "{{\"operation\":\"echo\",\"input\":\"{}\"}}",
            "b".repeat(5000)
        );
        let (head, body) = answer(address, &token, "POST /command", Some("gzip"), &input);
        assert!(head.contains("Content-Encoding: gzip") && body.len() < 200);

        // This crate's own client asks, and unpacks what it gets.
        let endpoint = format!("http://{address}");
        let state: State = crate::fetch_json(&endpoint, &token_path, "/snapshot").unwrap();
        assert_eq!(state.value.len(), 600_000);
        let request = CommandRequest {
            operation: "echo".into(),
            input: serde_json::json!("c".repeat(5000)),
        };
        let echo: String = crate::post_json(&endpoint, &token_path, "/command", &request).unwrap();
        assert_eq!(echo.len(), 5000);
    }

    #[test]
    fn an_event_stream_is_never_compressed() {
        let dir = tempfile::tempdir().unwrap();
        let store = CacheStore::new(dir.path().join("state.json"));
        let state = State {
            value: "point,".repeat(1000),
            ..State::default()
        };
        let token = "e".repeat(64);
        let handle = start_server(ServerOptions::new(
            Arc::new(SharedSnapshot::new(state, store)),
            token.clone(),
        ))
        .unwrap();
        let mut stream = TcpStream::connect(handle.http_address.unwrap()).unwrap();
        write!(
            stream,
            "GET /events HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nAccept-Encoding: gzip\r\n\r\n"
        )
        .unwrap();
        let mut first = [0_u8; 2048];
        stream.read_exact(&mut first).unwrap();
        let first = String::from_utf8_lossy(&first);
        assert!(first.contains("event: snapshot") && !first.contains("Content-Encoding"));
    }

    #[test]
    fn large_snapshot_survives_slow_reader_backpressure() {
        const VALUE_BYTES: usize = 4 * 1024 * 1024;
        let dir = tempfile::tempdir().unwrap();
        let store = CacheStore::new(dir.path().join("state.json"));
        let shared = Arc::new(SharedSnapshot::new(
            State {
                value: "x".repeat(VALUE_BYTES),
                ..State::default()
            },
            store,
        ));
        let token = "l".repeat(64);
        let handle = start_server(ServerOptions::new(shared, token.clone())).unwrap();
        let mut stream = TcpStream::connect(handle.http_address.unwrap()).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        write!(
            stream,
            "GET /snapshot HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\n\r\n"
        )
        .unwrap();
        stream.flush().unwrap();

        // Let the server fill its kernel send buffer before consuming bytes.
        // On macOS an accepted socket inherited O_NONBLOCK from the listener;
        // before the fix this forced write_all to return EAGAIN and truncated
        // the body at a few hundred KiB.
        thread::sleep(Duration::from_millis(250));
        let mut response = Vec::new();
        stream.read_to_end(&mut response).unwrap();
        let header_end = response
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .unwrap();
        let headers = std::str::from_utf8(&response[..header_end]).unwrap();
        assert!(headers.starts_with("HTTP/1.1 200 OK"));
        let expected_length = headers
            .lines()
            .find_map(|line| {
                line.strip_prefix("Content-Length: ")
                    .and_then(|value| value.parse::<usize>().ok())
            })
            .unwrap();
        let body = &response[header_end + 4..];
        assert_eq!(body.len(), expected_length);
        let decoded: State = serde_json::from_slice(body).unwrap();
        assert_eq!(decoded.value.len(), VALUE_BYTES);
    }

    #[test]
    fn shared_updates_revision_and_persists() {
        let dir = tempfile::tempdir().unwrap();
        let store = CacheStore::new(dir.path().join("state.json"));
        let shared = SharedSnapshot::new(State::default(), store.clone());
        shared.update(|state| state.value = "new".into());
        assert_eq!(shared.snapshot().revision, 1);
        assert_eq!(store.load().unwrap().value, "new");
    }

    #[test]
    fn read_looks_at_the_state_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let shared = SharedSnapshot::new(
            State::default(),
            CacheStore::new(dir.path().join("state.json")),
        );
        shared.update(|state| state.value = "seen".into());
        assert_eq!(shared.read(|state| state.value.len()), 4);
        assert_eq!(shared.read(Snapshot::revision), 1);
    }

    #[test]
    fn coalesced_saves_keep_memory_current_and_the_file_at_most_one_interval_behind() {
        let wait_for = |store: &CacheStore<State>, value: &str| {
            let deadline = Instant::now() + Duration::from_secs(10);
            while store.load().unwrap().value != value {
                assert!(
                    Instant::now() < deadline,
                    "{value:?} never reached the file"
                );
                thread::sleep(Duration::from_millis(5));
            }
        };
        // A long interval: the first change is written at once, later ones
        // wait, and flush or drop writes them.
        let dir = tempfile::tempdir().unwrap();
        let store = CacheStore::new(dir.path().join("state.json"));
        let shared = Arc::new(SharedSnapshot::new(State::default(), store.clone()));
        shared.coalesce_saves(Duration::from_secs(3600));
        shared.update(|state| state.value = "first".into());
        wait_for(&store, "first");
        for round in 0..50 {
            shared.update(|state| state.value = format!("burst {round}"));
        }
        assert_eq!(shared.snapshot().value, "burst 49", "memory is current");
        assert_eq!(shared.snapshot().revision, 51);
        assert_eq!(store.load().unwrap().value, "first", "the file waits");
        shared.flush();
        assert_eq!(store.load().unwrap().value, "burst 49");
        assert_eq!(store.load().unwrap().revision, 51);
        shared.update(|state| state.value = "last".into());
        assert_eq!(store.load().unwrap().value, "burst 49");
        drop(shared);
        assert_eq!(store.load().unwrap().value, "last", "dropping writes it");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);

        // A short interval: a burst reaches the file by its deadline with no
        // further change to push it.
        let dir = tempfile::tempdir().unwrap();
        let store = CacheStore::new(dir.path().join("state.json"));
        let shared = Arc::new(SharedSnapshot::new(State::default(), store.clone()));
        shared.coalesce_saves(Duration::from_millis(150));
        shared.update(|state| state.value = "one".into());
        wait_for(&store, "one");
        shared.update(|state| state.value = "two".into());
        shared.replace_payload(State::default(), |state, _| state.value = "three".into());
        wait_for(&store, "three");
        assert_eq!(store.load().unwrap().revision, 3);
    }

    #[test]
    fn concurrent_cache_saves_are_atomic_private_and_clean_up() {
        let dir = tempfile::tempdir().unwrap();
        let store = CacheStore::new(dir.path().join("state.json"));
        store.save_exact(&State::default()).unwrap();
        let barrier = std::sync::Barrier::new(8);
        thread::scope(|scope| {
            for writer in 0..8 {
                let store = &store;
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    for revision in 1..=16 {
                        let value = writer.to_string().repeat(64 * 1024);
                        store
                            .save_exact(&State {
                                revision,
                                value,
                                ..State::default()
                            })
                            .unwrap();
                        // Another writer may have won, but every observed JSON
                        // document must be complete and internally consistent.
                        let saved = store.load().unwrap();
                        assert_eq!(saved.value.len(), 64 * 1024);
                        assert!(
                            saved
                                .value
                                .bytes()
                                .all(|byte| byte == saved.value.as_bytes()[0])
                        );
                    }
                });
            }
        });
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(store.path()).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        // Failed replacement also cleans up the exclusively owned temp file.
        let blocked = dir.path().join("directory");
        fs::create_dir(&blocked).unwrap();
        assert!(CacheStore::new(blocked).save(&State::default()).is_err());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    #[test]
    fn concurrent_shared_writers_persist_latest_revision_without_blocking_readers() {
        let dir = tempfile::tempdir().unwrap();
        let store = CacheStore::new(dir.path().join("state.json"));
        let shared = SharedSnapshot::new(State::default(), store.clone());
        // Hold disk commits back while two independent state writers advance.
        // Readers must remain usable, and delayed commits must use the winner.
        let commit_guard = shared.persisted_revision.lock().unwrap();
        thread::scope(|scope| {
            scope.spawn(|| shared.update(|state| state.value = "first".into()));
            scope.spawn(|| {
                shared.replace_payload(State::default(), |state, current| {
                    state.value.clone_from(&current.value);
                });
            });
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while shared.snapshot().revision < 2 {
                assert!(
                    std::time::Instant::now() < deadline,
                    "read/state lock blocked by persistence"
                );
                thread::yield_now();
            }
            drop(commit_guard);
        });
        assert_eq!(store.load().unwrap().revision, shared.snapshot().revision);
        assert_eq!(store.load().unwrap().value, shared.snapshot().value);
        thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..16 {
                        shared.update(|state| state.value.push('x'));
                    }
                });
            }
        });
        assert_eq!(store.load().unwrap().revision, 130);
        assert_eq!(store.load().unwrap().value, shared.snapshot().value);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn unix_socket_is_owner_only_and_serves_same_protocol() {
        use std::os::unix::fs::PermissionsExt;
        use std::os::unix::net::UnixStream;
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("daemon.sock");
        let store = CacheStore::new(dir.path().join("state.json"));
        let shared = Arc::new(SharedSnapshot::new(State::default(), store));
        let token = "u".repeat(64);
        let mut options = ServerOptions::new(shared, token.clone());
        options.bind = None;
        options.unix_socket = Some(socket.clone());
        let _handle = start_server(options).unwrap();
        assert_eq!(
            fs::metadata(&socket).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let mut stream = UnixStream::connect(socket).unwrap();
        write!(
            stream,
            "GET /snapshot HTTP/1.1\r\nAuthorization: Bearer {token}\r\n\r\n"
        )
        .unwrap();
        stream.shutdown(std::net::Shutdown::Write).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        assert!(response.starts_with("HTTP/1.1 200"));
    }

    struct Fragmented {
        input: std::io::Cursor<Vec<u8>>,
        output: Vec<u8>,
        fragment: usize,
    }
    impl Fragmented {
        fn new(input: Vec<u8>, fragment: usize) -> Self {
            Self {
                input: std::io::Cursor::new(input),
                output: Vec::new(),
                fragment,
            }
        }
    }
    impl Read for Fragmented {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            let amount = buffer.len().min(self.fragment);
            self.input.read(&mut buffer[..amount])
        }
    }
    impl Write for Fragmented {
        fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
            self.output.extend_from_slice(buffer);
            Ok(buffer.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn header_and_body_boundaries_are_independent_and_fragment_safe() {
        let body = "UTF-8: 😀 é".repeat(4096).into_bytes();
        let header = format!(
            "POST /command HTTP/1.1\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        let limits = HttpLimits {
            max_header_bytes: header.len(),
            max_body_bytes: body.len(),
        };
        let input = [header.as_bytes(), &body].concat();
        for fragment in [1, 2, 3, 1024, 65536] {
            let mut stream = Fragmented::new(input.clone(), fragment);
            let (mut request, length) = read_http_headers(&mut stream, limits).unwrap();
            read_http_body(&mut stream, &mut request.body, length).unwrap();
            assert_eq!(request.body, body);
        }
        let mut stream = std::io::Cursor::new(&input);
        let error = read_http_headers(
            &mut stream,
            HttpLimits {
                max_header_bytes: header.len() - 1,
                ..limits
            },
        )
        .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<RequestLimit>(),
            Some(RequestLimit::Headers)
        ));
        let mut stream = std::io::Cursor::new(&input);
        let error = read_http_headers(
            &mut stream,
            HttpLimits {
                max_body_bytes: body.len() - 1,
                ..limits
            },
        )
        .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<RequestLimit>(),
            Some(RequestLimit::Body)
        ));
        assert_eq!(stream.position(), u64::try_from(header.len()).unwrap());
    }

    #[test]
    fn limit_and_framing_rejections_never_invoke_commands() {
        let dir = tempfile::tempdir().unwrap();
        let shared = Arc::new(SharedSnapshot::new(
            State::default(),
            CacheStore::new(dir.path().join("state.json")),
        ));
        let token = "a".repeat(64);
        let mut options = ServerOptions::new(shared, token.clone());
        options.http_limits = HttpLimits {
            max_header_bytes: 256,
            max_body_bytes: 32,
        };
        options.command_handler = Some(Arc::new(|_, _| panic!("rejected request invoked command")));
        let requests = [
            (
                format!(
                    "POST /command HTTP/1.1\r\nAuthorization: Bearer {token}\r\nContent-Length: 33\r\n\r\n"
                ),
                "413",
            ),
            (
                format!(
                    "GET /health HTTP/1.1\r\nX-Oversized: {}\r\n\r\n",
                    "x".repeat(256)
                ),
                "431",
            ),
            (
                "POST /command HTTP/1.1\r\nContent-Length: 1\r\ncontent-length: 1\r\n\r\nx".into(),
                "400",
            ),
            (
                "POST /command HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n".into(),
                "400",
            ),
            (
                "POST /command HTTP/1.1\r\nContent-Length: +1\r\n\r\nx".into(),
                "400",
            ),
            // No body follows these valid headers: authentication must reject
            // immediately, rather than trying to read the announced payload.
            (
                "POST /command HTTP/1.1\r\nContent-Length: 32\r\n\r\n".into(),
                "401",
            ),
        ];
        for (request, status) in requests {
            let mut stream = Fragmented::new(request.into_bytes(), 1);
            serve_connection(&mut stream, &options, &AtomicBool::new(false)).unwrap();
            let response = String::from_utf8(stream.output).unwrap();
            assert!(
                response.starts_with(&format!("HTTP/1.1 {status}")),
                "{response}"
            );
            assert!(!response.contains(&token));
        }
    }

    #[test]
    fn oversized_body_is_rejected_over_http_without_reading_it() {
        let dir = tempfile::tempdir().unwrap();
        let shared = Arc::new(SharedSnapshot::new(
            State::default(),
            CacheStore::new(dir.path().join("state.json")),
        ));
        let mut options = ServerOptions::new(shared, "x".repeat(64));
        options.http_limits.max_body_bytes = 8;
        options.command_handler = Some(Arc::new(|_, _| panic!("oversized command was invoked")));
        let handle = start_server(options).unwrap();
        let mut stream = TcpStream::connect(handle.http_address.unwrap()).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        // Do not send a body or half-close the socket. A 413 must arrive from
        // the header alone instead of waiting for payload bytes.
        stream
            .write_all(b"POST /command HTTP/1.1\r\nContent-Length: 9\r\n\r\n")
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        assert!(response.starts_with("HTTP/1.1 413"));
    }

    fn large_command_options(dir: &std::path::Path) -> ServerOptions<State> {
        let shared = Arc::new(SharedSnapshot::new(
            State::default(),
            CacheStore::new(dir.join("state.json")),
        ));
        let mut options = ServerOptions::new(shared, "c".repeat(64));
        options.command_handler = Some(Arc::new(|_, input| {
            Ok(serde_json::json!({"bytes": input.as_str().unwrap().len()}))
        }));
        options
    }

    #[test]
    fn json_commands_larger_than_16k_and_configured_above_1m_succeed() {
        for size in [32 * 1024, 1024 * 1024 + 1] {
            let dir = tempfile::tempdir().unwrap();
            let mut options = large_command_options(dir.path());
            if size > 1024 * 1024 {
                options.http_limits.max_body_bytes = 2 * 1024 * 1024;
            }
            let token_path = dir.path().join("token");
            let token = crate::load_or_create_token(&token_path).unwrap();
            options.token = token;
            let handle = start_server(options).unwrap();
            let reply: serde_json::Value = crate::post_json(
                &format!("http://{}", handle.http_address.unwrap()),
                &token_path,
                "/command",
                &CommandRequest {
                    operation: "size".into(),
                    input: serde_json::Value::String("x".repeat(size)),
                },
            )
            .unwrap();
            assert_eq!(reply["bytes"], size);
        }
    }

    #[cfg(unix)]
    #[test]
    fn large_json_commands_use_the_same_limits_over_unix() {
        let dir = tempfile::tempdir().unwrap();
        let mut options = large_command_options(dir.path());
        let socket = dir.path().join("large.sock");
        options.bind = None;
        options.unix_socket = Some(socket.clone());
        let token_path = dir.path().join("token");
        options.token = crate::load_or_create_token(&token_path).unwrap();
        let _handle = start_server(options).unwrap();
        let size = 32 * 1024;
        let reply: serde_json::Value = crate::post_json(
            &format!("unix://{}", socket.display()),
            &token_path,
            "/command",
            &CommandRequest {
                operation: "size".into(),
                input: serde_json::Value::String("u".repeat(size)),
            },
        )
        .unwrap();
        assert_eq!(reply["bytes"], size);
    }

    /// Discover a routable non-loopback IPv4 for this host without sending any
    /// packets (a connected UDP socket only consults the routing table).
    /// Returns `None` on hosts with no such address so the positive-path tests
    /// skip cleanly instead of flaking.
    fn discover_nonloopback_ipv4() -> Option<IpAddr> {
        let sock = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
        sock.connect("8.8.8.8:80").ok()?;
        let ip = sock.local_addr().ok()?.ip();
        if ip.is_loopback() || ip.is_unspecified() {
            None
        } else {
            Some(ip)
        }
    }

    /// Claim then release an ephemeral port so a concrete (non-zero) port is
    /// available for the dual-bind positive tests (the loopback alias is only
    /// added for a concrete port).
    fn free_port() -> u16 {
        TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    #[test]
    fn default_loopback_alias_only_for_specific_nonloopback() {
        // Loopback / wildcard already cover 127.0.0.1, so no extra alias.
        assert_eq!(
            default_loopback_alias("127.0.0.1:7634".parse().unwrap()),
            None
        );
        assert_eq!(
            default_loopback_alias("0.0.0.0:7634".parse().unwrap()),
            None
        );
        assert_eq!(default_loopback_alias("[::1]:7634".parse().unwrap()), None);
        assert_eq!(default_loopback_alias("[::]:7634".parse().unwrap()), None);
        // An ephemeral (0) port cannot be matched by a fixed alias.
        assert_eq!(
            default_loopback_alias("100.103.121.27:0".parse().unwrap()),
            None
        );
        // A specific non-loopback address gets a same-port loopback alias.
        assert_eq!(
            default_loopback_alias("100.103.121.27:7634".parse().unwrap()),
            Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7634))
        );
        assert_eq!(
            default_loopback_alias("[fd7a:1::2]:7634".parse().unwrap()),
            Some(SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 7634))
        );
    }

    #[test]
    fn loopback_primary_bind_has_no_extra_alias() {
        let dir = tempfile::tempdir().unwrap();
        let store = CacheStore::new(dir.path().join("state.json"));
        let shared = Arc::new(SharedSnapshot::new(State::default(), store));
        let token = "x".repeat(64);
        let mut options = ServerOptions::new(Arc::clone(&shared), token);
        options.bind = Some("127.0.0.1:0".into());
        let handle = start_server(options).unwrap();
        assert!(handle.http_address.is_some());
        assert!(handle.loopback_address.is_none());
    }

    #[test]
    fn listeners_wait_for_clients_and_close_when_the_server_stops() {
        let dir = tempfile::tempdir().unwrap();
        let store = CacheStore::new(dir.path().join("state.json"));
        let shared = Arc::new(SharedSnapshot::new(State::default(), store));
        let mut options = ServerOptions::new(Arc::clone(&shared), "x".repeat(64));
        options.bind = Some("127.0.0.1:0".into());
        #[cfg(unix)]
        {
            options.unix_socket = Some(dir.path().join("daemon.sock"));
        }
        let handle = start_server(options).unwrap();
        let address = handle.http_address.unwrap();
        // However long the listener has been idle, a client is answered.
        thread::sleep(Duration::from_millis(150));
        for _ in 0..3 {
            let mut stream = std::net::TcpStream::connect(address).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            stream
                .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .unwrap();
            let mut reply = [0_u8; 9];
            stream.read_exact(&mut reply).unwrap();
            assert_eq!(&reply, b"HTTP/1.1 ");
        }
        // Stopping wakes the accept loops, and they close their listeners.
        handle.stop();
        let deadline = Instant::now() + Duration::from_secs(5);
        while std::net::TcpStream::connect(address).is_ok() {
            assert!(
                Instant::now() < deadline,
                "the listener outlived the server"
            );
            thread::sleep(Duration::from_millis(5));
        }
        #[cfg(unix)]
        while std::os::unix::net::UnixStream::connect(dir.path().join("daemon.sock")).is_ok() {
            assert!(Instant::now() < deadline, "the socket outlived the server");
            thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn nonloopback_bind_also_serves_loopback_by_default() {
        let Some(ip) = discover_nonloopback_ipv4() else {
            return;
        };
        let port = free_port();
        let dir = tempfile::tempdir().unwrap();
        let store = CacheStore::new(dir.path().join("state.json"));
        let shared = Arc::new(SharedSnapshot::new(
            State {
                value: "hi".into(),
                ..State::default()
            },
            store,
        ));
        let token = "x".repeat(64);
        let mut options = ServerOptions::new(Arc::clone(&shared), token.clone());
        options.bind = Some(format!("{ip}:{port}"));
        let Ok(handle) = start_server(options) else {
            return; // Host advertised an IP it will not let us bind; skip.
        };
        // Primary bound the explicit non-loopback address ...
        assert_eq!(handle.http_address.map(|a| a.port()), Some(port));
        assert!(!handle.http_address.unwrap().ip().is_loopback());
        // ... and the automatic loopback alias serves the SAME port.
        let loop_addr = handle.loopback_address.expect("loopback alias bound");
        assert!(loop_addr.ip().is_loopback());
        assert_eq!(loop_addr.port(), port);
        // Both endpoints actually serve the authenticated snapshot.
        // Some hosts advertise a non-loopback source address that their local
        // firewall will not hairpin back into. Skip only that primary-endpoint
        // assertion when the host rejects its own address; the loopback alias
        // remains deterministic and must always serve.
        if let Ok(response) = try_raw_http(
            handle.http_address.unwrap(),
            Some(&token),
            "GET",
            "/snapshot",
        ) {
            assert!(response.contains("hi"));
        }
        assert!(raw_http(loop_addr, Some(&token), "GET", "/snapshot").contains("hi"));
    }

    #[test]
    fn disable_default_loopback_skips_the_alias() {
        let Some(ip) = discover_nonloopback_ipv4() else {
            return;
        };
        let port = free_port();
        let dir = tempfile::tempdir().unwrap();
        let store = CacheStore::new(dir.path().join("state.json"));
        let shared = Arc::new(SharedSnapshot::new(State::default(), store));
        let token = "x".repeat(64);
        let mut options = ServerOptions::new(Arc::clone(&shared), token);
        options.bind = Some(format!("{ip}:{port}"));
        options.disable_default_loopback = true;
        let Ok(handle) = start_server(options) else {
            return;
        };
        assert!(handle.http_address.is_some());
        assert!(handle.loopback_address.is_none());
    }
}
