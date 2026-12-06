//! The DNS configuration a process's `direct` networks share, which
//! follows the system's while they run (design 0007, "The resolver
//! contract"; freedom-core #616).
//!
//! A laptop that moves to another network gets other resolvers, and the
//! first network's are often unreachable from the second. A configuration
//! read once, when the process starts, would keep asking them until it
//! restarts. So a [`SharedDns`] built over a reader (the system's,
//! [`SharedDns::system`]) reads the configuration again while lookups use
//! it:
//!
//! - **On demand, at most every [`Timing::interval`]** (30 s): a lookup
//!   that starts once that long has passed since the last read starts a
//!   read, and waits for it, at most [`READ_WAIT`], before it takes its
//!   configuration. No lookup, no read: a process with no `direct`
//!   instance at work reads nothing.
//! - **After a lookup that reached no server:** a lookup that heard no
//!   response from any server ([`Watch`]) starts a read at once, at most
//!   one every [`Timing::failure_gap`] (5 s), and only if the configuration
//!   it used is still the current one:
//!   - one that failed because every server it asked failed to connect or
//!     timed out ([`unreachable`]);
//!   - or one its caller dropped once it had run [`Timing::silence`] (3 s)
//!     or longer. A caller's own deadline often ends a lookup before
//!     hickory's do (5 s a try, and two more tries, by default): the
//!     delegated routing request's 10 s, for one (freedom-core #629).
//!
//!   A response of any kind, from any of the resolver's servers while the
//!   lookup ran, an NXDOMAIN or a SERVFAIL included, means the network
//!   reaches them: no read. Hickory's timeouts stay as they are, so a slow
//!   resolver that answers still answers. That lookup has ended already;
//!   the next one waits for the read.
//!
//! It has no thread of its own: a read runs on the lookup's runtime's
//! blocking pool. **Reads run one at a time,** a host's
//! [`SharedDns::refresh`] included: each reads and takes its configuration
//! before the next reads, so the configuration taken last is the one the
//! system had last.
//!
//! **What a read changes:**
//! - **Its nameservers differ** (their addresses, zones, ports and
//!   protocols), or the options read with them that change how they are
//!   asked (`timeout`, `attempts`, `edns0`): it replaces the current
//!   configuration. The generation goes up by one, and the observer hears
//!   [`DnsEvent::Changed`], with the count of servers and no address; the
//!   log says the same.
//! - **It gives nothing to take:** the system's configuration couldn't be
//!   read or parsed, or named no nameserver (what would be the fallback's
//!   reason at the start). The current configuration is kept (the log
//!   names the reason's kind, [`DnsFallback::kind`], never its text, which
//!   can quote a nameserver), and the
//!   observer hears [`DnsEvent::Kept`] once, until a read gives one again
//!   or fails for another reason; never for the reason the first read
//!   failed for, which the host reports. On Linux, that is a confined process
//!   whose `/etc/resolv.conf` was replaced by a rename (freedom-core design
//!   0010).
//! - **Otherwise** nothing changes.
//!
//! **A lookup under way finishes on the configuration it started with,**
//! and the next one takes the new. Each user of a [`SharedDns`] (a
//! network's gate resolver, each transport's DNS layer) keeps a resolver of
//! its own over it, and so its own cache, as before, built again when the
//! generation changes ([`FollowingResolver`]).

use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use hickory_resolver::net::NetError;
use parking_lot::Mutex;
use tokio::sync::watch;

use super::{
    DnsConfig, DnsFallback, DnsResolver, DnsSource, Heard, LookupError, LookupFuture, NameLookup,
};

/// How long since the last read before a lookup reads the system's
/// configuration again: [`Timing`]'s default.
pub const REREAD_INTERVAL: Duration = Duration::from_secs(30);

/// The shortest time between two reads that lookup failures start:
/// [`Timing`]'s default.
pub const FAILURE_REREAD_GAP: Duration = Duration::from_secs(5);

/// The longest a lookup waits for a read under way, before it goes on with
/// the configuration it has. A read takes a file's contents, or on Windows
/// the adapters' list: far less.
pub const READ_WAIT: Duration = Duration::from_secs(1);

/// How long a lookup its caller drops must have run, its servers silent,
/// to count as one that reached no server: [`Timing`]'s default. Below the
/// delegated routing request's 10 s, so its lookups count; long enough
/// that a caller that gives up at once doesn't.
pub const SILENCE: Duration = Duration::from_secs(3);

/// When a [`SharedDns`] that follows a reader reads again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Timing {
    /// A lookup that starts this long after the last read reads first.
    pub interval: Duration,
    /// The shortest time between two reads that lookup failures start.
    pub failure_gap: Duration,
    /// A lookup dropped after this long, having heard no server, counts
    /// as one that reached no server.
    pub silence: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            interval: REREAD_INTERVAL,
            failure_gap: FAILURE_REREAD_GAP,
            silence: SILENCE,
        }
    }
}

/// What a [`SharedDns`]'s observer hears.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DnsEvent {
    /// A read's configuration replaced the current one: how many
    /// nameservers it names, and its generation.
    Changed { servers: usize, generation: u64 },
    /// A read gave no configuration to take, for this reason: the current
    /// one is kept. Heard once while reads keep failing for it.
    Kept(DnsFallback),
}

/// What a read did ([`SharedDns::refresh`]).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Refresh {
    /// The configuration is fixed: nothing was read.
    Fixed,
    /// The same configuration as the current one.
    Unchanged,
    /// It replaced the current one.
    Changed { servers: usize, generation: u64 },
    /// No configuration to take, for this reason: the current one is kept.
    Kept(DnsFallback),
}

/// A reader of the system's configuration, or a test's.
type Reader = Box<dyn Fn() -> DnsConfig + Send + Sync>;
/// What hears a [`DnsEvent`].
type Observer = Box<dyn Fn(&DnsEvent) + Send + Sync>;

/// The DNS configuration a process's `direct` networks share (see the
/// module's documentation): fixed, or following a reader, the system's
/// ([`SharedDns::system`]). Clones share it.
#[derive(Clone)]
pub struct SharedDns {
    inner: Arc<Shared>,
}

struct Shared {
    /// `None` for a fixed configuration.
    reader: Option<Reader>,
    observer: Observer,
    timing: Timing,
    /// Held by a read from before it reads until it has taken what it read:
    /// reads run one at a time. Never taken under `state`'s lock.
    one_read: Mutex<()>,
    state: Mutex<State>,
    /// Bumped as each read a lookup started ends, for the lookups that wait
    /// for it.
    reads: watch::Sender<u64>,
}

struct State {
    current: Arc<DnsConfig>,
    /// How many times the configuration changed since the first read.
    generation: u64,
    /// When it last changed.
    changed_at: Option<SystemTime>,
    /// When the last read ended (the first, at the start).
    last_read: Instant,
    /// When lookup failures last started a read.
    last_failure_read: Option<Instant>,
    /// A read a lookup started is under way, or waits for its turn.
    reading: bool,
    /// Why the reads since the last one that gave a configuration gave
    /// none: [`DnsEvent::Kept`] was heard for it.
    kept: Option<DnsFallback>,
}

impl fmt::Debug for SharedDns {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.inner.state.lock();
        f.debug_struct("SharedDns")
            .field("follows", &self.inner.reader.is_some())
            .field("source", state.current.source())
            .field("generation", &state.generation)
            .finish()
    }
}

impl SharedDns {
    /// The system's configuration ([`DnsConfig::system`]), read now, and
    /// read again as the module's documentation says, with the default
    /// [`Timing`]; no observer. Its first read's source is what a host
    /// reports ([`SharedDns::current`]).
    pub fn system() -> Self {
        Self::following(DnsConfig::system, Timing::default(), |_: &DnsEvent| {})
    }

    /// `config`, which never changes: a host's own, or a test's fixture
    /// server.
    pub fn fixed(config: DnsConfig) -> Self {
        Self::build(None, config, Timing::default(), Box::new(|_: &DnsEvent| {}))
    }

    /// The configuration `reader` gives, read now, and read again under
    /// `timing`; `observer` hears each change and each configuration kept,
    /// in the order the reads ran. The host's reader is
    /// [`DnsConfig::system`]; a test's gives what it is told. The observer
    /// runs while its read still holds the turn of reads: it may ask for the
    /// configuration ([`SharedDns::current`], [`SharedDns::generation`]),
    /// but must never [`SharedDns::refresh`] it.
    pub fn following(
        reader: impl Fn() -> DnsConfig + Send + Sync + 'static,
        timing: Timing,
        observer: impl Fn(&DnsEvent) + Send + Sync + 'static,
    ) -> Self {
        let first = reader();
        Self::build(Some(Box::new(reader)), first, timing, Box::new(observer))
    }

    fn build(reader: Option<Reader>, first: DnsConfig, timing: Timing, observer: Observer) -> Self {
        let (reads, _) = watch::channel(0);
        // A first read with nothing to take is the fallback, which the host
        // reports at the start: later reads failing for its reason aren't
        // heard again.
        let kept = unusable(&first);
        Self {
            inner: Arc::new(Shared {
                reader,
                observer,
                timing,
                one_read: Mutex::new(()),
                state: Mutex::new(State {
                    current: Arc::new(first),
                    generation: 0,
                    changed_at: None,
                    last_read: Instant::now(),
                    last_failure_read: None,
                    reading: false,
                    kept,
                }),
                reads,
            }),
        }
    }

    /// The configuration now.
    pub fn current(&self) -> DnsConfig {
        (*self.inner.state.lock().current).clone()
    }

    /// How many times the configuration changed since the first read: 0
    /// until it does.
    pub fn generation(&self) -> u64 {
        self.inner.state.lock().generation
    }

    /// When the configuration last changed: `None` until it does.
    pub fn changed_at(&self) -> Option<SystemTime> {
        self.inner.state.lock().changed_at
    }

    /// Whether it follows a reader, rather than being fixed.
    pub fn follows(&self) -> bool {
        self.inner.reader.is_some()
    }

    /// Reads the configuration on this thread, once any read under way has
    /// ended, and takes it as a lookup's read would: for a host that knows
    /// the network changed, and for tests. It blocks for both.
    pub fn refresh(&self) -> Refresh {
        self.inner.read()
    }

    /// The configuration now, shared, and its generation.
    pub(crate) fn snapshot(&self) -> (Arc<DnsConfig>, u64) {
        let state = self.inner.state.lock();
        (state.current.clone(), state.generation)
    }

    /// Before a lookup takes its configuration: starts a read if one is
    /// due ([`Timing::interval`]), and waits for a read under way, at most
    /// [`READ_WAIT`].
    pub(crate) async fn settle(&self) {
        if self.inner.reader.is_none() {
            return;
        }
        let (read, mut waiting) = {
            let mut state = self.inner.state.lock();
            let now = Instant::now();
            let read = (!state.reading
                && now.saturating_duration_since(state.last_read) >= self.inner.timing.interval)
                .then(|| Shared::start(&self.inner, &mut state, false, now));
            let waiting = state.reading.then(|| self.inner.reads.subscribe());
            (read, waiting)
        };
        if let Some(read) = read {
            read.run();
        }
        if let Some(reads) = &mut waiting {
            let _ = tokio::time::timeout(READ_WAIT, reads.changed()).await;
        }
    }

    /// A lookup over generation `generation`'s configuration failed with
    /// `err`, having heard no response ([`Watch`]): if that error is one
    /// that reached no server ([`unreachable`]), as
    /// [`SharedDns::reached_no_server`].
    pub(crate) fn lookup_failed(&self, generation: u64, err: &NetError) {
        if unreachable(err) {
            self.reached_no_server(generation);
        }
    }

    /// A lookup over generation `generation`'s configuration reached no
    /// server: if that configuration is still the current one, no read is
    /// under way, and the last read failures started is
    /// [`Timing::failure_gap`] old, starts a read. The lookup doesn't wait
    /// for it.
    pub(crate) fn reached_no_server(&self, generation: u64) {
        if self.inner.reader.is_none() {
            return;
        }
        let read = {
            let mut state = self.inner.state.lock();
            let now = Instant::now();
            let recent = state.last_failure_read.is_some_and(|last| {
                now.saturating_duration_since(last) < self.inner.timing.failure_gap
            });
            if state.reading || state.generation != generation || recent {
                return;
            }
            Shared::start(&self.inner, &mut state, true, now)
        };
        read.run();
    }

    /// The gate's resolver's lookups over this configuration: each takes
    /// the configuration current when it starts ([`FollowingResolver`]).
    /// Every lookup fails, with why, if no resolver can be built over it.
    pub(crate) fn lookup(&self) -> Arc<dyn NameLookup> {
        match FollowingResolver::new(self) {
            Ok(resolver) => Arc::new(FollowingLookup(resolver)),
            Err(err) => Arc::new(super::Unbuilt(err.to_string())),
        }
    }
}

impl Shared {
    /// Marks a read started, under the state's lock: the read runs once
    /// the lock is released ([`Read::run`]).
    fn start(shared: &Arc<Self>, state: &mut State, failure: bool, now: Instant) -> Read {
        state.reading = true;
        if failure {
            state.last_failure_read = Some(now);
        }
        Read(Reading(shared.clone()))
    }

    /// One read, in its turn: once any read under way has ended, reads the
    /// configuration and takes it ([`Shared::apply`]) before the next read
    /// begins.
    fn read(&self) -> Refresh {
        let Some(reader) = &self.reader else {
            return Refresh::Fixed;
        };
        let _turn = self.one_read.lock();
        let read = reader();
        self.apply(read)
    }

    /// Takes `read`, as the module's documentation says, and tells the
    /// observer what changed. Its read holds the turn of reads.
    fn apply(&self, read: DnsConfig) -> Refresh {
        let (refresh, event) = {
            let mut state = self.state.lock();
            state.last_read = Instant::now();
            match unusable(&read) {
                Some(why) => {
                    let event =
                        (state.kept.as_ref() != Some(&why)).then(|| DnsEvent::Kept(why.clone()));
                    state.kept = Some(why.clone());
                    (Refresh::Kept(why), event)
                }
                None => {
                    state.kept = None;
                    if state.current.same_as(&read) {
                        (Refresh::Unchanged, None)
                    } else {
                        let servers = read.config().name_servers().len();
                        state.current = Arc::new(read);
                        state.generation += 1;
                        state.changed_at = Some(SystemTime::now());
                        let generation = state.generation;
                        (
                            Refresh::Changed {
                                servers,
                                generation,
                            },
                            Some(DnsEvent::Changed {
                                servers,
                                generation,
                            }),
                        )
                    }
                }
            }
        };
        match &event {
            Some(DnsEvent::Changed {
                servers,
                generation,
            }) => tracing::info!(servers, generation, "the DNS configuration changed"),
            // The reason's kind alone: an unparseable file's reason can
            // quote a nameserver and its zone. The observer gets it whole.
            Some(DnsEvent::Kept(why)) => {
                tracing::info!(reason = why.kind(), "the DNS configuration is kept")
            }
            None => {}
        }
        if let Some(event) = &event {
            (self.observer)(event);
        }
        refresh
    }
}

/// Why `read` can't replace a configuration: the fallback's reason, or no
/// nameserver (Windows's reader gives the system's configuration with none
/// while no adapter is up). `None` for one that can.
fn unusable(read: &DnsConfig) -> Option<DnsFallback> {
    match read.source() {
        DnsSource::Fallback(why) => Some(why.clone()),
        _ if read.config().name_servers().is_empty() => Some(DnsFallback::Unparseable(
            "no nameservers found in config".to_string(),
        )),
        _ => None,
    }
}

/// Whether a lookup that failed with `err` reached no server. Hickory's
/// pool fails so (an I/O error, no connection to give, or a timeout) only
/// when every server it tried failed so, or its deadline passed: an answer
/// from any server, a refusal or an NXDOMAIN, is another error.
pub(crate) fn unreachable(err: &NetError) -> bool {
    matches!(
        err,
        NetError::Io(_) | NetError::NoConnections | NetError::Timeout
    )
}

/// A read a lookup started, to run once the state's lock is released.
struct Read(Reading);

impl Read {
    /// Runs the read, in its turn ([`Shared::read`]), on the current
    /// runtime's blocking pool, or on this thread outside any runtime. A
    /// read dropped before it runs (its runtime shutting down) still ends,
    /// through its guard.
    fn run(self) {
        let read = move || {
            let Read(guard) = self;
            guard.0.read();
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => drop(runtime.spawn_blocking(read)),
            Err(_) => read(),
        }
    }
}

/// A read under way: dropped as it ends, however it ends, it lets the next
/// read start and wakes the lookups that wait for it.
struct Reading(Arc<Shared>);

impl Drop for Reading {
    fn drop(&mut self) {
        self.0.state.lock().reading = false;
        self.0
            .reads
            .send_modify(|ended| *ended = ended.wrapping_add(1));
    }
}

/// A resolver over a [`SharedDns`]'s configuration, or one fixed resolver:
/// each lookup (or each dial's lookups, together) takes the configuration
/// current when it starts ([`FollowingResolver::pick`]). Its resolver over
/// a configuration, and so its cache, is kept until the configuration
/// changes. Clones share it.
#[derive(Clone)]
pub(crate) struct FollowingResolver(Arc<Follow>);

enum Follow {
    Fixed(DnsResolver),
    Shared { dns: SharedDns, built: Mutex<Built> },
}

/// The resolver built over one generation's configuration, and the count
/// of the responses its connections receive.
struct Built {
    generation: u64,
    resolver: Result<(DnsResolver, Heard), String>,
}

impl fmt::Debug for FollowingResolver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &*self.0 {
            Follow::Fixed(_) => f.write_str("FollowingResolver::Fixed"),
            Follow::Shared { dns, .. } => f
                .debug_tuple("FollowingResolver::Shared")
                .field(dns)
                .finish(),
        }
    }
}

/// The resolver one lookup, or one dial's lookups, use, and the
/// configuration's generation, to tell its [`SharedDns`] when one reached
/// no server ([`Picked::watch`]).
pub(crate) struct Picked {
    pub(crate) resolver: DnsResolver,
    from: Option<Following>,
}

/// What a [`Picked`] resolver over a [`SharedDns`] tells it.
#[derive(Clone)]
struct Following {
    dns: SharedDns,
    generation: u64,
    heard: Heard,
}

impl Picked {
    /// Watches one lookup through [`Picked::resolver`], which starts now:
    /// [`Watch::ended`] once it ends, or dropped with it.
    pub(crate) fn watch(&self) -> Watch {
        Watch(self.from.clone().map(|from| Watched {
            before: from.heard.count(),
            started: Instant::now(),
            from,
        }))
    }
}

/// One lookup through a [`Picked`] resolver over a [`SharedDns`], watched
/// for whether it reached a server (see the module's documentation): if it
/// heard no response, from any of the resolver's servers, while it ran,
/// and it either failed for that ([`unreachable`]) or was dropped once it
/// had run [`Timing::silence`] or longer, it tells its configuration
/// ([`SharedDns::reached_no_server`]).
///
/// What a lookup heard is the resolver's count of responses
/// ([`Heard`]), as it was when the lookup started and as it is when it
/// ends: hickory shares connections, and a query in flight, among the
/// lookups that want it, and tells a dropped lookup nothing.
pub(crate) struct Watch(Option<Watched>);

struct Watched {
    from: Following,
    before: u64,
    started: Instant,
}

impl Watched {
    /// No response came while the lookup ran.
    fn silent(&self) -> bool {
        self.from.heard.count() == self.before
    }

    fn reached_no_server(self) {
        self.from.dns.reached_no_server(self.from.generation);
    }
}

impl Watch {
    /// The lookup ended with `result`.
    pub(crate) fn ended<T>(mut self, result: &Result<T, NetError>) {
        let Some(watched) = self.0.take() else {
            return;
        };
        if let Err(err) = result {
            if watched.silent() {
                watched.from.dns.lookup_failed(watched.from.generation, err);
            }
        }
    }
}

impl Drop for Watch {
    /// The lookup was dropped before it ended: its caller gave up on it.
    fn drop(&mut self) {
        let Some(watched) = self.0.take() else {
            return;
        };
        let silence = watched.from.dns.inner.timing.silence;
        if watched.started.elapsed() >= silence && watched.silent() {
            watched.reached_no_server();
        }
    }
}

impl FollowingResolver {
    /// `resolver`, always.
    pub(crate) fn fixed(resolver: DnsResolver) -> Self {
        Self(Arc::new(Follow::Fixed(resolver)))
    }

    /// Over `dns`, its resolver built now over the current configuration:
    /// an error if none can be (hickory's builder fails only for TLS, which
    /// this crate builds without).
    pub(crate) fn new(dns: &SharedDns) -> Result<Self, NetError> {
        let (config, generation) = dns.snapshot();
        let resolver = config.heard_resolver()?;
        Ok(Self(Arc::new(Follow::Shared {
            dns: dns.clone(),
            built: Mutex::new(Built {
                generation,
                resolver: Ok(resolver),
            }),
        })))
    }

    /// The resolver a lookup starting now uses: over the configuration
    /// current once a due read is taken ([`SharedDns::settle`]), built
    /// again if it changed since the last lookup.
    pub(crate) async fn pick(&self) -> Result<Picked, NetError> {
        let (dns, built) = match &*self.0 {
            Follow::Fixed(resolver) => {
                return Ok(Picked {
                    resolver: resolver.clone(),
                    from: None,
                })
            }
            Follow::Shared { dns, built } => (dns, built),
        };
        dns.settle().await;
        let (config, generation) = dns.snapshot();
        let resolver = {
            let mut built = built.lock();
            if built.generation == generation {
                built.resolver.clone()
            } else {
                let fresh = config.heard_resolver().map_err(|err| err.to_string());
                // A lookup that raced a later change keeps its own.
                if generation > built.generation {
                    *built = Built {
                        generation,
                        resolver: fresh.clone(),
                    };
                }
                fresh
            }
        };
        resolver
            .map_err(NetError::Msg)
            .map(|(resolver, heard)| Picked {
                resolver,
                from: Some(Following {
                    dns: dns.clone(),
                    generation,
                    heard,
                }),
            })
    }
}

/// The gate's resolver's lookups through a [`FollowingResolver`].
#[derive(Debug)]
struct FollowingLookup(FollowingResolver);

impl NameLookup for FollowingLookup {
    fn lookup(&self, name: &str) -> LookupFuture {
        let resolver = self.0.clone();
        // Looked up exactly as written, an absolute name (see `resolve`'s
        // documentation).
        let name = format!("{name}.");
        Box::pin(async move {
            let picked = resolver
                .pick()
                .await
                .map_err(|err| LookupError(err.to_string()))?;
            let watch = picked.watch();
            let result = picked.resolver.lookup_ip(name).await;
            watch.ended(&result);
            result
                .map(|lookup| lookup.iter().collect())
                .map_err(|err| LookupError(err.to_string()))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hickory_resolver::config::{NameServerConfig, ResolverConfig, ResolverOpts};
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A configuration naming `servers`, as a host gives one.
    fn naming(servers: &[&str]) -> DnsConfig {
        DnsConfig::custom(
            ResolverConfig::from_parts(
                None,
                Vec::new(),
                servers
                    .iter()
                    .map(|ip| NameServerConfig::udp_and_tcp(ip.parse().unwrap()))
                    .collect(),
            ),
            ResolverOpts::default(),
        )
    }

    /// A reader that gives what the test sets, counting its reads, and the
    /// events heard.
    #[derive(Clone)]
    struct Fake {
        next: Arc<Mutex<DnsConfig>>,
        reads: Arc<AtomicUsize>,
        events: Arc<Mutex<Vec<DnsEvent>>>,
    }

    impl Fake {
        fn new(first: DnsConfig) -> Self {
            Self {
                next: Arc::new(Mutex::new(first)),
                reads: Arc::new(AtomicUsize::new(0)),
                events: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn dns(&self, timing: Timing) -> SharedDns {
            let (next, reads, events) =
                (self.next.clone(), self.reads.clone(), self.events.clone());
            SharedDns::following(
                move || {
                    reads.fetch_add(1, Ordering::SeqCst);
                    next.lock().clone()
                },
                timing,
                move |event: &DnsEvent| events.lock().push(event.clone()),
            )
        }

        fn set(&self, config: DnsConfig) {
            *self.next.lock() = config;
        }

        fn reads(&self) -> usize {
            self.reads.load(Ordering::SeqCst)
        }

        fn events(&self) -> Vec<DnsEvent> {
            self.events.lock().clone()
        }
    }

    const NEVER: Duration = Duration::from_secs(3600);

    fn timing(interval: Duration, failure_gap: Duration) -> Timing {
        Timing {
            interval,
            failure_gap,
            silence: SILENCE,
        }
    }

    fn timeout() -> NetError {
        NetError::Timeout
    }

    async fn reads_reach(fake: &Fake, count: usize) -> bool {
        for _ in 0..100 {
            if fake.reads() >= count {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        fake.reads() >= count
    }

    #[test]
    fn a_read_with_other_servers_replaces_the_configuration_and_is_heard_once() {
        let fake = Fake::new(naming(&["192.0.2.1"]));
        let dns = fake.dns(timing(NEVER, NEVER));
        assert_eq!(fake.reads(), 1, "read at the start");
        assert_eq!((dns.generation(), dns.changed_at()), (0, None));
        assert_eq!(dns.refresh(), Refresh::Unchanged);
        fake.set(naming(&["192.0.2.2", "192.0.2.3"]));
        assert_eq!(
            dns.refresh(),
            Refresh::Changed {
                servers: 2,
                generation: 1
            }
        );
        assert_eq!(dns.generation(), 1);
        assert!(dns.changed_at().is_some());
        assert_eq!(
            dns.current().servers(),
            [
                "192.0.2.2:53".parse().unwrap(),
                "192.0.2.3:53".parse().unwrap()
            ]
        );
        assert_eq!(dns.refresh(), Refresh::Unchanged);
        assert_eq!(
            fake.events(),
            [DnsEvent::Changed {
                servers: 2,
                generation: 1
            }]
        );
    }

    /// The nameservers' order, ports and the options that change how they
    /// are asked count; options alone that don't, don't.
    #[test]
    fn what_counts_as_a_change() {
        let base = naming(&["192.0.2.1", "192.0.2.2"]);
        assert!(base.same_as(&naming(&["192.0.2.1", "192.0.2.2"])));
        assert!(!base.same_as(&naming(&["192.0.2.2", "192.0.2.1"])));
        assert!(!base.same_as(&base.clone().with_port(5353)));
        let mut options = base.options().clone();
        options.timeout = Duration::from_secs(1);
        let slower = DnsConfig::custom(base.config().clone(), options);
        assert!(!base.same_as(&slower));
        let mut options = base.options().clone();
        options.cache_size = 1;
        assert!(base.same_as(&DnsConfig::custom(base.config().clone(), options)));
        // The source alone doesn't count.
        let fallback = DnsConfig::fallback(DnsFallback::Unsupported);
        let as_custom = DnsConfig::custom(fallback.config().clone(), fallback.options().clone());
        assert!(fallback.same_as(&as_custom));
        // A link-local server's zone counts.
        let link_local: std::net::Ipv6Addr = "fe80::1".parse().unwrap();
        let zoned = |zone| {
            DnsConfig::absolute(
                vec![NameServerConfig::udp_and_tcp(IpAddr::V6(link_local))],
                vec![(link_local, zone)],
                super::super::compatible_options(),
                DnsSource::System,
            )
        };
        assert!(zoned(2).same_as(&zoned(2)));
        assert!(!zoned(2).same_as(&zoned(3)));
    }

    /// A read that gives nothing to take keeps the configuration, and is
    /// heard once while reads keep failing for its reason.
    #[test]
    fn a_read_with_nothing_to_take_keeps_the_configuration() {
        let fake = Fake::new(naming(&["192.0.2.1"]));
        let dns = fake.dns(timing(NEVER, NEVER));
        let denied = DnsFallback::Unreadable("Permission denied (os error 13)".into());
        fake.set(DnsConfig::fallback(denied.clone()));
        for _ in 0..3 {
            assert_eq!(dns.refresh(), Refresh::Kept(denied.clone()));
        }
        fake.set(naming(&[]));
        let empty = DnsFallback::Unparseable("no nameservers found in config".into());
        assert_eq!(dns.refresh(), Refresh::Kept(empty.clone()));
        assert_eq!(dns.generation(), 0);
        assert_eq!(dns.current().servers(), ["192.0.2.1:53".parse().unwrap()]);
        // Readable again: the same servers change nothing, and a later
        // failure is heard again.
        fake.set(naming(&["192.0.2.1"]));
        assert_eq!(dns.refresh(), Refresh::Unchanged);
        fake.set(DnsConfig::fallback(denied.clone()));
        assert_eq!(dns.refresh(), Refresh::Kept(denied.clone()));
        assert_eq!(
            fake.events(),
            [
                DnsEvent::Kept(denied.clone()),
                DnsEvent::Kept(empty),
                DnsEvent::Kept(denied)
            ]
        );
    }

    /// A first read that was the fallback is the host's to report: later
    /// reads failing for the same reason aren't heard, another reason is.
    #[test]
    fn the_first_reads_reason_is_not_heard_again() {
        let denied = DnsFallback::Unreadable("Permission denied (os error 13)".into());
        let fake = Fake::new(DnsConfig::fallback(denied.clone()));
        let dns = fake.dns(timing(NEVER, NEVER));
        assert_eq!(dns.refresh(), Refresh::Kept(denied.clone()));
        assert!(fake.events().is_empty());
        let missing = DnsFallback::Unreadable("No such file or directory (os error 2)".into());
        fake.set(DnsConfig::fallback(missing.clone()));
        assert_eq!(dns.refresh(), Refresh::Kept(missing.clone()));
        assert_eq!(fake.events(), [DnsEvent::Kept(missing)]);
        // Readable at last: the fallback's servers are replaced.
        fake.set(naming(&["192.0.2.1"]));
        assert!(matches!(
            dns.refresh(),
            Refresh::Changed { generation: 1, .. }
        ));
    }

    #[test]
    fn a_fixed_configuration_is_never_read() {
        let dns = SharedDns::fixed(naming(&["192.0.2.1"]));
        assert!(!dns.follows());
        assert_eq!(dns.refresh(), Refresh::Fixed);
        dns.lookup_failed(0, &timeout());
        assert_eq!(dns.generation(), 0);
    }

    /// Releases a held read when told, or when dropped, so a failed
    /// assertion ends its test rather than leaving the runtime waiting for
    /// the read.
    struct Release(Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>);

    impl Release {
        fn new() -> Self {
            Self(Arc::new((
                std::sync::Mutex::new(false),
                std::sync::Condvar::new(),
            )))
        }

        fn now(&self) {
            let (lock, ready) = &*self.0;
            *lock.lock().unwrap() = true;
            ready.notify_all();
        }

        /// Blocks this thread until released.
        fn wait(gate: &(std::sync::Mutex<bool>, std::sync::Condvar)) {
            let (lock, ready) = gate;
            let mut released = lock.lock().unwrap();
            while !*released {
                released = ready.wait(released).unwrap();
            }
        }
    }

    impl Drop for Release {
        fn drop(&mut self) {
            self.now();
        }
    }

    /// Reads never overlap (Codex round 1 on #93): a refresh while a
    /// lookup's read is under way waits for it, then reads, so what the
    /// system had last is what is kept, whichever read started first. The
    /// lookup's read is held before it reads; meanwhile the system changes
    /// to B and a host refreshes; then it changes to C, and the held read
    /// goes on.
    #[tokio::test]
    async fn a_refresh_waits_for_a_read_under_way_and_the_last_read_wins() {
        let release = Release::new();
        let next = Arc::new(Mutex::new(naming(&["192.0.2.1"])));
        let calls = Arc::new(AtomicUsize::new(0));
        let (held, sampled, counted) = (release.0.clone(), next.clone(), calls.clone());
        let dns = SharedDns::following(
            move || {
                // The second read, the lookup's, is held.
                if counted.fetch_add(1, Ordering::SeqCst) == 1 {
                    Release::wait(&held);
                }
                sampled.lock().clone()
            },
            timing(NEVER, NEVER),
            |_: &DnsEvent| {},
        );
        dns.lookup_failed(0, &timeout());
        for _ in 0..100 {
            if calls.load(Ordering::SeqCst) == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2, "the lookup's read is held");
        *next.lock() = naming(&["192.0.2.2"]);
        let refreshing = {
            let dns = dns.clone();
            std::thread::spawn(move || dns.refresh())
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        *next.lock() = naming(&["192.0.2.3"]);
        release.now();
        let refreshed = tokio::task::spawn_blocking(move || refreshing.join().unwrap())
            .await
            .unwrap();
        assert_eq!(refreshed, Refresh::Unchanged, "the refresh read after it");
        assert_eq!(dns.current().servers(), ["192.0.2.3:53".parse().unwrap()]);
        assert_eq!(dns.generation(), 1);
    }

    /// What tracing events say on the thread it is the default for: each
    /// event's fields, as text.
    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<String>>>);

    impl tracing::Subscriber for Captured {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            struct Text(String);
            impl tracing::field::Visit for Text {
                fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn fmt::Debug) {
                    self.0.push_str(&format!("{}={value:?} ", field.name()));
                }
            }
            let mut text = Text(String::new());
            event.record(&mut text);
            self.0.lock().push(text.0);
        }

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}
    }

    /// The log names no address (Codex round 1 on #93): a change logs the
    /// count of servers, and a configuration kept logs its reason's kind
    /// alone, though an unparseable file's reason quotes its nameserver.
    /// The observer's event keeps the reason whole.
    #[test]
    fn the_log_names_no_address() {
        let captured = Captured::default();
        let fake = Fake::new(naming(&["192.0.2.1"]));
        let dns = fake.dns(timing(NEVER, NEVER));
        tracing::subscriber::with_default(captured.clone(), || {
            fake.set(naming(&["192.0.2.77", "2001:db8::77"]));
            assert!(matches!(dns.refresh(), Refresh::Changed { .. }));
            fake.set(DnsConfig::fallback(DnsFallback::Unparseable(
                "nameserver fe80::77%eth9: no interface eth9 here".into(),
            )));
            assert!(matches!(dns.refresh(), Refresh::Kept(_)));
            fake.set(DnsConfig::fallback(DnsFallback::Unparseable(
                "nameserver 192.0.2.78 isn't an address".into(),
            )));
            assert!(matches!(dns.refresh(), Refresh::Kept(_)));
        });
        let lines = captured.0.lock().clone();
        assert_eq!(lines.len(), 3, "{lines:?}");
        for line in &lines {
            for address in ["192.0.2.", "2001:db8::", "fe80::", "eth9"] {
                assert!(!line.contains(address), "{line}");
            }
        }
        assert!(lines[0].contains("servers=2"), "{}", lines[0]);
        for line in &lines[1..] {
            assert!(line.contains("unparseable"), "{line}");
        }
        assert!(matches!(
            &fake.events()[1],
            DnsEvent::Kept(DnsFallback::Unparseable(why)) if why.contains("eth9")
        ));
    }

    /// A lookup reads again once the interval has passed since the last
    /// read, and waits for that read; within it, no lookup reads.
    #[tokio::test]
    async fn a_lookup_reads_again_once_the_interval_has_passed() {
        let fake = Fake::new(naming(&["192.0.2.1"]));
        let within = fake.dns(timing(NEVER, NEVER));
        fake.set(naming(&["192.0.2.2"]));
        within.settle().await;
        assert_eq!(fake.reads(), 1);
        assert_eq!(within.generation(), 0);

        let fake = Fake::new(naming(&["192.0.2.1"]));
        let due = fake.dns(timing(Duration::ZERO, NEVER));
        fake.set(naming(&["192.0.2.2"]));
        due.settle().await;
        assert_eq!(fake.reads(), 2);
        assert_eq!(due.generation(), 1, "the lookup waited for the read");
    }

    /// Only a failure that reached no server, on the current
    /// configuration, starts a read, and failures start at most one per
    /// gap: never a loop.
    #[tokio::test]
    async fn failures_start_one_read_per_gap() {
        let fake = Fake::new(naming(&["192.0.2.1"]));
        let dns = fake.dns(timing(NEVER, Duration::from_millis(300)));
        // An answer, even a refusal, reached a server.
        dns.lookup_failed(0, &NetError::from("SERVFAIL"));
        dns.lookup_failed(0, &NetError::Busy);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fake.reads(), 1);
        for err in [
            timeout(),
            NetError::NoConnections,
            NetError::Io(Arc::new(std::io::Error::from(
                std::io::ErrorKind::ConnectionRefused,
            ))),
        ] {
            assert!(unreachable(&err), "{err}");
        }
        dns.lookup_failed(0, &timeout());
        assert!(reads_reach(&fake, 2).await, "the failure started a read");
        // The read has ended: what stops the next ones is the gap.
        tokio::time::sleep(Duration::from_millis(20)).await;
        for _ in 0..5 {
            dns.lookup_failed(0, &timeout());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(fake.reads(), 2, "within the gap, no other read");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(fake.reads(), 2, "no read without a failure");
        dns.lookup_failed(0, &timeout());
        assert!(reads_reach(&fake, 3).await, "past the gap, one more");

        // A failure on a configuration already replaced starts none.
        fake.set(naming(&["192.0.2.2"]));
        assert!(matches!(dns.refresh(), Refresh::Changed { .. }));
        let reads = fake.reads();
        tokio::time::sleep(Duration::from_millis(350)).await;
        dns.lookup_failed(0, &timeout());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fake.reads(), reads);
    }

    /// A lookup waits for a read under way at most [`READ_WAIT`], then goes
    /// on with the configuration it has; the read is still taken.
    #[tokio::test]
    async fn a_slow_read_holds_a_lookup_back_at_most_the_wait() {
        let release = Release::new();
        let held = release.0.clone();
        let first = Arc::new(AtomicUsize::new(0));
        let dns = SharedDns::following(
            move || {
                if first.fetch_add(1, Ordering::SeqCst) > 0 {
                    Release::wait(&held);
                    return naming(&["192.0.2.2"]);
                }
                naming(&["192.0.2.1"])
            },
            timing(Duration::ZERO, NEVER),
            |_: &DnsEvent| {},
        );
        let started = Instant::now();
        dns.settle().await;
        let waited = started.elapsed();
        assert!(waited >= READ_WAIT && waited < READ_WAIT * 3, "{waited:?}");
        assert_eq!(dns.generation(), 0);
        release.now();
        for _ in 0..100 {
            if dns.generation() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            dns.current().servers()[0].ip(),
            IpAddr::V4(Ipv4Addr::new(192, 0, 2, 2))
        );
    }

    /// A resolver over `dns`'s configuration now, picked as
    /// [`FollowingResolver::pick`] picks one, and its count of responses.
    fn picked(dns: &SharedDns) -> (Picked, Heard) {
        let (config, generation) = dns.snapshot();
        let (resolver, heard) = config.heard_resolver().unwrap();
        let from = Following {
            dns: dns.clone(),
            generation,
            heard: heard.clone(),
        };
        (
            Picked {
                resolver,
                from: Some(from),
            },
            heard,
        )
    }

    /// Never read on a timer, failures' reads `failure_gap` apart, and
    /// `silence` for a dropped lookup.
    fn silence(silence: Duration, failure_gap: Duration) -> Timing {
        Timing {
            interval: NEVER,
            failure_gap,
            silence,
        }
    }

    fn nxdomain() -> NetError {
        let query = hickory_resolver::proto::op::Query::query(
            "absent.example.".parse().unwrap(),
            hickory_resolver::proto::rr::RecordType::A,
        );
        NetError::from(hickory_resolver::net::NoRecords::new(
            query,
            hickory_resolver::proto::op::ResponseCode::NXDomain,
        ))
    }

    /// A lookup its caller drops counts as one that reached no server only
    /// if it ran the silence or longer and heard no response while it ran
    /// (freedom-core #629): one dropped at once, and one a server answered
    /// before it was dropped, read nothing. A response before it started
    /// isn't one it heard.
    #[tokio::test]
    async fn a_dropped_lookup_reads_once_it_ran_the_silence_and_heard_nothing() {
        let fake = Fake::new(naming(&["192.0.2.1"]));
        let dns = fake.dns(silence(Duration::from_millis(200), NEVER));
        let (picked, heard) = picked(&dns);
        drop(picked.watch());
        let watch = picked.watch();
        tokio::time::sleep(Duration::from_millis(100)).await;
        heard.response();
        tokio::time::sleep(Duration::from_millis(150)).await;
        drop(watch);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fake.reads(), 1, "neither read");

        let watch = picked.watch();
        tokio::time::sleep(Duration::from_millis(250)).await;
        drop(watch);
        assert!(reads_reach(&fake, 2).await, "the silent one started a read");
    }

    /// A lookup that ends reads only if it failed for no server
    /// ([`unreachable`]) and heard no response while it ran, and then at
    /// once, however short it was: an answer, an error a server gave, and a
    /// timeout after a response read nothing.
    #[tokio::test]
    async fn an_ended_lookup_reads_only_if_it_failed_for_no_server_and_heard_nothing() {
        let fake = Fake::new(naming(&["192.0.2.1"]));
        let dns = fake.dns(silence(Duration::ZERO, NEVER));
        let (picked, heard) = picked(&dns);
        picked.watch().ended(&Ok::<(), NetError>(()));
        picked.watch().ended::<()>(&Err(nxdomain()));
        picked.watch().ended::<()>(&Err(NetError::from("SERVFAIL")));
        let watch = picked.watch();
        heard.response();
        watch.ended::<()>(&Err(timeout()));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fake.reads(), 1, "none read");

        picked.watch().ended::<()>(&Err(timeout()));
        assert!(
            reads_reach(&fake, 2).await,
            "the silent failure started a read"
        );
    }

    /// Drops start reads at most once per gap, failures with them, and a
    /// drop on a configuration already replaced starts none.
    #[tokio::test]
    async fn drops_start_one_read_per_gap() {
        let fake = Fake::new(naming(&["192.0.2.1"]));
        let dns = fake.dns(silence(Duration::ZERO, Duration::from_millis(300)));
        let (picked, _) = picked(&dns);
        drop(picked.watch());
        assert!(reads_reach(&fake, 2).await, "the drop started a read");
        tokio::time::sleep(Duration::from_millis(20)).await;
        for _ in 0..5 {
            drop(picked.watch());
        }
        picked.watch().ended::<()>(&Err(timeout()));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(fake.reads(), 2, "within the gap, no other read");
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(picked.watch());
        assert!(reads_reach(&fake, 3).await, "past the gap, one more");

        fake.set(naming(&["192.0.2.2"]));
        assert!(matches!(dns.refresh(), Refresh::Changed { .. }));
        let reads = fake.reads();
        tokio::time::sleep(Duration::from_millis(350)).await;
        drop(picked.watch());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fake.reads(), reads, "the old configuration's drop");
    }
}
