//! The gate's resolver (design 0007, "The resolver contract").
//!
//! It sits under every ordinary name of a client that checks addresses, as
//! reqwest's `dns_resolver`. It answers one of two things:
//! - one or more addresses, every one of which passed the gate (for an
//!   untrusted client; a configured target's client takes them as they
//!   come);
//! - an error.
//!
//! It never answers an empty success: a failed lookup, an empty answer and
//! an answer whose every address the policy refuses are all errors. Onion
//! names never reach it (the hop loop refuses them first), and it answers
//! one with an error, without a lookup, in case one ever arrives.
//!
//! Lookups are async and cancellable: hickory's, never `getaddrinfo` on a
//! blocking thread, so an instance's teardown never waits for a lookup
//! nothing can cancel.
//!
//! **One DNS configuration** ([`DnsConfig`]) serves a `direct` network's
//! own lookups: the gate's resolver's, and the libp2p transports' DNS layer
//! (`/dns*`, `/dnsaddr`, WebSocket names). It is read when the network is
//! built: the system's (on Unix, `/etc/resolv.conf`, parsed), or a
//! fallback, Cloudflare's resolvers, only when that can't be read or
//! parsed. Which one it is, and why, is [`DnsConfig::source`], for a host
//! to report.
//!
//! **It follows the system's while the network runs** ([`SharedDns`],
//! freedom-core #616): read again at most every 30 s while lookups use it,
//! and at once after a lookup that reached no server, and swapped in when
//! its nameservers change. A lookup under way finishes on the configuration
//! it started with. A read that gives nothing to take keeps the current
//! one. A host shares one [`SharedDns`] among its networks
//! ([`crate::Network::with_shared_dns`]), so a change reaches them all.
//!
//! **Every name is looked up exactly as written**, as an absolute name: a
//! configuration's search list and domain are dropped and its `ndots` is 0,
//! whatever the system's resolv.conf says. That is deliberate, and unlike
//! glibc's resolver: every name freedom-ipfs resolves comes from a
//! provider, a configuration or a peer (a multiaddr), and none should be
//! expanded with the user's search domains. A peer's `/dns4/intranet/…`
//! would otherwise query, and could reach, `intranet.` under the user's
//! local domain.
//!
//! **A nameserver's zone** (`nameserver fe80::1%eth0`, or `%3`) is kept:
//! hickory keeps a nameserver's IP alone, so the zones are read beside the
//! parsed configuration, a named one through `if_nametoindex`, and the
//! resolver's connections ([`Zoned`]) reach that server at its zone. A zone
//! that names no interface here is a configuration that can't be used: the
//! fallback, reported as unparseable.
//!
//! **Only the first three nameservers** are used, as glibc's, musl's and
//! the BSDs' resolvers use them (`MAXNS`): a later `nameserver` line, and
//! its zone, are ignored.

use std::fmt;
use std::future::Future;
use std::net::{IpAddr, Ipv6Addr, SocketAddr, SocketAddrV6};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

use hickory_resolver::config::{
    ConnectionConfig, LookupIpStrategy, NameServerConfig, ProtocolConfig, ResolverConfig,
    ResolverOpts, CLOUDFLARE,
};
use hickory_resolver::net::runtime::TokioRuntimeProvider;
use hickory_resolver::net::tcp::TcpClientStream;
use hickory_resolver::net::udp::UdpClientStream;
use hickory_resolver::net::{DnsHandle, NetError};
use hickory_resolver::proto::op::{DnsRequest, DnsResponse};
use hickory_resolver::{ConnectionProvider, PoolContext, Resolver};
use reqwest::dns::{Addrs, Name, Resolve, Resolving};

use crate::capability::{NetworkCapability, Revoked};
use crate::gate::{check_address, classify_host, AddressRefusal, Nat64State, Target};
use crate::policy::Nat64Handle;

mod shared;

pub(crate) use shared::FollowingResolver;
pub use shared::{
    DnsEvent, Refresh, SharedDns, Timing, FAILURE_REREAD_GAP, READ_WAIT, REREAD_INTERVAL, SILENCE,
};

/// A boxed lookup in flight.
pub type LookupFuture = Pin<Box<dyn Future<Output = Result<Vec<IpAddr>, LookupError>> + Send>>;

/// What the gate's resolver asks for a name's addresses.
pub trait NameLookup: fmt::Debug + Send + Sync {
    /// The addresses of `name`, an ASCII name the gate has classified as an
    /// ordinary one: lowercase, with no trailing dot.
    fn lookup(&self, name: &str) -> LookupFuture;
}

/// A lookup that failed.
#[derive(Debug, thiserror::Error)]
#[error("the name couldn't be resolved: {0}")]
pub struct LookupError(pub String);

/// A DNS configuration a `direct` network's own lookups use (see the
/// module's documentation): the gate's resolver's and the libp2p
/// transports' DNS layer's. A [`SharedDns`] holds the current one.
#[derive(Clone, Debug)]
pub struct DnsConfig {
    config: ResolverConfig,
    options: ResolverOpts,
    /// The zone of each IPv6 nameserver its line gives one, by its address
    /// (see the module's documentation): hickory keeps the IP alone.
    zones: Arc<[(Ipv6Addr, u32)]>,
    source: DnsSource,
}

/// Where a [`DnsConfig`] came from.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DnsSource {
    /// The system's configuration: on Unix, `/etc/resolv.conf`, as read
    /// and parsed; on Windows, the system's.
    System,
    /// The built-in fallback, Cloudflare's resolvers, because the system's
    /// configuration couldn't be used.
    Fallback(DnsFallback),
    /// A configuration the host (or a test) gave ([`DnsConfig::custom`]).
    Custom,
}

/// Why a [`DnsConfig`] is the built-in fallback.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum DnsFallback {
    /// The system's configuration couldn't be read: the error.
    #[error("the system's DNS configuration couldn't be read: {0}")]
    Unreadable(String),
    /// It was read, but couldn't be parsed, or named no nameserver: why.
    #[error("the system's DNS configuration couldn't be parsed: {0}")]
    Unparseable(String),
    /// This platform has no system DNS configuration to read.
    #[error("this platform has no system DNS configuration to read")]
    Unsupported,
}

impl DnsFallback {
    /// The reason's kind, a fixed word for logs: `unreadable`,
    /// `unparseable` or `unsupported`. The reason's text can quote a
    /// nameserver and its zone (`nameserver fe80::1%eth0: no interface
    /// eth0 here`); this never does.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Unreadable(_) => "unreadable",
            Self::Unparseable(_) => "unparseable",
            Self::Unsupported => "unsupported",
        }
    }
}

impl fmt::Display for DnsSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::System => f.write_str("the system's DNS configuration"),
            Self::Fallback(why) => write!(f, "Cloudflare's resolvers, the fallback: {why}"),
            Self::Custom => f.write_str("a DNS configuration the host gave"),
        }
    }
}

impl DnsConfig {
    /// The system's configuration, read now; the fallback, and why, only
    /// where it can't be read or parsed.
    pub fn system() -> Self {
        #[cfg(unix)]
        {
            Self::from_resolv_conf(std::path::Path::new("/etc/resolv.conf"))
        }
        #[cfg(windows)]
        {
            // Hickory's Windows reader gives its default options, which
            // the compatible ones replace.
            match hickory_resolver::system_conf::read_system_conf() {
                Ok((config, _)) => Self::absolute(
                    config.name_servers().to_vec(),
                    Vec::new(),
                    compatible_options(),
                    DnsSource::System,
                ),
                Err(err) => Self::fallback(DnsFallback::Unreadable(err.to_string())),
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            Self::fallback(DnsFallback::Unsupported)
        }
    }

    /// `path` read and parsed as a resolv.conf, as [`DnsConfig::system`]
    /// reads `/etc/resolv.conf`: its first three nameservers, their zones
    /// kept. The fallback, and why, where it can't be read, can't be
    /// parsed, names no nameserver, or gives one of those three a zone that
    /// names no interface here.
    #[cfg(unix)]
    pub fn from_resolv_conf(path: &std::path::Path) -> Self {
        let data = match std::fs::read(path) {
            Ok(data) => data,
            Err(err) => return Self::fallback(DnsFallback::Unreadable(err.to_string())),
        };
        // Only the first three nameservers are used: the parser never sees
        // a later `nameserver` line, so a malformed one can't fail the file.
        let data = first_nameservers_only(&data);
        let (servers, options) = match parse_resolv_conf(&data) {
            Ok(parsed) => parsed,
            Err(why) => return Self::fallback(DnsFallback::Unparseable(why)),
        };
        match zones(&servers, &data) {
            Ok(zones) => Self::absolute(servers, zones, options, DnsSource::System),
            Err(why) => Self::fallback(DnsFallback::Unparseable(why)),
        }
    }

    /// A configuration the host gives whole, or a test's fixture server:
    /// its nameservers and options, its names looked up as written (no
    /// search list or domain, `ndots` 0).
    pub fn custom(config: ResolverConfig, options: ResolverOpts) -> Self {
        Self::absolute(
            config.name_servers().to_vec(),
            Vec::new(),
            options,
            DnsSource::Custom,
        )
    }

    /// The built-in fallback, Cloudflare's resolvers, for `why`.
    fn fallback(why: DnsFallback) -> Self {
        Self::absolute(
            ResolverConfig::udp_and_tcp(&CLOUDFLARE)
                .name_servers()
                .to_vec(),
            Vec::new(),
            compatible_options(),
            DnsSource::Fallback(why),
        )
    }

    /// `config` as it is, with the default options ([`compatible_options`]):
    /// its search list, its domain and `ndots` 1 kept. The legacy policy's transports ask
    /// Cloudflare's resolvers so ([`DnsConfig::cloudflare`]), as the crates'
    /// swarms did before, and a test points a network's transports at its
    /// own server so (`Transports::with_dns`).
    pub(crate) fn as_given(config: ResolverConfig) -> Self {
        Self {
            config,
            options: compatible_options(),
            zones: Arc::new([]),
            source: DnsSource::Custom,
        }
    }

    /// Cloudflare's resolvers, as [`DnsConfig::as_given`] takes them.
    pub(crate) fn cloudflare() -> Self {
        Self::as_given(ResolverConfig::udp_and_tcp(&CLOUDFLARE))
    }

    /// `servers` with `options` (and the link-local ones' `zones`), every
    /// name looked up exactly as written (see the module's documentation):
    /// no search list, no domain, and `ndots` 0.
    fn absolute(
        servers: Vec<NameServerConfig>,
        zones: Vec<(Ipv6Addr, u32)>,
        mut options: ResolverOpts,
        source: DnsSource,
    ) -> Self {
        options.ndots = 0;
        Self {
            config: ResolverConfig::from_parts(None, Vec::new(), servers),
            options,
            zones: zones.into(),
            source,
        }
    }

    /// Where this configuration came from: the system's, or the fallback
    /// and why.
    pub fn source(&self) -> &DnsSource {
        &self.source
    }

    /// The resolvers it asks, and how.
    pub fn config(&self) -> &ResolverConfig {
        &self.config
    }

    pub fn options(&self) -> &ResolverOpts {
        &self.options
    }

    /// Each nameserver's address as its lookups reach it: its IP, the port
    /// of its first connection, and a link-local one's zone.
    pub fn servers(&self) -> Vec<SocketAddr> {
        self.config
            .name_servers()
            .iter()
            .map(|server| {
                let port = server.connections.first().map_or(53, |c| c.port);
                match (server.ip, self.zone(server.ip)) {
                    (IpAddr::V6(ip), Some(zone)) => {
                        SocketAddr::V6(SocketAddrV6::new(ip, port, 0, zone))
                    }
                    (ip, _) => SocketAddr::new(ip, port),
                }
            })
            .collect()
    }

    /// The same configuration with every nameserver asked on `port`, its
    /// zone, the options and the source kept: a test's fixture server, on a
    /// port of its own.
    #[doc(hidden)]
    pub fn with_port(mut self, port: u16) -> Self {
        for server in &mut self.config.name_servers {
            for connection in &mut server.connections {
                connection.port = port;
            }
        }
        self
    }

    /// The zone `ip`'s nameserver is reached at, if it has one.
    fn zone(&self, ip: IpAddr) -> Option<u32> {
        zone_of(&self.zones, ip)
    }

    /// Whether `other` asks the same servers the same way: the same
    /// nameservers in the same order, each with its zone, its connections'
    /// ports, protocols and bind addresses, and whether it trusts NXDOMAIN;
    /// and the options a system's configuration sets that change how they
    /// are asked (`timeout`, `attempts`, `edns0`; `ndots` is always 0). The
    /// source, and options no system's configuration sets, don't count.
    fn same_as(&self, other: &Self) -> bool {
        fn servers(dns: &DnsConfig) -> Vec<impl PartialEq + '_> {
            dns.config
                .name_servers()
                .iter()
                .map(|server| {
                    (
                        server.ip,
                        dns.zone(server.ip),
                        server.trust_negative_responses,
                        server
                            .connections
                            .iter()
                            .map(|c| (c.port, &c.protocol, c.bind_addr))
                            .collect::<Vec<_>>(),
                    )
                })
                .collect()
        }
        let options = |dns: &Self| (dns.options.timeout, dns.options.attempts, dns.options.edns0);
        servers(self) == servers(other) && options(self) == options(other)
    }

    /// A resolver over this configuration. Hickory's builder fails only
    /// for a TLS configuration, and this crate builds hickory without TLS.
    pub(crate) fn resolver(&self) -> Result<DnsResolver, NetError> {
        self.heard_resolver().map(|(resolver, _)| resolver)
    }

    /// A resolver over this configuration, as [`DnsConfig::resolver`], and
    /// the count of the responses its connections receive ([`Heard`]).
    pub(crate) fn heard_resolver(&self) -> Result<(DnsResolver, Heard), NetError> {
        let heard = Heard::default();
        let provider = Zoned {
            runtime: TokioRuntimeProvider::default(),
            zones: self.zones.clone(),
            heard: heard.clone(),
        };
        let resolver = Resolver::builder_with_config(self.config.clone(), provider)
            .with_options(self.options.clone())
            .build()?;
        Ok((resolver, heard))
    }
}

/// The resolver over a [`DnsConfig`]: hickory's, its connections through
/// [`Zoned`].
pub type DnsResolver = Resolver<Zoned>;

/// How many responses one resolver's connections have received, from any
/// of its servers: every DNS message a server sent back for a query, an
/// answer, an NXDOMAIN, a SERVFAIL or a refusal alike. A connection that
/// fails, a query that times out, and a message the connection discards
/// (another ID, another source) count nothing. Clones share the count.
///
/// Hickory tells a lookup that was dropped nothing, and a lookup's
/// queries share connections, and a query in flight, with other lookups'
/// (its pool asks one query once for every lookup that wants it), so what
/// one lookup heard is told from the count: a lookup that ends with it
/// where it began heard no server ([`shared::Watch`]).
#[derive(Clone, Debug, Default)]
pub(crate) struct Heard(Arc<AtomicU64>);

impl Heard {
    /// The responses so far.
    pub(crate) fn count(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }

    fn response(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// The zone of `ip`, a link-local nameserver, in `zones`: the first one
/// given for its address.
fn zone_of(zones: &[(Ipv6Addr, u32)], ip: IpAddr) -> Option<u32> {
    match ip {
        IpAddr::V6(ip) => zones
            .iter()
            .find(|(zoned, _)| *zoned == ip)
            .map(|&(_, zone)| zone),
        IpAddr::V4(_) => None,
    }
}

/// Hickory's own connections, UDP and TCP over tokio, but a nameserver with
/// a zone is reached at it. Hickory 0.26 keeps a nameserver's IP alone
/// (`NameServerConfig::ip`) and connects to it with no zone, which reaches
/// no link-local address; so a zoned server's connections are made here,
/// as hickory makes them, to its address with the zone.
///
/// Its default knows no zone: hickory's connections, unchanged, as a
/// resolver over a configuration without link-local servers (a test's) has.
///
/// Each connection counts the responses it receives ([`Hearing`]), for the
/// resolver that asks through it.
#[derive(Clone, Default)]
pub struct Zoned {
    runtime: TokioRuntimeProvider,
    zones: Arc<[(Ipv6Addr, u32)]>,
    heard: Heard,
}

impl Zoned {
    /// Where a connection to `ip` on `port` goes when `ip` has a zone: its
    /// address with the zone; `None` for one without, which hickory's own
    /// connections reach.
    fn zoned(&self, ip: IpAddr, port: u16) -> Option<SocketAddr> {
        match (ip, zone_of(&self.zones, ip)) {
            (IpAddr::V6(ip), Some(zone)) => {
                Some(SocketAddr::V6(SocketAddrV6::new(ip, port, 0, zone)))
            }
            _ => None,
        }
    }

    /// Hickory's connection to `ip`, or a zoned server's at its zone.
    fn connection(
        &self,
        ip: IpAddr,
        config: &ConnectionConfig,
        cx: &PoolContext,
    ) -> Result<<TokioRuntimeProvider as ConnectionProvider>::FutureConn, NetError> {
        let Some(remote) = self.zoned(ip, config.port) else {
            return self.runtime.new_connection(ip, config, cx);
        };
        let runtime = self.runtime.clone();
        let bind_addr = config.bind_addr;
        let timeout = cx.options.timeout;
        match config.protocol {
            ProtocolConfig::Udp => {
                let os_port_selection = cx.options.os_port_selection;
                let avoid_local_ports = cx.options.avoid_local_udp_ports.clone();
                Ok(Box::pin(async move {
                    Ok(UdpClientStream::builder(remote, runtime)
                        .with_timeout(Some(timeout))
                        .with_os_port_selection(os_port_selection)
                        .avoid_local_ports(avoid_local_ports)
                        .with_bind_addr(bind_addr)
                        .exchange())
                }))
            }
            ProtocolConfig::Tcp => Ok(Box::pin(TcpClientStream::exchange(
                remote,
                bind_addr,
                timeout,
                Some(cx.options.max_active_requests),
                runtime,
            ))),
            // A system configuration's servers are plain DNS, over UDP
            // and TCP. hickory's other protocols exist only with features
            // this crate doesn't enable, which another crate in a graph
            // might.
            #[allow(unreachable_patterns)]
            _ => Err(NetError::from(
                "a zoned nameserver is asked over UDP or TCP only",
            )),
        }
    }
}

/// Hickory's own connection, as [`Zoned`] gives one.
type Connection = <TokioRuntimeProvider as ConnectionProvider>::Conn;

impl ConnectionProvider for Zoned {
    type Conn = Hearing<Connection>;
    type FutureConn = Pin<Box<dyn Future<Output = Result<Self::Conn, NetError>> + Send>>;
    type RuntimeProvider = TokioRuntimeProvider;

    fn new_connection(
        &self,
        ip: IpAddr,
        config: &ConnectionConfig,
        cx: &PoolContext,
    ) -> Result<Self::FutureConn, NetError> {
        let connecting = self.connection(ip, config, cx)?;
        let heard = self.heard.clone();
        Ok(Box::pin(async move {
            let conn = connecting.await?;
            Ok(Hearing { conn, heard })
        }))
    }

    fn runtime_provider(&self) -> &TokioRuntimeProvider {
        &self.runtime
    }
}

/// A connection that counts each response it receives, for its resolver:
/// whatever the message says, it came from the server. A lookup that was
/// dropped, or that failed, is told from that count whether any server
/// answered while it ran ([`SharedDns`]).
#[derive(Clone)]
pub struct Hearing<C> {
    conn: C,
    heard: Heard,
}

impl<C: DnsHandle> DnsHandle for Hearing<C> {
    type Response = HeardResponses<C::Response>;
    type Runtime = C::Runtime;

    fn is_verifying_dnssec(&self) -> bool {
        self.conn.is_verifying_dnssec()
    }

    fn is_using_edns(&self) -> bool {
        self.conn.is_using_edns()
    }

    fn send(&self, request: DnsRequest) -> Self::Response {
        HeardResponses {
            responses: self.conn.send(request),
            heard: self.heard.clone(),
        }
    }
}

/// One query's responses through a [`Hearing`] connection, each counted.
pub struct HeardResponses<S> {
    responses: S,
    heard: Heard,
}

impl<S> futures::Stream for HeardResponses<S>
where
    S: futures::Stream<Item = Result<DnsResponse, NetError>> + Unpin,
{
    type Item = Result<DnsResponse, NetError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let polled = futures::Stream::poll_next(Pin::new(&mut self.responses), cx);
        if let Poll::Ready(Some(Ok(_))) = &polled {
            self.heard.response();
        }
        polled
    }
}

/// The most nameservers a resolv.conf names that are used: glibc's,
/// musl's and the BSDs' `MAXNS`. Later `nameserver` lines are ignored, as
/// those resolvers ignore them, whatever they hold: they are removed before
/// the file is parsed.
#[cfg(unix)]
const MAX_NAMESERVERS: usize = 3;

/// The resolv.conf `data` parsed into hickory's configuration, as hickory
/// 0.25's `system_conf::parse_resolv_conf` parsed it on every Unix: with
/// resolv-conf's strict parser, so a line it can't read fails the file;
/// each nameserver asked over UDP and TCP on port 53; `ndots`, `timeout`,
/// `attempts` and `edns0` from its options; and an invalid search domain
/// an error, though [`DnsConfig::absolute`] drops the list. Hickory 0.26's
/// own parser can't stand in: it skips a line it can't read, and it exists
/// only off Apple and Android, where this is still how `/etc/resolv.conf`
/// is read. The options it doesn't set are [`compatible_options`]'s. An
/// error is the fallback's reason, free text for logs and the confinement
/// report: its wording isn't hickory 0.25's (which wrapped it in `proto
/// error: io error: `), and nothing matches on it; the `Unparseable`
/// variant, and its own text, are what callers read.
#[cfg(unix)]
fn parse_resolv_conf(data: &[u8]) -> Result<(Vec<NameServerConfig>, ResolverOpts), String> {
    let parsed = resolv_conf::Config::parse(data)
        .map_err(|err| format!("Error parsing resolv.conf: {err}"))?;
    let servers: Vec<NameServerConfig> = parsed
        .nameservers
        .iter()
        .map(|ip| NameServerConfig::udp_and_tcp(ip.into()))
        .collect();
    if servers.is_empty() {
        return Err("no nameservers found in config".to_string());
    }
    for domain in parsed.get_last_search_or_domain() {
        if domain == "--" {
            continue;
        }
        hickory_resolver::proto::rr::Name::from_str_relaxed(domain)
            .map_err(|err| format!("Error parsing resolv.conf: {err}"))?;
    }
    let mut options = compatible_options();
    options.ndots = parsed.ndots as usize;
    options.timeout = std::time::Duration::from_secs(u64::from(parsed.timeout));
    options.attempts = parsed.attempts as usize;
    options.edns0 = parsed.edns0;
    Ok((servers, options))
}

/// Hickory's default resolver options, but those hickory 0.26 changed set
/// back to 0.25's, so that moving to 0.26 changes no lookup: A then AAAA,
/// the AAAA query only when the A query found nothing
/// (`Ipv4thenIpv6`, where 0.26 asks both at once and puts IPv6 first); 32
/// cached responses per resolver (0.26: 8,192); and no EDNS(0) unless
/// resolv.conf asks for it (`options edns0`; 0.26 sends it by default).
/// Every configuration built here starts from them: the system's, the
/// fallback and the legacy policy's. A host's own ([`DnsConfig::custom`])
/// keeps the options it gives. The one change kept from 0.26 is a
/// nameserver's `trust_negative_responses`: an NXDOMAIN is the answer, as
/// glibc takes it, where 0.25 asked the next server.
pub fn compatible_options() -> ResolverOpts {
    let mut options = ResolverOpts::default();
    options.ip_strategy = LookupIpStrategy::Ipv4thenIpv6;
    options.cache_size = 32;
    options.edns0 = false;
    options
}

/// The resolv.conf `data` with every `nameserver` line after the first
/// [`MAX_NAMESERVERS`] emptied, so neither the parser nor the zone
/// scan reads it. Every other line stays as it is, in its place, and so
/// does the line count.
#[cfg(unix)]
fn first_nameservers_only(data: &[u8]) -> Vec<u8> {
    let mut seen = 0;
    let mut kept = Vec::with_capacity(data.len());
    for (index, line) in data.split(|&byte| byte == b'\n').enumerate() {
        if index > 0 {
            kept.push(b'\n');
        }
        if std::str::from_utf8(line).is_ok_and(|line| directive(line).next() == Some("nameserver"))
        {
            seen += 1;
            if seen > MAX_NAMESERVERS {
                continue;
            }
        }
        kept.extend_from_slice(line);
    }
    kept
}

/// A resolv.conf line's words, as resolv-conf (the parser) reads
/// them: a line whose first character other than a space or tab is `#` or
/// `;` is a comment, and so is everything after one.
#[cfg(unix)]
fn directive(line: &str) -> std::str::SplitWhitespace<'_> {
    line.split(['#', ';'])
        .next()
        .unwrap_or("")
        .split_whitespace()
}

/// The zone each of `servers`, as [`parse_resolv_conf`] parsed them from
/// the resolv.conf `data` (its first [`MAX_NAMESERVERS`] `nameserver`
/// lines, [`first_nameservers_only`]), is given by its line: hickory keeps
/// every server's IP alone. A numeric zone is the interface's index; a
/// named one is looked up (`if_nametoindex`). The parse gives one server
/// per `nameserver` line, in the file's order; a zone that names no interface,
/// or servers that don't line up with the lines, are an error. Two lines
/// with one link-local address on two interfaces both reach it at the
/// first one's.
#[cfg(unix)]
fn zones(servers: &[NameServerConfig], data: &[u8]) -> Result<Vec<(Ipv6Addr, u32)>, String> {
    let lines = nameserver_lines(data)?;
    if servers.len() != lines.len() {
        return Err(format!(
            "{} nameserver lines, but {} servers parsed",
            lines.len(),
            servers.len()
        ));
    }
    let mut zones = Vec::new();
    for (server, line) in servers.iter().zip(&lines) {
        if server.ip != line.ip {
            return Err(format!(
                "nameserver {} parsed as {}",
                line.address, server.ip
            ));
        }
        if let (IpAddr::V6(ip), Some(zone)) = (line.ip, line.zone) {
            let index = zone_index(zone)
                .ok_or_else(|| format!("nameserver {}: no interface {zone} here", line.address))?;
            zones.push((ip, index));
        }
    }
    Ok(zones)
}

/// One `nameserver` line of a resolv.conf.
#[cfg(unix)]
struct NameserverLine<'a> {
    /// Its address, without the zone.
    ip: IpAddr,
    /// The address as written, zone included.
    address: &'a str,
    /// Its zone, as written: an interface's index or name.
    zone: Option<&'a str>,
}

/// Each of the first [`MAX_NAMESERVERS`] `nameserver` lines, in the
/// file's order, its words read as [`directive`] reads them. A later line
/// isn't parsed.
#[cfg(unix)]
fn nameserver_lines(data: &[u8]) -> Result<Vec<NameserverLine<'_>>, String> {
    let mut lines = Vec::new();
    for line in data.split(|&byte| byte == b'\n') {
        if lines.len() == MAX_NAMESERVERS {
            break;
        }
        let Ok(line) = std::str::from_utf8(line) else {
            continue;
        };
        let mut words = directive(line);
        if words.next() != Some("nameserver") {
            continue;
        }
        let Some(address) = words.next() else {
            continue;
        };
        let (ip, zone) = match address.split_once('%') {
            Some((ip, zone)) => (ip, Some(zone)),
            None => (address, None),
        };
        let ip: IpAddr = ip
            .parse()
            .map_err(|_| format!("nameserver {address} isn't an address"))?;
        lines.push(NameserverLine { ip, address, zone });
    }
    Ok(lines)
}

/// A zone's interface index: a number as it is, a name through
/// `if_nametoindex`; `None` for a name no interface has.
#[cfg(unix)]
fn zone_index(zone: &str) -> Option<u32> {
    if let Ok(index) = zone.parse::<u32>() {
        return Some(index);
    }
    let name = std::ffi::CString::new(zone).ok()?;
    // SAFETY: `name` is a NUL-terminated string that outlives the call,
    // which only reads it.
    let index = unsafe { libc::if_nametoindex(name.as_ptr()) };
    (index != 0).then_some(index)
}

/// Lookups over a configuration no resolver could be built for: each one
/// fails, with why.
#[derive(Debug)]
struct Unbuilt(String);

impl NameLookup for Unbuilt {
    fn lookup(&self, _name: &str) -> LookupFuture {
        let why = self.0.clone();
        Box::pin(async move { Err(LookupError(why)) })
    }
}

/// Why the gate's resolver answered with an error. Each text names the
/// rule, never the name or an address.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ResolveRefused {
    /// The capability is revoked: before the lookup, while it or the wait
    /// for NAT64 discovery ran, or as the answer settled. The [`Revoked`]
    /// is its source, so reqwest's error still reads as revoked.
    #[error("{0}")]
    Revoked(#[from] Revoked),
    #[error("the name isn't one the gate accepts: {0}")]
    Target(crate::gate::Refusal),
    #[error("an onion name is never resolved here")]
    Onion,
    #[error(transparent)]
    Lookup(#[from] LookupError),
    #[error("the name has no address")]
    Empty,
    #[error("the name has no address the policy accepts; the first was refused: {0}")]
    AllRefused(AddressRefusal),
}

/// The gate's resolver, as reqwest's `dns_resolver`.
#[derive(Clone, Debug)]
pub(crate) struct GateResolver {
    lookup: Arc<dyn NameLookup>,
    capability: NetworkCapability,
    /// The address policy, for an untrusted client's resolver; `None` for a
    /// configured target's, which takes every address as it comes.
    addresses: Option<Nat64Handle>,
}

impl GateResolver {
    pub(crate) fn new(
        lookup: Arc<dyn NameLookup>,
        capability: NetworkCapability,
        addresses: Option<Nat64Handle>,
    ) -> Self {
        Self {
            lookup,
            capability,
            addresses,
        }
    }

    /// The addresses `host` may be connected to: at least one, or an error.
    ///
    /// The lookup and any wait for NAT64 discovery run under a permit of
    /// the capability: revoked meanwhile, they are dropped and this fails
    /// with [`ResolveRefused::Revoked`]. It is asked once more just before
    /// the addresses are returned.
    pub(crate) async fn resolve_host(&self, host: &str) -> Result<Vec<IpAddr>, ResolveRefused> {
        let permit = self.capability.admit()?;
        let addrs = permit.run(self.resolve_admitted(host)).await??;
        self.capability.check()?;
        Ok(addrs)
    }

    async fn resolve_admitted(&self, host: &str) -> Result<Vec<IpAddr>, ResolveRefused> {
        let answers = match classify_host(host).map_err(ResolveRefused::Target)? {
            Target::Onion(_) => return Err(ResolveRefused::Onion),
            Target::Ip(ip) => vec![ip],
            Target::Name(name) => self.lookup.lookup(&name).await?,
        };
        if answers.is_empty() {
            return Err(ResolveRefused::Empty);
        }
        let Some(handle) = &self.addresses else {
            return Ok(answers);
        };
        // Every answer is judged against one settled state: an answer
        // accepted before discovery changed it might be refused after.
        let state = settled(&answers, handle.clone()).await;
        let mut accepted = Vec::new();
        let mut first_refusal = None;
        for ip in answers {
            match check_address(ip, &state) {
                Ok(connect) => {
                    if !accepted.contains(&connect) {
                        accepted.push(connect);
                    }
                }
                Err(refusal) => {
                    first_refusal.get_or_insert(refusal);
                }
            }
        }
        match (accepted.is_empty(), first_refusal) {
            (false, _) => Ok(accepted),
            (true, Some(refusal)) => Err(ResolveRefused::AllRefused(refusal)),
            (true, None) => Err(ResolveRefused::Empty),
        }
    }
}

/// The NAT64 state to judge `answers` by: the current one once none of them
/// waits for discovery, or once nothing will publish again. The caller's
/// deadline (reqwest's connect timeout, the operation's deadline) bounds
/// the wait.
pub(crate) async fn settled(answers: &[IpAddr], mut handle: Nat64Handle) -> Nat64State {
    loop {
        let state = handle.current();
        let waits = answers.iter().any(|ip| {
            matches!(
                check_address(*ip, &state),
                Err(AddressRefusal::Nat64Pending)
            )
        });
        if !waits || !handle.changed().await {
            return state;
        }
    }
}

/// The address policy for `ip`, once NAT64 discovery has settled for it
/// (see [`settled`]).
pub(crate) async fn check_waiting(
    ip: IpAddr,
    handle: &mut Nat64Handle,
) -> Result<IpAddr, AddressRefusal> {
    check_address(ip, &settled(&[ip], handle.clone()).await)
}

impl Resolve for GateResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let resolver = self.clone();
        let host = name.as_str().to_string();
        Box::pin(async move {
            let addrs = resolver
                .resolve_host(&host)
                .await
                .map_err(|err| Box::new(err) as Box<dyn std::error::Error + Send + Sync>)?;
            let addrs: Addrs = Box::new(addrs.into_iter().map(|ip| SocketAddr::new(ip, 0)));
            Ok(addrs)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gate::{Nat64Prefix, Nat64State};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    /// A name and what a lookup of it answers.
    type Answer = (String, Result<Vec<IpAddr>, String>);

    /// A lookup that answers from a table, counting its calls.
    #[derive(Debug, Default)]
    struct Table {
        answers: Mutex<Vec<Answer>>,
        calls: AtomicUsize,
    }

    impl Table {
        fn with(answers: &[(&str, Result<Vec<&str>, &str>)]) -> Arc<Self> {
            Arc::new(Self {
                answers: Mutex::new(
                    answers
                        .iter()
                        .map(|(name, answer)| {
                            (
                                name.to_string(),
                                answer
                                    .clone()
                                    .map(|ips| ips.iter().map(|ip| ip.parse().unwrap()).collect())
                                    .map_err(str::to_string),
                            )
                        })
                        .collect(),
                ),
                calls: AtomicUsize::new(0),
            })
        }
    }

    impl NameLookup for Table {
        fn lookup(&self, name: &str) -> LookupFuture {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let answer = self
                .answers
                .lock()
                .unwrap()
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, answer)| answer.clone())
                .unwrap_or(Err("NXDOMAIN".into()));
            Box::pin(async move { answer.map_err(LookupError) })
        }
    }

    fn ips(list: &[&str]) -> Vec<IpAddr> {
        list.iter().map(|ip| ip.parse().unwrap()).collect()
    }

    fn untrusted(table: &Arc<Table>, state: Nat64State) -> GateResolver {
        GateResolver::new(
            table.clone(),
            NetworkCapability::new(),
            Some(Nat64Handle::fixed(state)),
        )
    }

    #[tokio::test]
    async fn an_untrusted_name_gets_only_the_addresses_the_gate_accepts() {
        let table = Table::with(&[
            (
                "mixed.example",
                Ok(vec!["10.0.0.1", "8.8.8.8", "::ffff:8.8.4.4"]),
            ),
            ("private.example", Ok(vec!["127.0.0.1", "169.254.169.254"])),
            ("dns64.example", Ok(vec!["64:ff9b::7f00:1"])),
        ]);
        let resolver = untrusted(&table, Nat64State::NONE);
        // A mapped answer is connected to as IPv4.
        assert_eq!(
            resolver.resolve_host("Mixed.Example.").await.unwrap(),
            ips(&["8.8.8.8", "8.8.4.4"])
        );
        for name in ["private.example", "dns64.example"] {
            assert!(matches!(
                resolver.resolve_host(name).await,
                Err(ResolveRefused::AllRefused(_))
            ));
        }
    }

    #[tokio::test]
    async fn it_never_answers_an_empty_success() {
        let table = Table::with(&[
            ("empty.example", Ok(vec![])),
            ("fail.example", Err("SERVFAIL")),
        ]);
        for resolver in [
            untrusted(&table, Nat64State::NONE),
            GateResolver::new(table.clone(), NetworkCapability::new(), None),
        ] {
            assert!(matches!(
                resolver.resolve_host("empty.example").await,
                Err(ResolveRefused::Empty)
            ));
            assert!(matches!(
                resolver.resolve_host("fail.example").await,
                Err(ResolveRefused::Lookup(_))
            ));
            assert!(matches!(
                resolver.resolve_host("unknown.example").await,
                Err(ResolveRefused::Lookup(_))
            ));
        }
    }

    #[tokio::test]
    async fn onions_literals_and_refusals_need_no_lookup() {
        let table = Table::with(&[]);
        let resolver = untrusted(&table, Nat64State::NONE);
        assert!(matches!(
            resolver.resolve_host("abc.onion").await,
            Err(ResolveRefused::Onion)
        ));
        assert!(matches!(
            resolver.resolve_host("bücher.example").await,
            Err(ResolveRefused::Target(_))
        ));
        // A literal, as reqwest passes one under a proxy: checked, not looked
        // up.
        assert!(matches!(
            resolver.resolve_host("[::1]").await,
            Err(ResolveRefused::AllRefused(_))
        ));
        assert_eq!(
            resolver.resolve_host("8.8.8.8").await.unwrap(),
            ips(&["8.8.8.8"])
        );
        assert_eq!(table.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_configured_targets_resolver_takes_its_answers_as_they_come() {
        let table = Table::with(&[("router.lan", Ok(vec!["192.168.1.5"]))]);
        let configured = GateResolver::new(table.clone(), NetworkCapability::new(), None);
        assert_eq!(
            configured.resolve_host("router.lan").await.unwrap(),
            ips(&["192.168.1.5"])
        );
        assert!(matches!(
            untrusted(&table, Nat64State::NONE)
                .resolve_host("router.lan")
                .await,
            Err(ResolveRefused::AllRefused(_))
        ));
    }

    #[tokio::test]
    async fn a_revoked_capability_resolves_nothing() {
        let table = Table::with(&[("example.com", Ok(vec!["8.8.8.8"]))]);
        let capability = NetworkCapability::new();
        capability.revoke();
        let resolver = GateResolver::new(table.clone(), capability, None);
        assert!(matches!(
            resolver.resolve_host("example.com").await,
            Err(ResolveRefused::Revoked(_))
        ));
        assert_eq!(table.calls.load(Ordering::SeqCst), 0);
    }

    /// Revoked while an answer waits for NAT64 discovery: discovery then
    /// accepts it, and still nothing is returned (#46 review, 46-M1).
    #[tokio::test]
    async fn revoked_during_a_nat64_wait_returns_no_address() {
        let table = Table::with(&[("public.example", Ok(vec!["2a00:1::1"]))]);
        let capability = NetworkCapability::new();
        let (publisher, handle) = Nat64Handle::channel(Nat64State::Pending);
        let resolver = GateResolver::new(table, capability.clone(), Some(handle));
        let resolving = tokio::spawn(async move { resolver.resolve_host("public.example").await });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!resolving.is_finished(), "the answer waits for discovery");
        assert_eq!(capability.permits(), 1);
        capability.revoke();
        // The wait is dropped at the revoke, not when discovery answers.
        tokio::time::timeout(std::time::Duration::from_secs(1), capability.quiesced())
            .await
            .expect("the wait is dropped at the revoke");
        publisher.publish(Nat64State::NONE);
        let result = resolving.await.unwrap();
        assert!(
            matches!(result, Err(ResolveRefused::Revoked(_))),
            "{result:?}"
        );
        assert_eq!(capability.permits(), 0);
    }

    /// Revoked after the answer settled, as it is returned: nothing is
    /// returned either.
    #[tokio::test]
    async fn revoked_as_the_answer_settles_returns_no_address() {
        /// A lookup that revokes the capability as it answers.
        #[derive(Debug)]
        struct RevokingLookup(NetworkCapability);

        impl NameLookup for RevokingLookup {
            fn lookup(&self, _: &str) -> LookupFuture {
                self.0.revoke();
                Box::pin(async { Ok(vec!["8.8.8.8".parse().unwrap()]) })
            }
        }

        let capability = NetworkCapability::new();
        let resolver = GateResolver::new(
            Arc::new(RevokingLookup(capability.clone())),
            capability,
            None,
        );
        assert!(matches!(
            resolver.resolve_host("example.com").await,
            Err(ResolveRefused::Revoked(_))
        ));
    }

    /// Answers are judged against one settled state: a fixed-form answer
    /// waits for discovery beside an ordinary one, and is refused once
    /// discovery learns a prefix over it (#46 adversarial review, P1).
    #[tokio::test]
    async fn every_answer_is_judged_against_one_settled_state() {
        let fixed = "2002:808:808:7f00:0:100::";
        let waiting = "2a00:1:2:3:a9:fea9:fe00:0";
        let table = Table::with(&[("mixed.example", Ok(vec![fixed, waiting]))]);
        let (publisher, handle) = Nat64Handle::channel(Nat64State::Pending);
        let resolver = GateResolver::new(table, NetworkCapability::new(), Some(handle));
        let mut resolving =
            tokio::spawn(async move { resolver.resolve_host("mixed.example").await });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut resolving)
                .await
                .is_err()
        );
        let overlap = Nat64Prefix::new("2002:808:808::".parse().unwrap(), 48).unwrap();
        let waiting_prefix = Nat64Prefix::new("2a00:1:2:3::".parse().unwrap(), 64).unwrap();
        publisher.publish(Nat64State::known([overlap, waiting_prefix]));
        let result = resolving.await.unwrap();
        assert!(
            matches!(result, Err(ResolveRefused::AllRefused(_))),
            "both answers are refused in the settled state, got {result:?}"
        );
    }

    #[tokio::test]
    async fn ipv6_answers_wait_for_nat64_discovery() {
        let table = Table::with(&[("v6.example", Ok(vec!["2a00:1:2:3:a9:fea9:fe00:0"]))]);
        let (publisher, handle) = Nat64Handle::channel(Nat64State::Pending);
        let resolver = GateResolver::new(table.clone(), NetworkCapability::new(), Some(handle));
        let pending = tokio::spawn(async move { resolver.resolve_host("v6.example").await });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!pending.is_finished(), "the lookup waits for discovery");
        // Discovery learns the /64 whose embedding is 169.254.169.254.
        let prefix = Nat64Prefix::new("2a00:1:2:3::".parse().unwrap(), 64).unwrap();
        publisher.publish(Nat64State::known([prefix]));
        assert!(matches!(
            pending.await.unwrap(),
            Err(ResolveRefused::AllRefused(AddressRefusal::Embedded { .. }))
        ));
    }

    /// The startup race under a fixed form (design 0007, #46 adversarial
    /// review round 2): while discovery is pending, a 6to4 answer waits like
    /// any IPv6 one, and the prefix the first answer teaches decides it:
    /// under `2002:808:808::/48` its bits read `127.0.0.1`. With no covering
    /// prefix, it passes once discovery answers; IPv4 and IPv4-mapped
    /// answers never wait.
    #[tokio::test]
    async fn a_fixed_form_answer_waits_for_discovery_too() {
        let fixed = "2002:808:808:7f00:0:100::";
        let table = Table::with(&[
            ("sixtofour.example", Ok(vec![fixed])),
            ("wkp.example", Ok(vec!["64:ff9b::808:808"])),
            ("v4.example", Ok(vec!["8.8.8.8"])),
            ("mapped.example", Ok(vec!["::ffff:8.8.4.4"])),
        ]);
        for (prefixes, refused) in [
            (
                vec![Nat64Prefix::new("2002:808:808::".parse().unwrap(), 48).unwrap()],
                true,
            ),
            (Vec::new(), false),
        ] {
            let (publisher, handle) = Nat64Handle::channel(Nat64State::Pending);
            let resolver = GateResolver::new(table.clone(), NetworkCapability::new(), Some(handle));
            // IPv4 and IPv4-mapped answers are judged at once.
            let at_once = |name: &'static str| {
                let resolver = resolver.clone();
                async move {
                    tokio::time::timeout(
                        std::time::Duration::from_secs(1),
                        resolver.resolve_host(name),
                    )
                    .await
                    .unwrap_or_else(|_| panic!("{name} waited"))
                    .unwrap()
                }
            };
            assert_eq!(at_once("v4.example").await, ips(&["8.8.8.8"]));
            assert_eq!(at_once("mapped.example").await, ips(&["8.8.4.4"]));
            let waiting = {
                let resolver = resolver.clone();
                tokio::spawn(async move { resolver.resolve_host("sixtofour.example").await })
            };
            let wkp = {
                let resolver = resolver.clone();
                tokio::spawn(async move { resolver.resolve_host("wkp.example").await })
            };
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            assert!(
                !waiting.is_finished(),
                "the 6to4 answer waits for discovery"
            );
            assert!(!wkp.is_finished(), "the well-known-prefix answer waits too");
            publisher.publish(Nat64State::known(prefixes));
            let result = waiting.await.unwrap();
            if refused {
                assert!(
                    matches!(
                        result,
                        Err(ResolveRefused::AllRefused(AddressRefusal::Embedded { .. }))
                    ),
                    "{result:?}"
                );
            } else {
                assert_eq!(result.unwrap(), ips(&[fixed]));
            }
            assert_eq!(wkp.await.unwrap().unwrap(), ips(&["64:ff9b::808:808"]));
        }
    }

    /// A lookup held until released: it answers `answer` then.
    #[derive(Debug)]
    struct HeldLookup {
        answer: IpAddr,
        asked: std::sync::Arc<tokio::sync::Notify>,
        release: std::sync::Arc<tokio::sync::Notify>,
    }

    impl NameLookup for HeldLookup {
        fn lookup(&self, _: &str) -> LookupFuture {
            let (answer, release) = (self.answer, self.release.clone());
            self.asked.notify_one();
            Box::pin(async move {
                release.notified().await;
                Ok(vec![answer])
            })
        }
    }

    /// The two kinds of publication that refuse an address that passed
    /// before: a prefix added (under it, the address embeds
    /// `169.254.169.254`), and an incomplete state.
    fn refusing_publications() -> Vec<(&'static str, Nat64State)> {
        let prefix = Nat64Prefix::new("2a00:1:2:3::".parse().unwrap(), 64).unwrap();
        vec![
            ("a prefix added", Nat64State::known([prefix])),
            ("incomplete", Nat64State::Incomplete(vec![prefix])),
        ]
    }

    /// Design 0007, "publication and checks" (a): a publication made while a
    /// lookup is in flight is the state its answers are judged against: the
    /// check reads the state once its answers are in hand.
    #[tokio::test]
    async fn a_publication_during_a_lookup_judges_its_answers() {
        for (kind, published) in refusing_publications() {
            let (publisher, handle) = Nat64Handle::channel(Nat64State::NONE);
            let asked = std::sync::Arc::new(tokio::sync::Notify::new());
            let release = std::sync::Arc::new(tokio::sync::Notify::new());
            let lookup = HeldLookup {
                answer: "2a00:1:2:3:a9:fea9:fe00:0".parse().unwrap(),
                asked: asked.clone(),
                release: release.clone(),
            };
            let resolver =
                GateResolver::new(Arc::new(lookup), NetworkCapability::new(), Some(handle));
            let resolving =
                tokio::spawn(async move { resolver.resolve_host("held.example").await });
            asked.notified().await;
            publisher.publish(published);
            release.notify_one();
            let result = resolving.await.unwrap();
            assert!(
                matches!(result, Err(ResolveRefused::AllRefused(_))),
                "{kind}: {result:?}"
            );
        }
        // The control: no publication, and the same answer passes.
        let (_publisher, handle) = Nat64Handle::channel(Nat64State::NONE);
        let release = std::sync::Arc::new(tokio::sync::Notify::new());
        let lookup = HeldLookup {
            answer: "2a00:1:2:3:a9:fea9:fe00:0".parse().unwrap(),
            asked: std::sync::Arc::new(tokio::sync::Notify::new()),
            release: release.clone(),
        };
        let resolver = GateResolver::new(Arc::new(lookup), NetworkCapability::new(), Some(handle));
        release.notify_one();
        assert!(resolver.resolve_host("held.example").await.is_ok());
    }

    /// (c): a lookup begun after a publication uses the new state.
    #[tokio::test]
    async fn a_lookup_begun_after_a_publication_uses_it() {
        let table = Table::with(&[("v6.example", Ok(vec!["2a00:1:2:3:a9:fea9:fe00:0"]))]);
        for (kind, published) in refusing_publications() {
            let (publisher, handle) = Nat64Handle::channel(Nat64State::NONE);
            let resolver = GateResolver::new(table.clone(), NetworkCapability::new(), Some(handle));
            assert!(resolver.resolve_host("v6.example").await.is_ok(), "{kind}");
            publisher.publish(published);
            assert!(
                matches!(
                    resolver.resolve_host("v6.example").await,
                    Err(ResolveRefused::AllRefused(_))
                ),
                "{kind}"
            );
        }
    }

    #[test]
    fn a_zoned_server_is_reached_at_its_zone_and_another_as_hickory_reaches_it() {
        let link_local: Ipv6Addr = "fe80::1".parse().unwrap();
        let zoned = Zoned {
            runtime: TokioRuntimeProvider::default(),
            zones: Arc::new([(link_local, 3), (link_local, 4)]),
            heard: Heard::default(),
        };
        assert_eq!(
            zoned.zoned(IpAddr::V6(link_local), 53),
            Some(SocketAddr::V6(SocketAddrV6::new(link_local, 53, 0, 3))),
            "the first zone given for its address"
        );
        for ip in ["fe80::2", "2001:db8::53", "192.0.2.53"] {
            assert_eq!(zoned.zoned(ip.parse().unwrap(), 53), None, "{ip}");
        }
        assert_eq!(Zoned::default().zoned(IpAddr::V6(link_local), 53), None);
    }

    /// A lookup through a zoned server's own connections (UDP, as hickory
    /// asks first) gets its answer: the server is `::1`, given a numeric
    /// zone, which loopback ignores, so a fixture on it answers whichever
    /// connections ask.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_lookup_through_a_zoned_servers_connections_is_answered() {
        use hickory_resolver::proto::op::{Message, OpCode};
        use hickory_resolver::proto::rr::rdata::A;
        use hickory_resolver::proto::rr::{RData, Record, RecordType};

        let socket = std::net::UdpSocket::bind("[::1]:0").unwrap();
        let port = socket.local_addr().unwrap().port();
        let asked = Arc::new(AtomicUsize::new(0));
        let counted = asked.clone();
        std::thread::spawn(move || {
            let mut buffer = [0u8; 1500];
            while let Ok((len, from)) = socket.recv_from(&mut buffer) {
                let Ok(request) = Message::from_vec(&buffer[..len]) else {
                    continue;
                };
                let Some(query) = request.queries.first().cloned() else {
                    continue;
                };
                counted.fetch_add(1, Ordering::SeqCst);
                let mut response = Message::response(request.metadata.id, OpCode::Query);
                response.metadata.recursion_desired = true;
                response.metadata.recursion_available = true;
                response.add_query(query.clone());
                if query.query_type() == RecordType::A {
                    response.add_answer(Record::from_rdata(
                        query.name().clone(),
                        60,
                        RData::A(A::new(192, 0, 2, 1)),
                    ));
                }
                let _ = socket.send_to(&response.to_vec().unwrap(), from);
            }
        });
        let dir = std::env::temp_dir().join(format!(
            "freedom-ipfs-net-zoned-{}-{:?}",
            std::process::id(),
            std::time::SystemTime::now()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("resolv.conf");
        std::fs::write(&path, "nameserver ::1%1\n").unwrap();
        let dns = DnsConfig::from_resolv_conf(&path).with_port(port);
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(dns.source(), &DnsSource::System);
        assert_eq!(
            dns.servers(),
            [SocketAddr::V6(SocketAddrV6::new(
                Ipv6Addr::LOCALHOST,
                port,
                0,
                1
            ))]
        );
        let answer = SharedDns::fixed(dns)
            .lookup()
            .lookup("zoned.example")
            .await
            .unwrap();
        assert!(
            answer.contains(&"192.0.2.1".parse::<IpAddr>().unwrap()),
            "{answer:?}"
        );
        assert!(asked.load(Ordering::SeqCst) > 0);
    }

    /// A resolv.conf with `contents`, parsed as the system's.
    #[cfg(unix)]
    fn parsed(name: &str, contents: &str) -> DnsConfig {
        let dir = std::env::temp_dir().join(format!(
            "freedom-ipfs-net-{name}-{}-{:?}",
            std::process::id(),
            std::time::SystemTime::now()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("resolv.conf");
        std::fs::write(&path, contents).unwrap();
        let dns = DnsConfig::from_resolv_conf(&path);
        let _ = std::fs::remove_dir_all(&dir);
        dns
    }

    /// The options hickory 0.26 changed are hickory 0.25's in every
    /// configuration built here: A then AAAA, 32 cached responses, and no
    /// EDNS(0) unless resolv.conf asks for it. A host's own keeps its.
    #[cfg(unix)]
    #[test]
    fn the_options_hickory_0_26_changed_are_0_25s() {
        let compatible = |options: &ResolverOpts, edns0: bool, what: &str| {
            assert_eq!(
                options.ip_strategy,
                LookupIpStrategy::Ipv4thenIpv6,
                "{what}"
            );
            assert_eq!(options.cache_size, 32, "{what}");
            assert_eq!(options.edns0, edns0, "{what}");
        };
        let system = parsed("options", "nameserver 192.0.2.53\n");
        assert_eq!(system.source(), &DnsSource::System);
        compatible(system.options(), false, "the system's");
        // resolv.conf's own options still apply.
        let edns = parsed(
            "options-edns0",
            "nameserver 192.0.2.53\noptions edns0 timeout:3 attempts:4\n",
        );
        compatible(edns.options(), true, "the system's, with edns0");
        assert_eq!(edns.options().timeout, std::time::Duration::from_secs(3));
        assert_eq!(edns.options().attempts, 4);
        let fallback = parsed("options-fallback", "search example.com\n");
        assert!(matches!(fallback.source(), DnsSource::Fallback(_)));
        compatible(fallback.options(), false, "the fallback");
        compatible(
            DnsConfig::cloudflare().options(),
            false,
            "the legacy policy's",
        );
        compatible(&compatible_options(), false, "compatible_options");
        // A host's own options are its own.
        let custom = DnsConfig::custom(ResolverConfig::default(), ResolverOpts::default());
        assert_eq!(
            custom.options().cache_size,
            ResolverOpts::default().cache_size
        );
    }

    /// A lookup over the system's configuration asks for A first, and for
    /// AAAA only when A gives nothing, with no EDNS(0) record: hickory 0.25's
    /// way, where 0.26's defaults ask both at once, with EDNS(0).
    #[cfg(unix)]
    #[tokio::test]
    async fn a_lookup_asks_a_then_aaaa_without_edns() {
        use hickory_resolver::proto::op::{Message, OpCode};
        use hickory_resolver::proto::rr::rdata::A;
        use hickory_resolver::proto::rr::{RData, Record, RecordType};

        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let port = socket.local_addr().unwrap().port();
        let asked = Arc::new(Mutex::new(Vec::new()));
        let recorded = asked.clone();
        std::thread::spawn(move || {
            let mut buffer = [0u8; 1500];
            while let Ok((len, from)) = socket.recv_from(&mut buffer) {
                let Ok(request) = Message::from_vec(&buffer[..len]) else {
                    continue;
                };
                let Some(query) = request.queries.first().cloned() else {
                    continue;
                };
                let name = query.name().to_ascii();
                recorded.lock().unwrap().push((
                    name.clone(),
                    query.query_type(),
                    request.edns.is_some(),
                ));
                let mut response = Message::response(request.metadata.id, OpCode::Query);
                response.metadata.recursion_desired = true;
                response.metadata.recursion_available = true;
                response.add_query(query.clone());
                if query.query_type() == RecordType::A && name == "v4.example." {
                    response.add_answer(Record::from_rdata(
                        query.name().clone(),
                        60,
                        RData::A(A::new(192, 0, 2, 1)),
                    ));
                }
                let _ = socket.send_to(&response.to_vec().unwrap(), from);
            }
        });
        let dns = parsed("a-then-aaaa", "nameserver 127.0.0.1\n").with_port(port);
        let lookup = SharedDns::fixed(dns).lookup();
        assert_eq!(
            lookup.lookup("v4.example").await.unwrap(),
            ["192.0.2.1".parse::<IpAddr>().unwrap()]
        );
        // A name with no A record: then AAAA, which has none either.
        assert!(lookup.lookup("none.example").await.is_err());
        assert_eq!(
            asked.lock().unwrap().clone(),
            [
                ("v4.example.".to_string(), RecordType::A, false),
                ("none.example.".to_string(), RecordType::A, false),
                ("none.example.".to_string(), RecordType::AAAA, false),
            ]
        );
    }

    /// A resolver's connections count every response its server sends, an
    /// answer, an NXDOMAIN and a SERVFAIL alike; a server that never
    /// answers counts nothing, however often it is asked.
    #[tokio::test]
    async fn a_resolver_counts_every_response_and_no_silence() {
        use hickory_resolver::proto::op::{Message, OpCode, ResponseCode};
        use hickory_resolver::proto::rr::rdata::A;
        use hickory_resolver::proto::rr::{RData, Record, RecordType};

        let server = |answers: bool| {
            let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            let port = socket.local_addr().unwrap().port();
            let asked = Arc::new(AtomicUsize::new(0));
            let counted = asked.clone();
            std::thread::spawn(move || {
                let mut buffer = [0u8; 1500];
                while let Ok((len, from)) = socket.recv_from(&mut buffer) {
                    let Ok(request) = Message::from_vec(&buffer[..len]) else {
                        continue;
                    };
                    let Some(query) = request.queries.first().cloned() else {
                        continue;
                    };
                    counted.fetch_add(1, Ordering::SeqCst);
                    if !answers {
                        continue;
                    }
                    let mut response = Message::response(request.metadata.id, OpCode::Query);
                    response.add_query(query.clone());
                    match query.name().to_ascii().as_str() {
                        "here.example." if query.query_type() == RecordType::A => {
                            response.add_answer(Record::from_rdata(
                                query.name().clone(),
                                60,
                                RData::A(A::new(192, 0, 2, 1)),
                            ));
                        }
                        "failing.example." => {
                            response.metadata.response_code = ResponseCode::ServFail;
                        }
                        _ => response.metadata.response_code = ResponseCode::NXDomain,
                    }
                    let _ = socket.send_to(&response.to_vec().unwrap(), from);
                }
            });
            let mut options = compatible_options();
            options.timeout = std::time::Duration::from_millis(200);
            options.attempts = 0;
            let config = DnsConfig::custom(
                ResolverConfig::from_parts(
                    None,
                    Vec::new(),
                    vec![NameServerConfig::udp(std::net::Ipv4Addr::LOCALHOST.into())],
                ),
                options,
            )
            .with_port(port);
            (config.heard_resolver().unwrap(), asked)
        };

        let ((resolver, heard), _) = server(true);
        let mut before = heard.count();
        assert_eq!(before, 0);
        for (name, answered) in [
            ("here.example.", true),
            ("absent.example.", false),
            ("failing.example.", false),
        ] {
            assert_eq!(resolver.lookup_ip(name).await.is_ok(), answered, "{name}");
            assert!(heard.count() > before, "{name}");
            before = heard.count();
        }

        let ((resolver, heard), asked) = server(false);
        for _ in 0..2 {
            assert!(resolver.lookup_ip("here.example.").await.is_err());
        }
        assert!(asked.load(Ordering::SeqCst) > 0);
        assert_eq!(heard.count(), 0);
    }

    #[test]
    fn its_texts_never_say_timeout() {
        for err in [
            ResolveRefused::Revoked(Revoked),
            ResolveRefused::Onion,
            ResolveRefused::Empty,
            ResolveRefused::AllRefused(AddressRefusal::Nat64Pending),
            ResolveRefused::AllRefused(AddressRefusal::NotGlobalUnicast),
        ] {
            let text = err.to_string().to_ascii_lowercase();
            assert!(
                !text.contains("timeout") && !text.contains("timed out"),
                "{text}"
            );
        }
    }
}
