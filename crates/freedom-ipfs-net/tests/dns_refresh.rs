//! The DNS configuration follows the system's while a network runs
//! (freedom-core #616; design 0007, "The resolver contract"): a change the
//! system's configuration makes reaches the gate's HTTP resolver and every
//! transport's lookups, a lookup under way finishes on the configuration
//! it started with, and a lookup that reaches no server reads the system's
//! again, once: one that fails so, or one its caller drops after its
//! servers stayed silent (freedom-core #629). Every test here but the
//! resolv.conf ones runs on Windows too, the system's own reader included.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, UdpSocket};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use freedom_ipfs_net::gate::{parse_url, ConfiguredTargets, Nat64State};
use freedom_ipfs_net::resolve::compatible_options;
use freedom_ipfs_net::transport::{SwarmTransport, Transports};
use freedom_ipfs_net::{
    Addresses, ClientConfig, DnsConfig, DnsEvent, DnsSource, Nat64Handle, Network, NetworkPolicy,
    Refresh, SharedDns, Timing,
};
use hickory_resolver::config::{NameServerConfig, ResolverConfig};
use hickory_resolver::proto::op::{Message, OpCode, ResponseCode};
use hickory_resolver::proto::rr::rdata::{A, TXT};
use hickory_resolver::proto::rr::{RData, Record, RecordType};
use libp2p::core::transport::{DialOpts, PortUse};
use libp2p::core::Endpoint;
use libp2p::identity::Keypair;
use libp2p::{Multiaddr, Transport};
use url::Url;

const PEER: &str = "12D3KooWAC7ALVECw2xQHccT3hSUcQU7pJ3hvwV77w1kEevC5kKG";
/// Names only the fixture servers answer.
const NAME: &str = "follows.example";
const HELD: &str = "held.follows.example";
const DNSADDR: &str = "peers.follows.example";
const NEVER: Duration = Duration::from_secs(3600);

fn doh() -> Url {
    Url::parse("https://dns.example/dns-query").unwrap()
}

fn multiaddr(text: &str) -> Multiaddr {
    text.parse()
        .unwrap_or_else(|err| panic!("{text} parses: {err}"))
}

/// A DNS server on a local UDP socket: it answers from a table, NXDOMAIN
/// otherwise, and records every query. Queries for a held name wait until
/// [`Dns::release`]; with `silent`, nothing is ever answered.
struct Dns {
    addr: SocketAddr,
    queries: Arc<Mutex<Vec<(String, RecordType)>>>,
    held: Arc<Mutex<Held>>,
    socket: UdpSocket,
    /// A scripted server's queries by message ID, and its answers.
    script: Arc<Mutex<Script>>,
}

/// What a scripted server ([`Dns::scripted`]) was asked, each query's
/// message ID and type in order, and, once it has sent its first answer,
/// that query's ID and type and how many queries had come by then.
#[derive(Default)]
struct Script {
    asked: Vec<(u16, RecordType)>,
    first_answer: Option<(u16, RecordType, usize)>,
}

#[derive(Default)]
struct Held {
    released: bool,
    waiting: Vec<(Vec<u8>, SocketAddr)>,
}

impl Dns {
    fn start(answers: HashMap<(String, RecordType), Vec<RData>>, held: &[&str]) -> Self {
        Self::serve(answers, held, false)
    }

    fn silent() -> Self {
        Self::serve(HashMap::new(), &[], true)
    }

    fn serve(
        answers: HashMap<(String, RecordType), Vec<RData>>,
        held_names: &[&str],
        silent: bool,
    ) -> Self {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = socket.local_addr().unwrap();
        let queries = Arc::new(Mutex::new(Vec::new()));
        let held = Arc::new(Mutex::new(Held::default()));
        let held_names: Vec<String> = held_names.iter().map(|name| name.to_string()).collect();
        let (recorded, holding, server) =
            (queries.clone(), held.clone(), socket.try_clone().unwrap());
        std::thread::spawn(move || {
            let mut buffer = [0u8; 1500];
            loop {
                let (len, from) = match server.recv_from(&mut buffer) {
                    Ok(received) => received,
                    // Windows reports an ICMP error from an earlier send
                    // on the next receive.
                    Err(_) => continue,
                };
                let Ok(request) = Message::from_vec(&buffer[..len]) else {
                    continue;
                };
                let Some(query) = request.queries.first().cloned() else {
                    continue;
                };
                let name = query.name().to_ascii().trim_end_matches('.').to_string();
                recorded
                    .lock()
                    .unwrap()
                    .push((name.clone(), query.query_type()));
                if silent {
                    continue;
                }
                let mut response = Message::response(request.metadata.id, OpCode::Query);
                response.metadata.recursion_desired = true;
                response.metadata.recursion_available = true;
                response.add_query(query.clone());
                match answers.get(&(name.clone(), query.query_type())) {
                    Some(records) => {
                        for rdata in records {
                            response.add_answer(Record::from_rdata(
                                query.name().clone(),
                                60,
                                rdata.clone(),
                            ));
                        }
                    }
                    None => response.metadata.response_code = ResponseCode::NXDomain,
                }
                let bytes = response.to_vec().unwrap();
                {
                    let mut held = holding.lock().unwrap();
                    if held_names.contains(&name) && !held.released {
                        held.waiting.push((bytes, from));
                        continue;
                    }
                }
                let _ = server.send_to(&bytes, from);
            }
        });
        Self {
            addr,
            queries,
            held,
            socket,
            script: Arc::default(),
        }
    }

    /// A server that answers each query as `reply` says, given the
    /// query's place among those it has received (0 for the first) and
    /// its type: after its delay, with its code, and for `NAME`'s A query
    /// with NOERROR, 127.0.0.1; or never.
    fn scripted(reply: impl Fn(usize, RecordType) -> Reply + Send + 'static) -> Self {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = socket.local_addr().unwrap();
        let queries = Arc::new(Mutex::new(Vec::new()));
        let script = Arc::new(Mutex::new(Script::default()));
        let (recorded, scripted, server) =
            (queries.clone(), script.clone(), socket.try_clone().unwrap());
        std::thread::spawn(move || {
            let mut buffer = [0u8; 1500];
            loop {
                let Ok((len, from)) = server.recv_from(&mut buffer) else {
                    continue;
                };
                let Ok(request) = Message::from_vec(&buffer[..len]) else {
                    continue;
                };
                let Some(query) = request.queries.first().cloned() else {
                    continue;
                };
                let name = query.name().to_ascii().trim_end_matches('.').to_string();
                recorded.lock().unwrap().push((name, query.query_type()));
                let id = request.metadata.id;
                let index = {
                    let mut script = scripted.lock().unwrap();
                    script.asked.push((id, query.query_type()));
                    script.asked.len() - 1
                };
                let Reply::After(delay, code) = reply(index, query.query_type()) else {
                    continue;
                };
                let mut response = Message::response(request.metadata.id, OpCode::Query);
                response.metadata.recursion_desired = true;
                response.metadata.recursion_available = true;
                response.metadata.response_code = code;
                response.add_query(query.clone());
                if code == ResponseCode::NoError && query.query_type() == RecordType::A {
                    response.add_answer(Record::from_rdata(
                        query.name().clone(),
                        60,
                        RData::A(A::new(127, 0, 0, 1)),
                    ));
                }
                let bytes = response.to_vec().unwrap();
                let kind = query.query_type();
                let (sender, answering) = (server.try_clone().unwrap(), scripted.clone());
                std::thread::spawn(move || {
                    std::thread::sleep(delay);
                    // Noted under the lock, so a query that comes after the
                    // answer is listed after it.
                    let mut script = answering.lock().unwrap();
                    let _ = sender.send_to(&bytes, from);
                    if script.first_answer.is_none() {
                        script.first_answer = Some((id, kind, script.asked.len()));
                    }
                });
            }
        });
        Self {
            addr,
            queries,
            held: Arc::new(Mutex::new(Held::default())),
            socket,
            script,
        }
    }

    /// The type of the first query of another record type that came after
    /// the first answer: a query the lookup made once the answered query
    /// had ended. A retransmission of the answered query, and hickory's own
    /// tries of it again, keep its type. The type, not the message ID, tells
    /// them apart: hickory picks each new query's ID at random, so the next
    /// query may reuse the answered one's once that has ended.
    fn asked_after_the_answer(&self) -> Option<RecordType> {
        let script = self.script.lock().unwrap();
        let (_, answered, count) = script.first_answer?;
        script.asked[count..]
            .iter()
            .find(|&&(_, kind)| kind != answered)
            .map(|&(_, kind)| kind)
    }

    fn script(&self) -> String {
        let script = self.script.lock().unwrap();
        format!("{:?}, first answer {:?}", script.asked, script.first_answer)
    }

    /// Its configuration with the resolver's default timeouts, as a
    /// resolv.conf with no `options` line gives them: 5 s a try, and two
    /// more tries.
    fn dns_with_default_timeouts(&self) -> DnsConfig {
        let config = self.dns(Duration::from_secs(5));
        assert_eq!(config.options().timeout, Duration::from_secs(5));
        assert_eq!(config.options().attempts, 2);
        config
    }

    /// Its configuration, with `timeout` per lookup, as a host gives one.
    fn dns(&self, timeout: Duration) -> DnsConfig {
        let mut server = NameServerConfig::udp_and_tcp(self.addr.ip());
        for connection in &mut server.connections {
            connection.port = self.addr.port();
        }
        let mut options = compatible_options();
        options.timeout = timeout;
        DnsConfig::custom(
            ResolverConfig::from_parts(None, Vec::new(), vec![server]),
            options,
        )
    }

    fn asked(&self, name: &str) -> usize {
        self.queries
            .lock()
            .unwrap()
            .iter()
            .filter(|(asked, _)| asked == name)
            .count()
    }

    /// Answers every held query, and every later one at once.
    fn release(&self) {
        let waiting = {
            let mut held = self.held.lock().unwrap();
            held.released = true;
            std::mem::take(&mut held.waiting)
        };
        for (bytes, to) in waiting {
            let _ = self.socket.send_to(&bytes, to);
        }
    }
}

/// How a scripted server answers one query.
#[derive(Clone, Copy)]
enum Reply {
    After(Duration, ResponseCode),
    Never,
}

/// The answers both fixture servers give: `NAME` and `HELD` on loopback,
/// and `DNSADDR`'s TXT record naming `NAME` at `port`.
fn answers(port: u16) -> HashMap<(String, RecordType), Vec<RData>> {
    let loopback = || vec![RData::A(A::new(127, 0, 0, 1))];
    HashMap::from([
        ((NAME.to_string(), RecordType::A), loopback()),
        ((HELD.to_string(), RecordType::A), loopback()),
        (
            (format!("_dnsaddr.{DNSADDR}"), RecordType::TXT),
            vec![RData::TXT(TXT::new(vec![format!(
                "dnsaddr=/dns4/{NAME}/tcp/{port}/p2p/{PEER}"
            )]))],
        ),
    ])
}

/// A listener that counts the connections it accepts; as an HTTP server,
/// it answers each request with 200 and closes the connection, so every
/// request resolves its name again.
struct Listener {
    port: u16,
    accepted: Arc<AtomicUsize>,
}

impl Listener {
    fn start(http: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepted = Arc::new(AtomicUsize::new(0));
        let counted = accepted.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                counted.fetch_add(1, Ordering::SeqCst);
                if !http {
                    continue;
                }
                std::thread::spawn(move || {
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                            break;
                        }
                    }
                    let _ = stream.write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                });
            }
        });
        Self { port, accepted }
    }

    fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }
}

async fn wait_until(limit: Duration, done: impl Fn() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + limit;
    while tokio::time::Instant::now() < deadline {
        if done() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    done()
}

/// Dials `addr` through `transport` until `canary` accepts a connection
/// (the handshake after it never completes), for at most `limit`: whether
/// it did.
async fn dial_reaches(
    transport: &mut SwarmTransport,
    addr: &str,
    canary: &Listener,
    limit: Duration,
) -> bool {
    let before = canary.accepted();
    let opts = DialOpts {
        role: Endpoint::Dialer,
        port_use: PortUse::New,
    };
    let Ok(dial) = transport.dial(multiaddr(addr), opts) else {
        return false;
    };
    let dialing = tokio::spawn(async move {
        let _ = dial.await;
    });
    let reached = wait_until(limit, || canary.accepted() > before).await;
    dialing.abort();
    reached
}

/// A reader of a system's configuration that gives what the test sets,
/// counting its reads.
#[derive(Clone)]
struct System {
    next: Arc<Mutex<DnsConfig>>,
    reads: Arc<AtomicUsize>,
    events: Arc<Mutex<Vec<DnsEvent>>>,
}

impl System {
    fn new(first: DnsConfig) -> Self {
        Self {
            next: Arc::new(Mutex::new(first)),
            reads: Arc::new(AtomicUsize::new(0)),
            events: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn follow(&self, timing: Timing) -> SharedDns {
        let (next, reads, events) = (self.next.clone(), self.reads.clone(), self.events.clone());
        SharedDns::following(
            move || {
                reads.fetch_add(1, Ordering::SeqCst);
                next.lock().unwrap().clone()
            },
            timing,
            move |event: &DnsEvent| events.lock().unwrap().push(event.clone()),
        )
    }

    fn set(&self, config: DnsConfig) {
        *self.next.lock().unwrap() = config;
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }
}

/// A `direct` network with checked addresses over `dns`, `targets`
/// configured so loopback reaches them alone.
fn network(dns: &SharedDns, targets: &[String]) -> Network {
    let mut configured = ConfiguredTargets::new();
    for url in targets {
        configured.add_url(&parse_url(url).unwrap()).unwrap();
    }
    Network::with_shared_dns(
        NetworkPolicy::direct(
            configured,
            doh(),
            Addresses::Checked(Nat64Handle::fixed(Nat64State::NONE)),
        )
        .unwrap(),
        dns.clone(),
    )
    .unwrap()
}

/// The system's configuration changes from server A to server B under a
/// running network, its transports built before the change. The next
/// lookup reads it (the interval is 0 here, every lookup's read due) and
/// asks B: through the gate's HTTP resolver, a `/dns4` dial through the
/// DHT's stack, a `/dns4/../ws` dial through Bitswap's WebSocket, and a
/// `/dnsaddr` expansion. A lookup that started on A before the change,
/// held there meanwhile, still finishes on A, and B never sees it.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_reaches_every_lookup_and_one_under_way_finishes_where_it_began() {
    let http = Listener::start(true);
    let canary = Listener::start(false);
    let first = Dns::start(answers(canary.port), &[HELD]);
    let second = Dns::start(answers(canary.port), &[]);
    // A's held lookup may wait while everything else runs.
    let system = System::new(first.dns(Duration::from_secs(30)));
    let dns = system.follow(Timing {
        interval: Duration::ZERO,
        failure_gap: NEVER,
        ..Timing::default()
    });
    let network = network(
        &dns,
        &[
            format!("http://{NAME}:{}/", http.port),
            format!("http://{HELD}:{}/", http.port),
            format!("http://127.0.0.1:{}/", canary.port),
        ],
    );
    let client = network.http_client(ClientConfig::new(Duration::from_secs(30), 0));
    let keypair = Keypair::generate_ed25519();
    let transports = Transports::new(&network);
    let mut dht = transports.dht(&keypair).unwrap();
    let mut bitswap = transports.bitswap(&keypair).unwrap();
    let port = canary.port;
    let dns4 = format!("/dns4/{NAME}/tcp/{port}/p2p/{PEER}");
    let ws = format!("/dns4/{NAME}/tcp/{port}/ws/p2p/{PEER}");
    let dnsaddr = format!("/dnsaddr/{DNSADDR}/p2p/{PEER}");
    let limit = Duration::from_secs(5);

    // Before the change: A.
    let get = |name: &str| client.get(format!("http://{name}:{}/", http.port)).send();
    assert_eq!(get(NAME).await.unwrap().status().as_u16(), 200);
    assert!(dial_reaches(&mut dht, &dns4, &canary, limit).await);
    assert!(first.asked(NAME) > 0);
    assert_eq!(second.asked(NAME), 0);

    // A lookup on A, held there.
    let held = {
        let request = client.get(format!("http://{HELD}:{}/", http.port));
        tokio::spawn(async move { request.send().await })
    };
    assert!(wait_until(limit, || first.asked(HELD) > 0).await);

    // The system's configuration changes.
    system.set(second.dns(Duration::from_secs(5)));
    assert_eq!(get(NAME).await.unwrap().status().as_u16(), 200);
    assert!(second.asked(NAME) > 0, "the HTTP lookup asked B");
    assert_eq!(dns.generation(), 1);
    assert_eq!(
        system.events.lock().unwrap().clone(),
        [DnsEvent::Changed {
            servers: 1,
            generation: 1
        }]
    );
    for (stack, addr) in [("dht", &dns4), ("bitswap", &ws), ("dht", &dnsaddr)] {
        let transport = if stack == "dht" {
            &mut dht
        } else {
            &mut bitswap
        };
        let before = second.queries.lock().unwrap().len();
        assert!(
            dial_reaches(transport, addr, &canary, limit).await,
            "{addr}"
        );
        assert!(
            second.queries.lock().unwrap().len() > before,
            "{addr}: B wasn't asked"
        );
    }
    assert!(second.asked(&format!("_dnsaddr.{DNSADDR}")) > 0);
    let asked_first = first.asked(NAME);

    // The lookup under way still finishes on A.
    assert!(!held.is_finished());
    first.release();
    let response = tokio::time::timeout(limit, held)
        .await
        .expect("the held lookup finishes")
        .unwrap()
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    assert_eq!(second.asked(HELD), 0, "B never saw the held lookup");
    assert_eq!(first.asked(NAME), asked_first, "A was asked nothing new");
}

/// A lookup whose every server times out reads the system's configuration
/// again at once (the interval is an hour here, so nothing else reads it),
/// and the next lookup takes what it read.
#[tokio::test(flavor = "multi_thread")]
async fn a_lookup_that_reaches_no_server_reads_the_configuration_again() {
    let http = Listener::start(true);
    let silent = Dns::silent();
    let answering = Dns::start(answers(0), &[]);
    let system = System::new(silent.dns(Duration::from_millis(500)));
    let dns = system.follow(Timing {
        interval: NEVER,
        failure_gap: NEVER,
        ..Timing::default()
    });
    let network = network(&dns, &[format!("http://{NAME}:{}/", http.port)]);
    let client = network.http_client(ClientConfig::new(Duration::from_secs(10), 0));
    let get = || client.get(format!("http://{NAME}:{}/", http.port)).send();

    // The system's configuration changed; nothing has read it yet.
    system.set(answering.dns(Duration::from_secs(5)));
    assert!(get().await.is_err());
    assert!(silent.asked(NAME) > 0);
    assert!(
        wait_until(Duration::from_secs(5), || dns.generation() == 1).await,
        "the failure read the configuration again"
    );
    assert_eq!(system.reads(), 2);
    assert_eq!(get().await.unwrap().status().as_u16(), 200);
    assert!(answering.asked(NAME) > 0);
}

/// So does a libp2p dial whose lookup reaches no server: a `/dns4` name
/// through the DHT's DNS layer, and a `/dnsaddr` through the outer gate's
/// expansion. The next dial takes what was read.
#[tokio::test(flavor = "multi_thread")]
async fn a_dial_that_reaches_no_server_reads_the_configuration_again() {
    let canary = Listener::start(false);
    let silent = Dns::silent();
    let answering = Dns::start(answers(canary.port), &[]);
    let keypair = Keypair::generate_ed25519();
    let limit = Duration::from_secs(5);
    for addr in [
        format!("/dns4/{NAME}/tcp/{}/p2p/{PEER}", canary.port),
        format!("/dnsaddr/{DNSADDR}/p2p/{PEER}"),
    ] {
        let system = System::new(silent.dns(Duration::from_millis(300)));
        let dns = system.follow(Timing {
            interval: NEVER,
            failure_gap: NEVER,
            ..Timing::default()
        });
        let network = network(&dns, &[format!("http://127.0.0.1:{}/", canary.port)]);
        let mut dht = Transports::new(&network).dht(&keypair).unwrap();
        system.set(answering.dns(Duration::from_secs(5)));
        assert!(!dial_reaches(&mut dht, &addr, &canary, Duration::from_secs(2)).await);
        assert!(
            wait_until(limit, || dns.generation() == 1).await,
            "{addr}: the failure read the configuration again"
        );
        assert_eq!(system.reads(), 2, "{addr}");
        assert!(
            dial_reaches(&mut dht, &addr, &canary, limit).await,
            "{addr}"
        );
    }
}

/// However many lookups reach no server, failures read the configuration
/// once per gap, and a read that changes nothing reads nothing more: never
/// a loop.
#[tokio::test(flavor = "multi_thread")]
async fn failures_read_once_per_gap_and_never_loop() {
    let http = Listener::start(true);
    let silent = Dns::silent();
    let system = System::new(silent.dns(Duration::from_millis(300)));
    let dns = system.follow(Timing {
        interval: NEVER,
        failure_gap: NEVER,
        ..Timing::default()
    });
    let network = network(&dns, &[format!("http://{NAME}:{}/", http.port)]);
    let client = network.http_client(ClientConfig::new(Duration::from_secs(10), 0));
    for _ in 0..3 {
        assert!(client
            .get(format!("http://{NAME}:{}/", http.port))
            .send()
            .await
            .is_err());
    }
    assert!(wait_until(Duration::from_secs(2), || system.reads() == 2).await);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(system.reads(), 2, "one read for every failure in the gap");
    assert_eq!(dns.generation(), 0);
}

/// The default timing, but no read on a timer.
fn on_failures_alone() -> Timing {
    Timing {
        interval: NEVER,
        ..Timing::default()
    }
}

/// freedom-core #629: with the resolver's default timeouts, a lookup
/// through a silent server outlives a caller's 10 s (the delegated routing
/// request's), and the caller drops it before it fails. Dropped then, its
/// servers silent past the silence (3 s), it reads the configuration
/// again, and the next lookup takes what it read. A caller that gives up
/// within the silence reads nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_lookup_dropped_after_its_servers_stayed_silent_reads_the_configuration_again() {
    let http = Listener::start(true);
    let silent = Dns::silent();
    let answering = Dns::start(answers(0), &[]);
    let system = System::new(silent.dns_with_default_timeouts());
    let dns = system.follow(on_failures_alone());
    let url = format!("http://{NAME}:{}/", http.port);
    let network = network(&dns, std::slice::from_ref(&url));
    system.set(answering.dns_with_default_timeouts());

    let quick = network.http_client(ClientConfig::new(Duration::from_secs(1), 0));
    assert!(quick.get(&url).send().await.is_err());
    assert!(silent.asked(NAME) > 0);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(system.reads(), 1, "a lookup dropped within the silence");

    let client = network.http_client(ClientConfig::new(Duration::from_secs(10), 0));
    let started = Instant::now();
    let request = {
        let request = client.get(&url);
        tokio::spawn(async move { request.send().await })
    };
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(
        system.reads(),
        1,
        "past the silence, the lookup is still under way"
    );
    assert!(request.await.unwrap().is_err());
    let took = started.elapsed();
    assert!(
        took >= Duration::from_millis(9500) && took < Duration::from_secs(13),
        "the caller dropped it: {took:?}"
    );
    assert!(
        wait_until(Duration::from_secs(2), || dns.generation() == 1).await,
        "the dropped lookup read the configuration again"
    );
    assert_eq!(system.reads(), 2);
    assert_eq!(
        client.get(&url).send().await.unwrap().status().as_u16(),
        200
    );
    assert!(answering.asked(NAME) > 0);
}

/// A server that answers, however slowly and with whatever error, was
/// reached. It answers a lookup's first query (A) with NXDOMAIN or
/// SERVFAIL after 4 s, and holds every later query unanswered. A then AAAA
/// asks for AAAA once the A query has ended: at once after the NXDOMAIN;
/// after the SERVFAIL, once hickory's two more tries of A (the same
/// message, held) have timed out. When that AAAA query has come, the lookup
/// heard the answer, is still under way (its AAAA held), and has run past
/// the 3 s silence: its caller drops it then. Nothing reads the
/// configuration.
#[tokio::test(flavor = "multi_thread")]
async fn a_lookup_a_server_answered_with_an_error_reads_nothing_when_dropped() {
    let http = Listener::start(true);
    let answering = Arc::new(Dns::start(answers(0), &[]));
    let mut checks = Vec::new();
    for code in [ResponseCode::NXDomain, ResponseCode::ServFail] {
        let answering = answering.clone();
        let port = http.port;
        checks.push(tokio::spawn(async move {
            let slow = Dns::scripted(move |index, _| match index {
                0 => Reply::After(Duration::from_secs(4), code),
                _ => Reply::Never,
            });
            let system = System::new(slow.dns_with_default_timeouts());
            let dns = system.follow(on_failures_alone());
            let url = format!("http://{NAME}:{port}/");
            let network = network(&dns, std::slice::from_ref(&url));
            system.set(answering.dns_with_default_timeouts());
            // The test drops the request; the client's own deadline is far.
            let client = network.http_client(ClientConfig::new(Duration::from_secs(60), 0));
            let started = Instant::now();
            let request = {
                let request = client.get(&url);
                tokio::spawn(async move { request.send().await })
            };
            assert!(
                wait_until(Duration::from_secs(30), || slow
                    .asked_after_the_answer()
                    .is_some())
                .await,
                "{code}: no new query after the answer: {}",
                slow.script()
            );
            assert!(!request.is_finished(), "{code}: the lookup went on");
            let ran = started.elapsed();
            request.abort();
            let _ = request.await;
            assert!(ran >= Duration::from_secs(4), "{code}: dropped at {ran:?}");
            assert_eq!(
                slow.asked_after_the_answer(),
                Some(RecordType::AAAA),
                "{code}: {}",
                slow.script()
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(system.reads(), 1, "{code}");
            assert_eq!(dns.generation(), 0, "{code}");
        }));
    }
    for check in checks {
        check.await.unwrap();
    }
}

/// A slow resolver still works: one that answers after 4 s, within
/// hickory's default 5 s, gives the answer the request uses, and nothing
/// reads the configuration.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_server_that_answers_is_used_and_reads_nothing() {
    let http = Listener::start(true);
    let slow = Dns::scripted(|_, kind| match kind {
        RecordType::A => Reply::After(Duration::from_secs(4), ResponseCode::NoError),
        _ => Reply::Never,
    });
    let system = System::new(slow.dns_with_default_timeouts());
    let dns = system.follow(on_failures_alone());
    let url = format!("http://{NAME}:{}/", http.port);
    let network = network(&dns, std::slice::from_ref(&url));
    let client = network.http_client(ClientConfig::new(Duration::from_secs(10), 0));
    let started = Instant::now();
    let response = client.get(&url).send().await.unwrap();
    assert_eq!(response.status().as_u16(), 200);
    assert!(started.elapsed() >= Duration::from_secs(4));
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(system.reads(), 1);
}

/// Lookups dropped one after another past the silence read once per gap
/// (5 s): four dropped 1 s apart read once, and one dropped past the gap
/// reads again. The configuration doesn't change, so only the gap holds
/// them back.
#[tokio::test(flavor = "multi_thread")]
async fn drops_read_once_per_gap() {
    let http = Listener::start(true);
    let silent = Dns::silent();
    let system = System::new(silent.dns_with_default_timeouts());
    let dns = system.follow(on_failures_alone());
    let url = format!("http://{NAME}:{}/", http.port);
    let network = network(&dns, std::slice::from_ref(&url));
    let client = network.http_client(ClientConfig::new(Duration::from_millis(3500), 0));
    let started = Instant::now();
    let mut requests = Vec::new();
    for _ in 0..4 {
        let request = client.get(&url);
        requests.push(tokio::spawn(async move { request.send().await }));
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    for request in requests {
        assert!(request.await.unwrap().is_err());
    }
    assert!(started.elapsed() < Duration::from_secs(8), "within one gap");
    assert_eq!(system.reads(), 2, "one read for four drops");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(client.get(&url).send().await.is_err());
    assert!(wait_until(Duration::from_secs(2), || system.reads() == 3).await);
    assert_eq!(dns.generation(), 0);
}

/// So does a libp2p dial whose lookup the dial drops after its servers
/// stayed silent: a `/dns4` name through the DHT's DNS layer, and a
/// `/dnsaddr` through the outer gate's expansion, each dial given up after
/// 4 s. The next dial takes what was read.
#[tokio::test(flavor = "multi_thread")]
async fn a_dial_dropped_after_its_servers_stayed_silent_reads_the_configuration_again() {
    let canary = Listener::start(false);
    let silent = Dns::silent();
    let answering = Dns::start(answers(canary.port), &[]);
    let keypair = Keypair::generate_ed25519();
    for addr in [
        format!("/dns4/{NAME}/tcp/{}/p2p/{PEER}", canary.port),
        format!("/dnsaddr/{DNSADDR}/p2p/{PEER}"),
    ] {
        let system = System::new(silent.dns_with_default_timeouts());
        let dns = system.follow(on_failures_alone());
        let network = network(&dns, &[format!("http://127.0.0.1:{}/", canary.port)]);
        let mut dht = Transports::new(&network).dht(&keypair).unwrap();
        system.set(answering.dns_with_default_timeouts());
        assert!(!dial_reaches(&mut dht, &addr, &canary, Duration::from_secs(4)).await);
        assert!(
            wait_until(Duration::from_secs(2), || dns.generation() == 1).await,
            "{addr}: the dropped lookup read the configuration again"
        );
        assert_eq!(system.reads(), 2, "{addr}");
        assert!(
            dial_reaches(&mut dht, &addr, &canary, Duration::from_secs(5)).await,
            "{addr}"
        );
    }
}

/// The system's own reader (on Unix, `/etc/resolv.conf`; on Windows, the
/// adapters' servers, as hickory reads them) reads again and finds the
/// same configuration: what a confined process does every 30 s.
#[test]
fn the_systems_reader_reads_again() {
    let dns = SharedDns::system();
    assert!(dns.follows());
    assert_eq!(dns.current().source(), &DnsSource::System);
    assert!(!dns.current().servers().is_empty());
    assert_eq!(dns.refresh(), Refresh::Unchanged);
    assert_eq!(dns.generation(), 0);
}

/// A resolv.conf read as the system's: rewritten in place and replaced by
/// a rename, each change is taken; once it can't be read, the configuration
/// is kept, and that is heard once.
#[cfg(unix)]
#[test]
fn a_resolv_conf_is_followed_and_kept_once_unreadable() {
    use freedom_ipfs_net::DnsFallback;

    let dir = std::env::temp_dir().join(format!(
        "freedom-ipfs-net-dns-refresh-{}-{:?}",
        std::process::id(),
        std::time::SystemTime::now()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("resolv.conf");
    std::fs::write(&path, "nameserver 192.0.2.1\n").unwrap();
    let events = Arc::new(Mutex::new(Vec::new()));
    let (read, heard) = (path.clone(), events.clone());
    let dns = SharedDns::following(
        move || DnsConfig::from_resolv_conf(&read),
        Timing::default(),
        move |event: &DnsEvent| heard.lock().unwrap().push(event.clone()),
    );
    let servers = |dns: &SharedDns| dns.current().servers();
    assert_eq!(servers(&dns), ["192.0.2.1:53".parse().unwrap()]);

    // Rewritten in place.
    std::fs::write(&path, "nameserver 192.0.2.2\nnameserver 192.0.2.3\n").unwrap();
    assert_eq!(
        dns.refresh(),
        Refresh::Changed {
            servers: 2,
            generation: 1
        }
    );
    // Replaced by a rename, as NetworkManager writes it.
    let next = dir.join("resolv.conf.next");
    std::fs::write(&next, "nameserver 192.0.2.4\n").unwrap();
    std::fs::rename(&next, &path).unwrap();
    assert_eq!(
        dns.refresh(),
        Refresh::Changed {
            servers: 1,
            generation: 2
        }
    );
    // Gone: kept, heard once.
    std::fs::remove_file(&path).unwrap();
    for _ in 0..3 {
        assert!(matches!(
            dns.refresh(),
            Refresh::Kept(DnsFallback::Unreadable(_))
        ));
    }
    assert_eq!(servers(&dns), ["192.0.2.4:53".parse().unwrap()]);
    assert_eq!(dns.current().source(), &DnsSource::System);
    let _ = std::fs::remove_dir_all(&dir);
    let events = events.lock().unwrap().clone();
    assert_eq!(events.len(), 3, "{events:?}");
    assert!(matches!(
        events[2],
        DnsEvent::Kept(DnsFallback::Unreadable(_))
    ));
}
