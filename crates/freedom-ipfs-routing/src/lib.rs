use cid::Cid;
use freedom_ipfs_namesys::{
    better_ipns_record, ipns_dht_record_key, verify_ipns_record, IpnsRecord, IpnsResolver,
    NamesysError,
};
use freedom_ipfs_net::gate::classify_dialed;
use freedom_ipfs_net::transport::Transports;
use freedom_ipfs_net::{ClientConfig, DialPolicy, HttpClient, HttpError, Network};
use futures::stream::FuturesUnordered;
use futures::StreamExt;
use libp2p::kad::{
    self, store::MemoryStore, store::RecordStore, GetProvidersOk, GetRecordError, GetRecordOk,
    QueryResult,
};
use libp2p::multiaddr::Protocol;
use libp2p::swarm::{NetworkBehaviour, SwarmEvent};
use libp2p::{connection_limits, identify, ping, Multiaddr, PeerId, SwarmBuilder};
use serde::Deserialize;
use std::collections::HashSet;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;
use url::Url;

pub const DEFAULT_DELEGATED_ROUTER: &str = "https://delegated-ipfs.dev/routing/v1";
pub const DEFAULT_DHT_QUERY_TIMEOUT: Duration = Duration::from_secs(25);
pub const DEFAULT_MAX_DHT_PROVIDERS: usize = 32;
const DEFAULT_DELEGATED_ROUTING_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_DELEGATED_ROUTING_RESPONSE_BYTES: usize = 1024 * 1024;
const MAX_DELEGATED_ROUTING_PROVIDERS: usize = 64;
const STREAMING_DELEGATED_HTTP_PROVIDER_TARGET: usize = 3;
const STREAMING_DELEGATED_FIRST_HTTP_PROVIDER_GRACE: Duration = Duration::from_millis(100);
const STREAMING_DELEGATED_DIRECT_BITSWAP_PROVIDER_TARGET: usize = 4;
const STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET_GRACE: Duration = Duration::from_millis(125);
const ENABLE_STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET_ENV: &str =
    "FREEDOM_IPFS_ENABLE_STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET";
const STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET_MIN_ELAPSED_ENV: &str =
    "FREEDOM_IPFS_STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET_MIN_ELAPSED_MS";
const LAB_DROP_HTTP_PROVIDERS_FOR_CIDS_ENV: &str = "FREEDOM_IPFS_LAB_DROP_HTTP_PROVIDERS_FOR_CIDS";
const SINGLE_DELEGATED_ENDPOINT_SELF_HEDGE_AFTER: Duration = Duration::from_millis(750);
const SINGLE_DELEGATED_SELF_HEDGE_AFTER_MS_ENV: &str =
    "FREEDOM_IPFS_SINGLE_DELEGATED_SELF_HEDGE_AFTER_MS";
const DISABLE_SINGLE_DELEGATED_SELF_HEDGE_ENV: &str =
    "FREEDOM_IPFS_DISABLE_SINGLE_DELEGATED_SELF_HEDGE";
const MIN_DELEGATED_BITSWAP_PROVIDER_DIVERSITY: usize = 2;
const LOW_DIVERSITY_DELEGATED_MERGE_TIMEOUT: Duration = Duration::from_millis(750);
const LOW_DIVERSITY_DHT_FALLBACK_TIMEOUT: Duration = Duration::from_millis(250);
const EMPTY_DELEGATED_PROVIDER_RETRY_DELAY: Duration = Duration::from_millis(100);
const LAB_SKIP_LOW_DIVERSITY_DHT_FOR_SINGLE_WSS_ENV: &str =
    "FREEDOM_IPFS_LAB_SKIP_LOW_DIVERSITY_DHT_FOR_SINGLE_WSS";
const DHT_CONNECTION_TIMEOUT: Duration = Duration::from_secs(10);
const DHT_IDLE_CONNECTION_TIMEOUT: Duration = Duration::from_secs(20);
const DHT_MAX_PENDING_OUTGOING_CONNECTIONS: u32 = 8;
const DHT_MAX_ESTABLISHED_CONNECTIONS: u32 = 16;
const DEFAULT_BOOTSTRAP_PEERS: &[&str] = &[
    "/dnsaddr/sg1.bootstrap.libp2p.io/p2p/QmcZf59bWwK5XFi76CZX8cbJ4BhTzzA3gU1ZjYZcYW3dwt",
    "/dnsaddr/sv15.bootstrap.libp2p.io/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN",
    "/dnsaddr/am6.bootstrap.libp2p.io/p2p/QmbLHAnMoJPWSCR5Zhtx6BHJX9KiKNN6tpvbUcqanj75Nb",
    "/dnsaddr/ny5.bootstrap.libp2p.io/p2p/QmQCU2EcMqAqQPR2i9bChDtGNJchTbq5TbXJJ16u19uLTa",
    "/dnsaddr/va1.bootstrap.libp2p.io/p2p/12D3KooWKnDdG3iXw9eTFijk3EWSunZcFi54Zka4wmtqtt6rPxc8",
];

#[derive(Debug, Error)]
pub enum RoutingError {
    #[error("http: {0}")]
    Http(#[from] reqwest::Error),
    /// The request wasn't sent: the network's capability is revoked, or
    /// its client couldn't be built.
    #[error("http: {0}")]
    Network(HttpError),
    #[error("invalid router response: {0}")]
    InvalidResponse(String),
    /// No longer produced: an address no provider URL can be built from adds
    /// no URL ([`Provider::from_parts`]).
    #[error("invalid provider url: {0}")]
    InvalidProviderUrl(String),
    #[error("dht: {0}")]
    Dht(String),
}

pub type Result<T> = std::result::Result<T, RoutingError>;

impl From<HttpError> for RoutingError {
    fn from(err: HttpError) -> Self {
        match err {
            HttpError::Http(err) => Self::Http(err),
            other => Self::Network(other),
        }
    }
}

/// The delegated routing client's configuration: a 10 s timeout, and
/// reqwest's default redirects.
pub const HTTP_CLIENT_CONFIG: ClientConfig = ClientConfig::new(
    DEFAULT_DELEGATED_ROUTING_TIMEOUT,
    ClientConfig::REQWEST_DEFAULT_REDIRECTS,
);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Provider {
    pub id: Option<String>,
    pub addrs: Vec<String>,
    pub http_urls: Vec<Url>,
}

impl Provider {
    /// A provider record's peer and addresses, with the base URL of each
    /// address that is an HTTP provider's.
    ///
    /// It no longer fails: an address no URL can be built from (not one of
    /// the shapes the node dials, or no valid host) adds no URL, and the
    /// provider keeps its other addresses. The `Result` stays for callers.
    pub fn from_parts(id: Option<String>, addrs: Vec<String>) -> Result<Self> {
        let http_urls = addrs
            .iter()
            .filter_map(|addr| http_url_from_multiaddr(addr))
            .collect();
        Ok(Self {
            id,
            addrs,
            http_urls,
        })
    }
}

fn lab_drop_http_providers_for_cid(cid: &Cid, providers: Vec<Provider>) -> Vec<Provider> {
    let env_value = std::env::var_os(LAB_DROP_HTTP_PROVIDERS_FOR_CIDS_ENV);
    lab_drop_http_providers_for_cid_with_env_value(
        cid,
        providers,
        env_value.as_deref().and_then(|value| value.to_str()),
    )
}

fn lab_drop_http_providers_for_cid_with_env_value(
    cid: &Cid,
    mut providers: Vec<Provider>,
    env_value: Option<&str>,
) -> Vec<Provider> {
    if !lab_drop_http_providers_for_cid_from_env_value(cid, env_value) {
        return providers;
    }
    let dropped_http_provider_count: usize = providers
        .iter()
        .map(|provider| provider.http_urls.len())
        .sum();
    if dropped_http_provider_count == 0 {
        return providers;
    }
    for provider in &mut providers {
        provider.http_urls.clear();
    }
    tracing::info!(
        phase = "lab_http_provider_drop",
        cid = %cid,
        provider_count = providers.len(),
        dropped_http_provider_count,
        env = LAB_DROP_HTTP_PROVIDERS_FOR_CIDS_ENV
    );
    providers
}

fn lab_drop_http_providers_for_cid_from_env_value(cid: &Cid, env_value: Option<&str>) -> bool {
    let cid = cid.to_string();
    env_value
        .into_iter()
        .flat_map(|value| value.split(|ch: char| ch == ',' || ch == ';' || ch.is_whitespace()))
        .any(|value| {
            let value = value.trim();
            value == "*" || value == cid
        })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RoutingStats {
    pub delegated_provider_lookups: u64,
    pub delegated_provider_results: u64,
    pub delegated_provider_errors: u64,
    pub dht_provider_lookups: u64,
    pub dht_provider_results: u64,
    pub dht_provider_errors: u64,
}

#[derive(Debug, Clone, Default)]
pub struct RoutingStatsHandle {
    inner: Arc<RoutingStatsInner>,
}

#[derive(Debug, Default)]
struct RoutingStatsInner {
    delegated_provider_lookups: AtomicU64,
    delegated_provider_results: AtomicU64,
    delegated_provider_errors: AtomicU64,
    dht_provider_lookups: AtomicU64,
    dht_provider_results: AtomicU64,
    dht_provider_errors: AtomicU64,
}

impl RoutingStatsHandle {
    pub fn snapshot(&self) -> RoutingStats {
        RoutingStats {
            delegated_provider_lookups: self
                .inner
                .delegated_provider_lookups
                .load(Ordering::Relaxed),
            delegated_provider_results: self
                .inner
                .delegated_provider_results
                .load(Ordering::Relaxed),
            delegated_provider_errors: self.inner.delegated_provider_errors.load(Ordering::Relaxed),
            dht_provider_lookups: self.inner.dht_provider_lookups.load(Ordering::Relaxed),
            dht_provider_results: self.inner.dht_provider_results.load(Ordering::Relaxed),
            dht_provider_errors: self.inner.dht_provider_errors.load(Ordering::Relaxed),
        }
    }

    fn record_delegated_lookup(&self) {
        self.inner
            .delegated_provider_lookups
            .fetch_add(1, Ordering::Relaxed);
    }

    fn record_delegated_result(&self, provider_count: usize) {
        self.inner
            .delegated_provider_results
            .fetch_add(provider_count as u64, Ordering::Relaxed);
    }

    fn record_delegated_error(&self) {
        self.inner
            .delegated_provider_errors
            .fetch_add(1, Ordering::Relaxed);
    }

    fn record_dht_lookup(&self) {
        self.inner
            .dht_provider_lookups
            .fetch_add(1, Ordering::Relaxed);
    }

    fn record_dht_result(&self, provider_count: usize) {
        self.inner
            .dht_provider_results
            .fetch_add(provider_count as u64, Ordering::Relaxed);
    }

    fn record_dht_error(&self) {
        self.inner
            .dht_provider_errors
            .fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Debug, Clone)]
pub enum ProviderRoutingClient {
    Offline,
    Delegated(DelegatedRoutingClient),
    Auto(AutoRoutingClient),
    LightDht(LightDhtClient),
    Observed {
        inner: Box<ProviderRoutingClient>,
        stats: RoutingStatsHandle,
    },
}

impl ProviderRoutingClient {
    /// Whether the client asks nobody: offline routing, observed or not.
    pub fn is_offline(&self) -> bool {
        match self {
            Self::Offline => true,
            Self::Observed { inner, .. } => inner.is_offline(),
            Self::Delegated(_) | Self::Auto(_) | Self::LightDht(_) => false,
        }
    }

    pub async fn providers(&self, cid: &Cid) -> Result<Vec<Provider>> {
        let providers = match self {
            Self::Offline => Ok(Vec::new()),
            Self::Delegated(client) => client.providers(cid).await,
            Self::Auto(client) => client.providers(cid).await,
            Self::LightDht(client) => client.providers(cid).await,
            Self::Observed { inner, stats } => inner.providers_with_stats(cid, stats).await,
        }?;
        Ok(lab_drop_http_providers_for_cid(cid, providers))
    }

    pub fn with_stats(self, stats: RoutingStatsHandle) -> Self {
        match self {
            Self::Observed { inner, .. } => Self::Observed { inner, stats },
            other => Self::Observed {
                inner: Box::new(other),
                stats,
            },
        }
    }

    async fn providers_with_stats(
        &self,
        cid: &Cid,
        stats: &RoutingStatsHandle,
    ) -> Result<Vec<Provider>> {
        match self {
            Self::Offline => Ok(Vec::new()),
            Self::Delegated(client) => {
                stats.record_delegated_lookup();
                match client.providers(cid).await {
                    Ok(providers) => {
                        stats.record_delegated_result(providers.len());
                        Ok(providers)
                    }
                    Err(err) => {
                        stats.record_delegated_error();
                        Err(err)
                    }
                }
            }
            Self::Auto(client) => client.providers_with_stats(cid, Some(stats)).await,
            Self::LightDht(client) => {
                stats.record_dht_lookup();
                match client.providers(cid).await {
                    Ok(providers) => {
                        stats.record_dht_result(providers.len());
                        Ok(providers)
                    }
                    Err(err) => {
                        stats.record_dht_error();
                        Err(err)
                    }
                }
            }
            Self::Observed { .. } => Err(RoutingError::InvalidResponse(
                "nested observed routing clients are unsupported".into(),
            )),
        }
    }
}

impl From<DelegatedRoutingClient> for ProviderRoutingClient {
    fn from(client: DelegatedRoutingClient) -> Self {
        Self::Delegated(client)
    }
}

impl From<AutoRoutingClient> for ProviderRoutingClient {
    fn from(client: AutoRoutingClient) -> Self {
        Self::Auto(client)
    }
}

impl From<LightDhtClient> for ProviderRoutingClient {
    fn from(client: LightDhtClient) -> Self {
        Self::LightDht(client)
    }
}

#[derive(Debug, Clone)]
pub struct DelegatedRoutingClient {
    endpoints: Vec<String>,
    client: HttpClient,
}

impl Default for DelegatedRoutingClient {
    fn default() -> Self {
        Self::new(DEFAULT_DELEGATED_ROUTER)
    }
}

impl DelegatedRoutingClient {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self::with_endpoints([endpoint])
    }

    pub fn with_endpoints<I, S>(endpoints: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::with_endpoints_and_client(endpoints, HttpClient::legacy(HTTP_CLIENT_CONFIG))
    }

    /// A client for `endpoints` that sends through `client`: a network's
    /// client for [`HTTP_CLIENT_CONFIG`], whose capability every lookup asks.
    pub fn with_endpoints_and_client<I, S>(endpoints: I, client: HttpClient) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut endpoints = endpoints
            .into_iter()
            .map(|endpoint| endpoint.into().trim_end_matches('/').to_string())
            .filter(|endpoint| !endpoint.is_empty())
            .collect::<Vec<_>>();
        if endpoints.is_empty() {
            endpoints.push(DEFAULT_DELEGATED_ROUTER.to_string());
        }
        Self { endpoints, client }
    }

    /// What its client's network may dial: the providers it counts toward
    /// its targets are the ones that network can reach.
    fn dial_policy(&self) -> DialPolicy {
        self.client.network().dial_policy()
    }

    pub async fn providers(&self, cid: &Cid) -> Result<Vec<Provider>> {
        if self.endpoints.len() == 1 {
            if single_delegated_endpoint_self_hedge_enabled() {
                return self
                    .providers_from_single_endpoint_with_self_hedge(cid)
                    .await;
            }
            return self.providers_from_endpoint(&self.endpoints[0], cid).await;
        }

        let mut queries = self
            .endpoints
            .iter()
            .map(|endpoint| self.providers_from_endpoint(endpoint, cid))
            .collect::<FuturesUnordered<_>>();
        let mut merged_providers = Vec::new();
        let mut saw_provider_response = false;
        let mut saw_empty_response = false;
        let mut first_error = None;
        let low_diversity_deadline = tokio::time::sleep(LOW_DIVERSITY_DELEGATED_MERGE_TIMEOUT);
        tokio::pin!(low_diversity_deadline);
        let mut waiting_for_low_diversity_merge = false;

        loop {
            let result = if waiting_for_low_diversity_merge {
                tokio::select! {
                    result = queries.next() => result,
                    _ = &mut low_diversity_deadline => break,
                }
            } else {
                queries.next().await
            };
            let Some(result) = result else {
                break;
            };
            match result {
                Ok(providers) if !providers.is_empty() => {
                    saw_provider_response = true;
                    merged_providers = merge_provider_lists(merged_providers, providers)?;
                    if bitswap_provider_diversity(&merged_providers, &self.dial_policy())
                        >= MIN_DELEGATED_BITSWAP_PROVIDER_DIVERSITY
                    {
                        return Ok(merged_providers);
                    }
                    if !waiting_for_low_diversity_merge {
                        waiting_for_low_diversity_merge = true;
                        low_diversity_deadline.as_mut().reset(
                            tokio::time::Instant::now() + LOW_DIVERSITY_DELEGATED_MERGE_TIMEOUT,
                        );
                    }
                }
                Ok(_) => saw_empty_response = true,
                Err(err) => {
                    if first_error.is_none() {
                        first_error = Some(err);
                    }
                }
            }
        }

        if saw_provider_response {
            Ok(merged_providers)
        } else if saw_empty_response {
            Ok(Vec::new())
        } else {
            Err(first_error.unwrap_or_else(|| {
                RoutingError::InvalidResponse("no delegated routing endpoints configured".into())
            }))
        }
    }

    async fn providers_from_single_endpoint_with_self_hedge(
        &self,
        cid: &Cid,
    ) -> Result<Vec<Provider>> {
        let endpoint = self.endpoints[0].as_str();
        let started = Instant::now();
        let mut pending = FuturesUnordered::new();
        pending.push(self.providers_from_endpoint_attempt(endpoint, cid, 0));
        let self_hedge_after = single_delegated_endpoint_self_hedge_after();
        let hedge = tokio::time::sleep(self_hedge_after);
        tokio::pin!(hedge);
        let mut hedge_fired = false;
        let mut attempted_request_count = 1usize;
        let mut empty_response_count = 0usize;
        let mut error_count = 0usize;
        let mut first_error = None;

        while !pending.is_empty() {
            tokio::select! {
                biased;

                result = pending.next() => {
                    let Some((attempt, result)) = result else {
                        break;
                    };
                    match result {
                        Ok(providers) => {
                            empty_response_count += usize::from(providers.is_empty());
                            if hedge_fired {
                                tracing::info!(
                                    phase = "delegated_provider_self_hedge_result",
                                    cid = %cid,
                                    endpoint,
                                    ok = true,
                                    provider_count = providers.len(),
                                    winner_attempt = attempt,
                                    attempted_request_count,
                                    empty_response_count,
                                    error_count,
                                    hedge_fired,
                                    elapsed_ms = started.elapsed().as_millis()
                                );
                            }
                            return Ok(providers);
                        }
                        Err(err) => {
                            error_count += 1;
                            if first_error.is_none() {
                                first_error = Some(err);
                            }
                        }
                    }
                }
                _ = &mut hedge, if !hedge_fired => {
                    hedge_fired = true;
                    attempted_request_count += 1;
                    tracing::info!(
                        phase = "delegated_provider_self_hedge",
                        cid = %cid,
                        endpoint,
                        timeout_ms = self_hedge_after.as_millis(),
                        reason = "slow_single_endpoint"
                    );
                    pending.push(self.providers_from_endpoint_attempt(endpoint, cid, 1));
                }
            }
        }

        let error = first_error.unwrap_or_else(|| {
            RoutingError::InvalidResponse("no delegated routing endpoint response".into())
        });
        if hedge_fired {
            tracing::info!(
                phase = "delegated_provider_self_hedge_result",
                cid = %cid,
                endpoint,
                ok = false,
                error = %error,
                attempted_request_count,
                empty_response_count,
                error_count,
                hedge_fired,
                elapsed_ms = started.elapsed().as_millis()
            );
        }
        Err(error)
    }

    async fn providers_from_endpoint_attempt(
        &self,
        endpoint: &str,
        cid: &Cid,
        attempt: usize,
    ) -> (usize, Result<Vec<Provider>>) {
        (attempt, self.providers_from_endpoint(endpoint, cid).await)
    }

    async fn providers_from_endpoint(&self, endpoint: &str, cid: &Cid) -> Result<Vec<Provider>> {
        let started = Instant::now();
        let result = async {
            let lookup_cid = delegated_lookup_cid(cid);
            let url = format!("{endpoint}/providers/{lookup_cid}");
            let response = self
                .client
                .get(url)
                .header("accept", "application/x-ndjson, application/json")
                .send()
                .await?
                .error_for_status()?;
            let response_headers_elapsed_ms = started.elapsed().as_millis();
            let response = limited_response_providers(
                response,
                MAX_DELEGATED_ROUTING_RESPONSE_BYTES,
                &self.dial_policy(),
            )
            .await?;
            Ok((response, response_headers_elapsed_ms))
        }
        .await;
        match &result {
            Ok((response, response_headers_elapsed_ms)) => tracing::info!(
                phase = "delegated_provider_lookup",
                cid = %cid,
                endpoint,
                ok = true,
                provider_count = response.providers.len(),
                http_provider_count = response.stats.http_provider_count,
                response_bytes = response.stats.bytes_read,
                response_lines = response.stats.line_count,
                response_headers_elapsed_ms,
                response_first_chunk_seen = response.stats.first_chunk_elapsed.is_some(),
                response_first_chunk_elapsed_ms = response
                    .stats
                    .first_chunk_elapsed
                    .map(|elapsed| response_headers_elapsed_ms + elapsed.as_millis())
                    .unwrap_or_default(),
                response_first_http_provider_seen = response
                    .stats
                    .first_http_provider_elapsed
                    .is_some(),
                response_first_http_provider_elapsed_ms = response
                    .stats
                    .first_http_provider_elapsed
                    .map(|elapsed| response_headers_elapsed_ms + elapsed.as_millis())
                    .unwrap_or_default(),
                response_target_met = response.stats.target_met_elapsed.is_some(),
                response_target_kind = response.stats.target_kind.unwrap_or("none"),
                response_target_returned_early = response.stats.target_returned_early,
                response_target_met_elapsed_ms = response
                    .stats
                    .target_met_elapsed
                    .map(|elapsed| response_headers_elapsed_ms + elapsed.as_millis())
                    .unwrap_or_default(),
                elapsed_ms = started.elapsed().as_millis()
            ),
            Err(err) => tracing::info!(
                phase = "delegated_provider_lookup",
                cid = %cid,
                endpoint,
                ok = false,
                error = %err,
                elapsed_ms = started.elapsed().as_millis()
            ),
        }
        result.map(|(response, _)| response.providers)
    }
}

fn delegated_lookup_cid(cid: &Cid) -> String {
    Cid::new_v1(cid.codec(), *cid.hash()).to_string()
}

fn single_delegated_endpoint_self_hedge_enabled() -> bool {
    std::env::var_os(DISABLE_SINGLE_DELEGATED_SELF_HEDGE_ENV).is_none()
}

fn single_delegated_endpoint_self_hedge_after() -> Duration {
    single_delegated_endpoint_self_hedge_after_from_env_value(
        std::env::var_os(SINGLE_DELEGATED_SELF_HEDGE_AFTER_MS_ENV)
            .as_deref()
            .and_then(|value| value.to_str()),
    )
}

fn single_delegated_endpoint_self_hedge_after_from_env_value(value: Option<&str>) -> Duration {
    value
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or(SINGLE_DELEGATED_ENDPOINT_SELF_HEDGE_AFTER)
}

#[derive(Debug, Clone)]
pub struct AutoRoutingClient {
    delegated: DelegatedRoutingClient,
    dht: LightDhtClient,
}

impl Default for AutoRoutingClient {
    fn default() -> Self {
        Self::new(DelegatedRoutingClient::default(), LightDhtClient::default())
    }
}

impl AutoRoutingClient {
    pub fn new(delegated: DelegatedRoutingClient, dht: LightDhtClient) -> Self {
        Self { delegated, dht }
    }

    pub async fn providers(&self, cid: &Cid) -> Result<Vec<Provider>> {
        self.providers_with_stats(cid, None).await
    }

    async fn providers_with_stats(
        &self,
        cid: &Cid,
        stats: Option<&RoutingStatsHandle>,
    ) -> Result<Vec<Provider>> {
        if let Some(stats) = stats {
            stats.record_delegated_lookup();
        }
        match self.delegated.providers(cid).await {
            Ok(providers) if !providers.is_empty() => {
                if let Some(stats) = stats {
                    stats.record_delegated_result(providers.len());
                }
                self.providers_after_delegated_results(cid, providers, stats)
                    .await
            }
            Ok(_) => {
                if let Some(stats) = stats {
                    stats.record_delegated_result(0);
                }
                if let Some(providers) = self.retry_empty_delegated_lookup(cid, stats).await {
                    return self
                        .providers_after_delegated_results(cid, providers, stats)
                        .await;
                }
                if let Some(stats) = stats {
                    stats.record_dht_lookup();
                }
                match self.dht.providers(cid).await {
                    Ok(providers) => {
                        if let Some(stats) = stats {
                            stats.record_dht_result(providers.len());
                        }
                        Ok(providers)
                    }
                    Err(err) => {
                        if let Some(stats) = stats {
                            stats.record_dht_error();
                        }
                        Err(err)
                    }
                }
            }
            Err(delegated_err) => match self.dht.providers(cid).await {
                Ok(providers) => {
                    if let Some(stats) = stats {
                        stats.record_delegated_error();
                        stats.record_dht_lookup();
                        stats.record_dht_result(providers.len());
                    }
                    Ok(providers)
                }
                Err(dht_err) => {
                    if let Some(stats) = stats {
                        stats.record_delegated_error();
                        stats.record_dht_lookup();
                        stats.record_dht_error();
                    }
                    Err(RoutingError::Dht(format!(
                        "delegated routing failed ({delegated_err}); light DHT failed ({dht_err})"
                    )))
                }
            },
        }
    }

    async fn providers_after_delegated_results(
        &self,
        cid: &Cid,
        providers: Vec<Provider>,
        stats: Option<&RoutingStatsHandle>,
    ) -> Result<Vec<Provider>> {
        self.providers_after_delegated_results_inner(
            cid,
            providers,
            stats,
            lab_skip_low_diversity_dht_for_single_wss_enabled(),
        )
        .await
    }

    async fn providers_after_delegated_results_inner(
        &self,
        cid: &Cid,
        providers: Vec<Provider>,
        stats: Option<&RoutingStatsHandle>,
        skip_single_wss_dht_fallback: bool,
    ) -> Result<Vec<Provider>> {
        let policy = self.delegated.dial_policy();
        let bitswap_provider_count = bitswap_provider_diversity(&providers, &policy);
        if bitswap_provider_count >= MIN_DELEGATED_BITSWAP_PROVIDER_DIVERSITY {
            return Ok(providers);
        }
        tracing::info!(
            phase = "provider_diversity_low",
            cid = %cid,
            provider_count = providers.len(),
            bitswap_provider_count,
            min_bitswap_provider_count = MIN_DELEGATED_BITSWAP_PROVIDER_DIVERSITY,
            fallback = "light_dht"
        );
        if skip_single_wss_dht_fallback
            && single_supported_wss_or_dnsaddr_bitswap_provider(&providers, &policy)
        {
            tracing::info!(
                phase = "provider_diversity_low",
                cid = %cid,
                provider_count = providers.len(),
                bitswap_provider_count,
                min_bitswap_provider_count = MIN_DELEGATED_BITSWAP_PROVIDER_DIVERSITY,
                fallback = "light_dht",
                skipped = true,
                skip_reason = "single_dns_or_wss_provider_lab",
                env = LAB_SKIP_LOW_DIVERSITY_DHT_FOR_SINGLE_WSS_ENV
            );
            return Ok(providers);
        }
        if let Some(stats) = stats {
            stats.record_dht_lookup();
        }
        let dht_started = Instant::now();
        match tokio::time::timeout(LOW_DIVERSITY_DHT_FALLBACK_TIMEOUT, self.dht.providers(cid))
            .await
        {
            Ok(Ok(dht_providers)) => {
                if let Some(stats) = stats {
                    stats.record_dht_result(dht_providers.len());
                }
                let dht_provider_count = dht_providers.len();
                let merged = merge_provider_lists(providers, dht_providers)?;
                tracing::info!(
                    phase = "provider_diversity_low",
                    cid = %cid,
                    provider_count = merged.len(),
                    dht_provider_count,
                    bitswap_provider_count = bitswap_provider_diversity(&merged, &policy),
                    fallback = "light_dht",
                    ok = true
                );
                Ok(merged)
            }
            Ok(Err(err)) => {
                if let Some(stats) = stats {
                    stats.record_dht_error();
                }
                tracing::info!(
                    phase = "provider_diversity_low",
                    cid = %cid,
                    bitswap_provider_count,
                    fallback = "light_dht",
                    ok = false,
                    error = %err
                );
                Ok(providers)
            }
            Err(_) => {
                if let Some(stats) = stats {
                    stats.record_dht_error();
                }
                tracing::info!(
                    phase = "dht_provider_lookup",
                    cid = %cid,
                    ok = false,
                    error = "low diversity DHT fallback timed out",
                    fallback = "light_dht",
                    cancelled = true,
                    max_providers = self.dht.max_providers,
                    timeout_ms = LOW_DIVERSITY_DHT_FALLBACK_TIMEOUT.as_millis(),
                    query_timeout_ms = self.dht.query_timeout.as_millis(),
                    elapsed_ms = dht_started.elapsed().as_millis()
                );
                tracing::info!(
                    phase = "provider_diversity_low",
                    cid = %cid,
                    bitswap_provider_count,
                    fallback = "light_dht",
                    ok = false,
                    timeout_ms = LOW_DIVERSITY_DHT_FALLBACK_TIMEOUT.as_millis()
                );
                Ok(providers)
            }
        }
    }

    async fn retry_empty_delegated_lookup(
        &self,
        cid: &Cid,
        stats: Option<&RoutingStatsHandle>,
    ) -> Option<Vec<Provider>> {
        let started = Instant::now();
        tokio::time::sleep(EMPTY_DELEGATED_PROVIDER_RETRY_DELAY).await;
        if let Some(stats) = stats {
            stats.record_delegated_lookup();
        }
        match self.delegated.providers(cid).await {
            Ok(providers) => {
                if let Some(stats) = stats {
                    stats.record_delegated_result(providers.len());
                }
                tracing::info!(
                    phase = "delegated_provider_empty_retry",
                    cid = %cid,
                    ok = true,
                    provider_count = providers.len(),
                    delay_ms = EMPTY_DELEGATED_PROVIDER_RETRY_DELAY.as_millis(),
                    elapsed_ms = started.elapsed().as_millis()
                );
                if providers.is_empty() {
                    None
                } else {
                    Some(providers)
                }
            }
            Err(err) => {
                if let Some(stats) = stats {
                    stats.record_delegated_error();
                }
                tracing::info!(
                    phase = "delegated_provider_empty_retry",
                    cid = %cid,
                    ok = false,
                    error = %err,
                    delay_ms = EMPTY_DELEGATED_PROVIDER_RETRY_DELAY.as_millis(),
                    elapsed_ms = started.elapsed().as_millis()
                );
                None
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct LightDhtClient {
    bootstrap_peers: Vec<String>,
    query_timeout: Duration,
    max_providers: usize,
    /// A limit on queries in flight, shared with other clients (a host's
    /// process-wide limit); `None` adds no limit.
    query_limiter: Option<Arc<tokio::sync::Semaphore>>,
    /// The network its swarms dial through: `None` builds the transports as
    /// before, outside any network.
    transports: Option<Arc<Transports>>,
}

impl Default for LightDhtClient {
    fn default() -> Self {
        Self {
            bootstrap_peers: DEFAULT_BOOTSTRAP_PEERS
                .iter()
                .map(|peer| (*peer).to_string())
                .collect(),
            query_timeout: DEFAULT_DHT_QUERY_TIMEOUT,
            max_providers: DEFAULT_MAX_DHT_PROVIDERS,
            query_limiter: None,
            transports: None,
        }
    }
}

impl LightDhtClient {
    pub fn new(bootstrap_peers: Vec<String>) -> Self {
        Self {
            bootstrap_peers,
            ..Self::default()
        }
    }

    pub fn with_query_timeout(mut self, timeout: Duration) -> Self {
        self.query_timeout = if timeout.is_zero() {
            Duration::from_secs(1)
        } else {
            timeout
        };
        self
    }

    pub fn with_max_providers(mut self, max_providers: usize) -> Self {
        self.max_providers = max_providers.max(1);
        self
    }

    /// Counts every query (a provider lookup or a record lookup) against
    /// `limiter`, shared with other clients: a query takes a permit before
    /// it starts, waiting for one if none is free, and holds it until it
    /// ends. The query's own timeout starts once it has its permit. A wait
    /// ends when the query's future is dropped.
    pub fn with_query_limiter(mut self, limiter: Arc<tokio::sync::Semaphore>) -> Self {
        self.query_limiter = Some(limiter);
        self
    }

    /// Dials through `network`'s transports (design 0007, check 3): every
    /// dial of its swarms, Kademlia's and identify's own included, asks the
    /// network's capability, and under `direct` passes the gate. Without
    /// this, the swarms are built as before, outside any network.
    pub fn with_network(mut self, network: &Network) -> Self {
        self.transports = Some(Arc::new(Transports::new(network)));
        self
    }

    /// Dials through `transports`: tests, with their own DNS configuration.
    #[doc(hidden)]
    pub fn with_transports(mut self, transports: Transports) -> Self {
        self.transports = Some(Arc::new(transports));
        self
    }

    /// The query's permit, once one is free; `None` without a limiter.
    async fn query_permit(&self, query: &'static str) -> Option<tokio::sync::OwnedSemaphorePermit> {
        let limiter = self.query_limiter.as_ref()?;
        let started = Instant::now();
        let permit = limiter.clone().acquire_owned().await.ok();
        tracing::info!(
            phase = "dht_query_limiter",
            query,
            acquired = permit.is_some(),
            elapsed_ms = started.elapsed().as_millis()
        );
        permit
    }

    pub async fn providers(&self, cid: &Cid) -> Result<Vec<Provider>> {
        let _permit = self.query_permit("providers").await;
        let started = Instant::now();
        let result = self.providers_inner(cid).await;
        match &result {
            Ok(providers) => tracing::info!(
                phase = "dht_provider_lookup",
                cid = %cid,
                ok = true,
                provider_count = providers.len(),
                max_providers = self.max_providers,
                timeout_ms = self.query_timeout.as_millis(),
                elapsed_ms = started.elapsed().as_millis()
            ),
            Err(err) => tracing::info!(
                phase = "dht_provider_lookup",
                cid = %cid,
                ok = false,
                error = %err,
                max_providers = self.max_providers,
                timeout_ms = self.query_timeout.as_millis(),
                elapsed_ms = started.elapsed().as_millis()
            ),
        }
        result
    }

    async fn providers_inner(&self, cid: &Cid) -> Result<Vec<Provider>> {
        let mut swarm = self.bootstrapped_swarm().await?;

        let key = kad::RecordKey::new(&cid.hash().to_bytes());
        let query_id = swarm.behaviour_mut().kad.get_providers(key.clone());
        let mut provider_ids = HashSet::new();
        let deadline = tokio::time::sleep(self.query_timeout);
        tokio::pin!(deadline);

        loop {
            tokio::select! {
                _ = &mut deadline => {
                    break;
                }
                event = swarm.select_next_some() => {
                    let Some(kad::Event::OutboundQueryProgressed { id, result, .. }) = dht_event(event) else {
                        continue;
                    };
                    if id != query_id {
                        continue;
                    }
                    match result {
                        QueryResult::GetProviders(Ok(GetProvidersOk::FoundProviders { providers, .. })) => {
                            provider_ids.extend(providers);
                            if provider_ids.len() >= self.max_providers {
                                break;
                            }
                        }
                        QueryResult::GetProviders(Ok(GetProvidersOk::FinishedWithNoAdditionalRecord { .. })) => {
                            break;
                        }
                        QueryResult::GetProviders(Err(err)) => {
                            if provider_ids.is_empty() {
                                return Err(RoutingError::Dht(err.to_string()));
                            }
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }

        let providers = providers_from_dht(&mut swarm, &key, provider_ids, self.max_providers)?;
        resolve_missing_provider_addresses(&mut swarm, providers, self.query_timeout).await
    }

    pub async fn records(&self, key: &[u8]) -> Result<Vec<Vec<u8>>> {
        let _permit = self.query_permit("records").await;
        let mut swarm = self.bootstrapped_swarm().await?;
        let key = kad::RecordKey::new(&key.to_vec());
        let query_id = swarm.behaviour_mut().kad.get_record(key);
        let deadline = tokio::time::sleep(self.query_timeout);
        tokio::pin!(deadline);
        let mut records = Vec::new();

        loop {
            tokio::select! {
                _ = &mut deadline => {
                    if records.is_empty() {
                        return Err(RoutingError::Dht("DHT record lookup timed out".into()));
                    }
                    break;
                }
                event = swarm.select_next_some() => {
                    let Some(kad::Event::OutboundQueryProgressed { id, result, .. }) = dht_event(event) else {
                        continue;
                    };
                    if id != query_id {
                        continue;
                    }
                    match result {
                        QueryResult::GetRecord(Ok(GetRecordOk::FoundRecord(record))) => {
                            records.push(record.record.value);
                        }
                        QueryResult::GetRecord(Ok(GetRecordOk::FinishedWithNoAdditionalRecord { .. })) => {
                            break;
                        }
                        QueryResult::GetRecord(Err(GetRecordError::QuorumFailed { records: found_records, .. })) => {
                            records.extend(found_records.into_iter().map(|record| record.record.value));
                            break;
                        }
                        QueryResult::GetRecord(Err(GetRecordError::NotFound { .. })) => {
                            break;
                        }
                        QueryResult::GetRecord(Err(err)) => {
                            if records.is_empty() {
                                return Err(RoutingError::Dht(err.to_string()));
                            }
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }

        Ok(records)
    }

    async fn bootstrapped_swarm(&self) -> Result<libp2p::Swarm<DhtBehaviour>> {
        let mut swarm = build_dht_swarm(self.query_timeout, self.transports.as_deref()).await?;
        let mut bootstrap_count = 0usize;
        for addr in &self.bootstrap_peers {
            let Some((peer, addr)) = parse_p2p_multiaddr(addr) else {
                tracing::debug!(addr, "ignoring invalid DHT bootstrap peer");
                continue;
            };
            swarm.behaviour_mut().kad.add_address(&peer, addr.clone());
            swarm.add_peer_address(peer, addr.clone());
            if let Ok(dial_addr) = addr.with_p2p(peer) {
                if let Err(err) = swarm.dial(dial_addr) {
                    // Refused by the transport's gate (a revoked capability,
                    // an address the policy refuses), or rejected otherwise.
                    tracing::debug!(peer = %peer, error = %err, "DHT bootstrap dial rejected");
                }
            }
            bootstrap_count += 1;
        }
        if bootstrap_count == 0 {
            return Err(RoutingError::Dht("no valid DHT bootstrap peers".into()));
        }
        Ok(swarm)
    }
}

#[derive(Debug, Clone)]
pub struct DhtIpnsResolver {
    dht: LightDhtClient,
}

impl Default for DhtIpnsResolver {
    fn default() -> Self {
        Self::new(LightDhtClient::default())
    }
}

impl DhtIpnsResolver {
    pub fn new(dht: LightDhtClient) -> Self {
        Self { dht }
    }
}

#[async_trait::async_trait]
impl IpnsResolver for DhtIpnsResolver {
    async fn resolve_ipns(&self, name: &str) -> freedom_ipfs_namesys::Result<IpnsRecord> {
        let key = ipns_dht_record_key(name)?;
        let records =
            self.dht.records(&key).await.map_err(|err| {
                NamesysError::NotFound(format!("DHT IPNS record for {name}: {err}"))
            })?;

        // The newest valid record any peer holds: by sequence, then by
        // validity (`compare_ipns_records`).
        let mut best = None;
        for record in records {
            let Ok(record) = verify_ipns_record(name, &record) else {
                continue;
            };
            best = Some(better_ipns_record(best, record));
        }

        best.ok_or_else(|| NamesysError::NotFound(name.to_string()))
    }
}

/// The providers with a peer ID and an address the policy can dial
/// (design 0007, "Candidate choice knows the transports"): under the legacy
/// policy, any address.
fn bitswap_provider_diversity(providers: &[Provider], policy: &DialPolicy) -> usize {
    providers
        .iter()
        .filter(|provider| {
            provider.id.is_some()
                && provider
                    .addrs
                    .iter()
                    .any(|addr| policy_admits(addr, policy))
        })
        .filter_map(provider_dedupe_key)
        .collect::<HashSet<_>>()
        .len()
}

/// Whether the policy can dial `addr`, as candidate choice will judge it:
/// every address under the legacy policy; otherwise its shape, target and
/// transport, and with checked addresses an IP literal's address (an IPv6
/// one isn't counted while NAT64 discovery is pending).
fn policy_admits(addr: &str, policy: &DialPolicy) -> bool {
    policy.admits_everything()
        || Multiaddr::from_str(addr).is_ok_and(|addr| policy.check_now(&addr).is_ok())
}

/// The distinct HTTP base URLs of the providers that the policy admits, as
/// retrieval will try them. Records that share a URL count once: several
/// peer IDs announcing one gateway are one place to fetch from, and if they
/// met the streaming target together, the lookup would end before another
/// provider's URL arrived, leaving retrieval only the one gateway to try.
fn dialable_http_url_count(providers: &[Provider], policy: &DialPolicy) -> usize {
    providers
        .iter()
        .flat_map(|provider| provider.http_urls.iter())
        .collect::<HashSet<_>>()
        .into_iter()
        .filter(|url| policy.check_url_now(url).is_ok())
        .count()
}

/// The providers' HTTP base URLs the policy admits, one per record: what
/// the streaming target counted before it counted distinct URLs. A stream
/// cut short once this met the target keeps its records, as the lookup
/// returned with them at that point then.
fn dialable_http_url_record_count(providers: &[Provider], policy: &DialPolicy) -> usize {
    providers
        .iter()
        .flat_map(|provider| provider.http_urls.iter())
        .filter(|url| policy.check_url_now(url).is_ok())
        .count()
}

fn merge_provider_lists(
    mut primary: Vec<Provider>,
    secondary: Vec<Provider>,
) -> Result<Vec<Provider>> {
    for provider in secondary {
        let Some(key) = provider_dedupe_key(&provider) else {
            continue;
        };
        if let Some(existing) = primary
            .iter_mut()
            .find(|existing| provider_dedupe_key(existing).as_deref() == Some(key.as_str()))
        {
            let mut addrs = existing.addrs.clone();
            addrs.extend(provider.addrs.clone());
            addrs.sort();
            addrs.dedup();
            *existing = Provider::from_parts(existing.id.clone().or(provider.id), addrs)?;
        } else {
            primary.push(provider);
        }
    }
    primary.truncate(MAX_DELEGATED_ROUTING_PROVIDERS);
    Ok(primary)
}

fn provider_dedupe_key(provider: &Provider) -> Option<String> {
    provider.id.clone().or_else(|| {
        (!provider.addrs.is_empty()).then(|| {
            let mut addrs = provider.addrs.clone();
            addrs.sort();
            addrs.join("|")
        })
    })
}

pub fn parse_provider_response(body: &str) -> Result<Vec<Provider>> {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }

    if trimmed.starts_with('{') && trimmed.contains("\"Providers\"") {
        if let Ok(response) = serde_json::from_str::<ProvidersResponse>(trimmed) {
            return response.into_providers();
        }
    }

    let mut providers = Vec::new();
    for line in trimmed
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
    {
        providers.extend(parse_provider_response_line(line)?);
    }
    Ok(providers)
}

fn parse_provider_response_line(line: &str) -> Result<Vec<Provider>> {
    if let Ok(provider) = serde_json::from_str::<ProviderRecord>(line) {
        if provider.id.is_some() || provider.addrs.is_some() {
            return provider.into_provider().map(|provider| vec![provider]);
        }
    }
    let response: ProvidersResponse =
        serde_json::from_str(line).map_err(|err| RoutingError::InvalidResponse(err.to_string()))?;
    response.into_providers()
}

fn limit_delegated_providers(mut providers: Vec<Provider>) -> Vec<Provider> {
    providers.truncate(MAX_DELEGATED_ROUTING_PROVIDERS);
    providers
}

#[derive(Debug)]
struct LimitedProviderResponse {
    providers: Vec<Provider>,
    stats: DelegatedResponseStats,
}

#[derive(Debug, Default)]
struct DelegatedResponseStats {
    bytes_read: usize,
    line_count: usize,
    first_chunk_elapsed: Option<Duration>,
    first_http_provider_elapsed: Option<Duration>,
    target_met_elapsed: Option<Duration>,
    target_kind: Option<&'static str>,
    target_returned_early: bool,
    http_provider_count: usize,
}

/// The providers in a delegated router's response, read up to `max_bytes`.
/// A streamed response returns early once it holds enough providers the
/// `policy` can reach.
async fn limited_response_providers(
    response: reqwest::Response,
    max_bytes: usize,
    policy: &DialPolicy,
) -> Result<LimitedProviderResponse> {
    limited_response_providers_with_direct_bitswap_target(
        response,
        max_bytes,
        streaming_delegated_direct_bitswap_target_enabled(),
        streaming_delegated_direct_bitswap_target_min_elapsed(),
        policy,
    )
    .await
}

async fn limited_response_providers_with_direct_bitswap_target(
    response: reqwest::Response,
    max_bytes: usize,
    direct_bitswap_target_enabled: bool,
    direct_bitswap_target_min_elapsed: Duration,
    policy: &DialPolicy,
) -> Result<LimitedProviderResponse> {
    let started = Instant::now();
    let started_tokio = tokio::time::Instant::now();
    let is_ndjson = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("application/x-ndjson"));

    if !is_ndjson {
        let body = limited_response_text(response, max_bytes).await?;
        let providers = limit_delegated_providers(parse_provider_response(&body)?);
        return Ok(LimitedProviderResponse {
            stats: DelegatedResponseStats {
                bytes_read: body.len(),
                line_count: body.lines().filter(|line| !line.trim().is_empty()).count(),
                http_provider_count: http_provider_url_count(&providers),
                ..Default::default()
            },
            providers,
        });
    }

    let mut stream = response.bytes_stream();
    let mut buffered = Vec::new();
    let mut bytes_read = 0usize;
    let mut line_count = 0usize;
    let mut providers = Vec::new();
    let mut first_chunk_elapsed = None;
    let mut first_http_provider_elapsed = None;
    let mut first_http_provider_deadline = None;
    let mut direct_bitswap_target_elapsed = None;
    let mut direct_bitswap_target_deadline = None;
    // Whether the records read so far met the HTTP target counted one per
    // record, as the lookup counted before it counted distinct URLs: it
    // returned with them there. Set as each line is read, with the policy
    // of that moment.
    let mut record_target_met = false;
    // The error that ended the stream early, if any: a transport error, the
    // size cap, or a line that doesn't parse.
    let mut cut = None;
    'stream: loop {
        let next_deadline =
            earliest_deadline(first_http_provider_deadline, direct_bitswap_target_deadline);
        let chunk = if let Some(deadline) = next_deadline {
            match tokio::time::timeout_at(deadline, stream.next()).await {
                Ok(chunk) => chunk,
                Err(_) => {
                    let direct_bitswap_target_ready = direct_bitswap_target_deadline
                        .is_some_and(|deadline| deadline <= tokio::time::Instant::now());
                    let providers = limit_delegated_providers(providers);
                    return Ok(LimitedProviderResponse {
                        stats: DelegatedResponseStats {
                            bytes_read,
                            line_count,
                            first_chunk_elapsed,
                            first_http_provider_elapsed,
                            target_met_elapsed: direct_bitswap_target_elapsed
                                .filter(|_| direct_bitswap_target_ready),
                            target_kind: direct_bitswap_target_ready.then_some("direct_bitswap"),
                            target_returned_early: direct_bitswap_target_ready,
                            http_provider_count: http_provider_url_count(&providers),
                        },
                        providers,
                    });
                }
            }
        } else {
            stream.next().await
        };
        let Some(chunk) = chunk else {
            break;
        };
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(err) => {
                cut = Some(err.into());
                break;
            }
        };
        first_chunk_elapsed.get_or_insert_with(|| started.elapsed());
        bytes_read = bytes_read.saturating_add(chunk.len());
        if bytes_read > max_bytes {
            cut = Some(RoutingError::InvalidResponse(format!(
                "delegated routing response exceeded {max_bytes} bytes"
            )));
            break;
        }
        buffered.extend_from_slice(&chunk);

        while let Some(newline_index) = buffered.iter().position(|byte| *byte == b'\n') {
            let line = buffered.drain(..=newline_index).collect::<Vec<_>>();
            if let Err(err) = append_provider_response_line(&line, &mut providers) {
                cut = Some(err);
                break 'stream;
            }
            line_count = line_count.saturating_add(1);
            record_target_met = record_target_met
                || dialable_http_url_record_count(&providers, policy)
                    >= STREAMING_DELEGATED_HTTP_PROVIDER_TARGET;
            if first_http_provider_elapsed.is_none()
                && dialable_http_url_count(&providers, policy) > 0
            {
                first_http_provider_elapsed = Some(started.elapsed());
                first_http_provider_deadline = Some(
                    tokio::time::Instant::now() + STREAMING_DELEGATED_FIRST_HTTP_PROVIDER_GRACE,
                );
            }
            if should_return_streamed_providers(&providers, policy) {
                let target_kind = streamed_provider_target_kind(&providers, policy);
                let providers = limit_delegated_providers(providers);
                return Ok(LimitedProviderResponse {
                    stats: DelegatedResponseStats {
                        bytes_read,
                        line_count,
                        first_chunk_elapsed,
                        first_http_provider_elapsed,
                        target_met_elapsed: Some(started.elapsed()),
                        target_kind,
                        target_returned_early: true,
                        http_provider_count: http_provider_url_count(&providers),
                    },
                    providers,
                });
            }
            if direct_bitswap_target_enabled
                && direct_bitswap_target_deadline.is_none()
                && supported_direct_bitswap_provider_diversity(&providers, policy)
                    >= STREAMING_DELEGATED_DIRECT_BITSWAP_PROVIDER_TARGET
            {
                direct_bitswap_target_elapsed = Some(started.elapsed());
                let grace_deadline =
                    tokio::time::Instant::now() + STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET_GRACE;
                let min_elapsed_deadline = started_tokio + direct_bitswap_target_min_elapsed;
                direct_bitswap_target_deadline = Some(grace_deadline.max(min_elapsed_deadline));
            }
        }
    }

    match cut {
        // Cut short after records that met the HTTP target counted one per
        // record: before URLs were counted once, the lookup returned with
        // them there, so they (and any read since) stay its answer rather
        // than becoming an error. What came after the last whole line is
        // dropped.
        Some(err) if record_target_met => {
            tracing::info!(
                phase = "delegated_routing_stream_cut",
                provider_count = providers.len(),
                line_count,
                error = %err
            );
        }
        // Any other cut is an error, as before, so the callers' fallbacks
        // (the other routers, the DHT, the retry on an empty answer) run.
        Some(err) => return Err(err),
        None => match append_provider_response_line(&buffered, &mut providers) {
            Ok(()) => {
                if !trim_ascii_whitespace(&buffered).is_empty() {
                    line_count = line_count.saturating_add(1);
                }
            }
            Err(err) if record_target_met => {
                tracing::info!(
                    phase = "delegated_routing_stream_cut",
                    provider_count = providers.len(),
                    line_count,
                    error = %err
                );
            }
            Err(err) => return Err(err),
        },
    }
    if first_http_provider_elapsed.is_none() && dialable_http_url_count(&providers, policy) > 0 {
        first_http_provider_elapsed = Some(started.elapsed());
    }
    let direct_bitswap_target_met = direct_bitswap_target_elapsed.is_some();
    let providers = limit_delegated_providers(providers);
    Ok(LimitedProviderResponse {
        stats: DelegatedResponseStats {
            bytes_read,
            line_count,
            first_chunk_elapsed,
            first_http_provider_elapsed,
            target_met_elapsed: direct_bitswap_target_elapsed,
            target_kind: direct_bitswap_target_met.then_some("direct_bitswap"),
            target_returned_early: false,
            http_provider_count: http_provider_url_count(&providers),
        },
        providers,
    })
}

fn append_provider_response_line(line: &[u8], providers: &mut Vec<Provider>) -> Result<()> {
    let line = trim_ascii_whitespace(line);
    if line.is_empty() {
        return Ok(());
    }
    let line =
        std::str::from_utf8(line).map_err(|err| RoutingError::InvalidResponse(err.to_string()))?;
    providers.extend(parse_provider_response_line(line)?);
    Ok(())
}

fn trim_ascii_whitespace(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .map(|index| index + 1)
        .unwrap_or(start);
    &bytes[start..end]
}

fn should_return_streamed_providers(providers: &[Provider], policy: &DialPolicy) -> bool {
    streamed_provider_target_kind(providers, policy).is_some()
}

fn streamed_provider_target_kind(
    providers: &[Provider],
    policy: &DialPolicy,
) -> Option<&'static str> {
    if dialable_http_url_count(providers, policy) >= STREAMING_DELEGATED_HTTP_PROVIDER_TARGET {
        Some("http_provider")
    } else if providers.len() >= MAX_DELEGATED_ROUTING_PROVIDERS {
        Some("max_providers")
    } else {
        None
    }
}

fn earliest_deadline(
    first: Option<tokio::time::Instant>,
    second: Option<tokio::time::Instant>,
) -> Option<tokio::time::Instant> {
    match (first, second) {
        (Some(first), Some(second)) => Some(first.min(second)),
        (Some(deadline), None) | (None, Some(deadline)) => Some(deadline),
        (None, None) => None,
    }
}

fn streaming_delegated_direct_bitswap_target_enabled() -> bool {
    std::env::var_os(ENABLE_STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET_ENV).is_some()
}

fn streaming_delegated_direct_bitswap_target_min_elapsed() -> Duration {
    streaming_delegated_direct_bitswap_target_min_elapsed_from_env_value(
        std::env::var_os(STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET_MIN_ELAPSED_ENV)
            .as_deref()
            .and_then(|value| value.to_str()),
    )
}

fn streaming_delegated_direct_bitswap_target_min_elapsed_from_env_value(
    value: Option<&str>,
) -> Duration {
    value
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or(Duration::ZERO)
}

fn lab_skip_low_diversity_dht_for_single_wss_enabled() -> bool {
    std::env::var_os(LAB_SKIP_LOW_DIVERSITY_DHT_FOR_SINGLE_WSS_ENV).is_some()
}

fn supported_direct_bitswap_provider_diversity(
    providers: &[Provider],
    policy: &DialPolicy,
) -> usize {
    providers
        .iter()
        .filter(|provider| {
            provider.addrs.iter().any(|addr| {
                supported_direct_bitswap_multiaddr(
                    addr,
                    provider.id.as_deref().and_then(parse_peer_id),
                    policy,
                )
            })
        })
        .filter_map(provider_dedupe_key)
        .collect::<HashSet<_>>()
        .len()
}

fn single_supported_wss_or_dnsaddr_bitswap_provider(
    providers: &[Provider],
    policy: &DialPolicy,
) -> bool {
    let mut provider_keys = HashSet::new();
    for provider in providers {
        let Some(key) = provider_dedupe_key(provider) else {
            continue;
        };
        let provider_peer = provider.id.as_deref().and_then(parse_peer_id);
        let mut has_supported_wss_or_dnsaddr = false;
        for addr in &provider.addrs {
            if bitswap_multiaddr_uses_dnsaddr(addr) {
                has_supported_wss_or_dnsaddr |= policy_admits(addr, policy);
                continue;
            }
            if !supported_direct_bitswap_multiaddr(addr, provider_peer, policy) {
                continue;
            }
            if !bitswap_multiaddr_uses_wss(addr) {
                return false;
            }
            has_supported_wss_or_dnsaddr = true;
        }
        if has_supported_wss_or_dnsaddr {
            provider_keys.insert(key);
        }
    }
    provider_keys.len() == 1
}

fn bitswap_multiaddr_uses_wss(addr: &str) -> bool {
    Multiaddr::from_str(addr).ok().is_some_and(|addr| {
        addr.iter()
            .any(|protocol| matches!(protocol, Protocol::Wss(_)))
    })
}

fn bitswap_multiaddr_uses_dnsaddr(addr: &str) -> bool {
    Multiaddr::from_str(addr).ok().is_some_and(|addr| {
        addr.iter()
            .any(|protocol| matches!(protocol, Protocol::Dnsaddr(_)))
    })
}

/// Whether `addr` is a direct Bitswap address the policy can dial: TCP or
/// QUIC, with a peer, and not an HTTP provider's.
fn supported_direct_bitswap_multiaddr(
    addr: &str,
    provider_peer: Option<PeerId>,
    policy: &DialPolicy,
) -> bool {
    let mut multiaddr = match Multiaddr::from_str(addr) {
        Ok(addr) => addr,
        Err(_) => return false,
    };
    if !policy.admits_everything() && policy.check_now(&multiaddr).is_err() {
        return false;
    }
    let addr_peer = match multiaddr.iter().last() {
        Some(Protocol::P2p(peer)) => {
            multiaddr.pop();
            Some(peer)
        }
        _ => None,
    };
    if provider_peer.or(addr_peer).is_none() {
        return false;
    }

    let mut has_tcp = false;
    let mut has_udp = false;
    let mut has_quic = false;
    for protocol in multiaddr.iter() {
        match protocol {
            Protocol::Tcp(_) => has_tcp = true,
            Protocol::Udp(_) => has_udp = true,
            Protocol::Quic | Protocol::QuicV1 => has_quic = true,
            Protocol::Http | Protocol::Https => return false,
            Protocol::P2pCircuit => return false,
            Protocol::WebTransport => return false,
            Protocol::WebRTC | Protocol::WebRTCDirect | Protocol::P2pWebRtcDirect => return false,
            Protocol::Certhash(_) => return false,
            _ => {}
        }
    }

    has_tcp || (has_udp && has_quic)
}

fn http_provider_url_count(providers: &[Provider]) -> usize {
    providers
        .iter()
        .map(|provider| provider.http_urls.len())
        .sum()
}

async fn limited_response_text(response: reqwest::Response, max_bytes: usize) -> Result<String> {
    let mut stream = response.bytes_stream();
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if body.len().saturating_add(chunk.len()) > max_bytes {
            return Err(RoutingError::InvalidResponse(format!(
                "delegated routing response exceeded {max_bytes} bytes"
            )));
        }
        body.extend_from_slice(&chunk);
    }
    String::from_utf8(body).map_err(|err| RoutingError::InvalidResponse(err.to_string()))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ProvidersResponse {
    providers: Option<Vec<ProviderRecord>>,
}

impl ProvidersResponse {
    fn into_providers(self) -> Result<Vec<Provider>> {
        self.providers
            .unwrap_or_default()
            .into_iter()
            .map(ProviderRecord::into_provider)
            .collect()
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ProviderRecord {
    #[serde(rename = "ID", alias = "Id")]
    id: Option<String>,
    addrs: Option<Vec<String>>,
}

impl ProviderRecord {
    fn into_provider(self) -> Result<Provider> {
        Provider::from_parts(self.id, self.addrs.unwrap_or_default())
    }
}

#[derive(NetworkBehaviour)]
#[behaviour(prelude = "libp2p::swarm::derive_prelude")]
struct DhtBehaviour {
    kad: kad::Behaviour<MemoryStore>,
    identify: identify::Behaviour,
    ping: ping::Behaviour,
    limits: connection_limits::Behaviour,
}

/// The light DHT's swarm: through `transports` when the client has a
/// network (design 0007, check 3: the gate wraps the transport, so it
/// covers Kademlia's and identify's own dials), or built as before.
async fn build_dht_swarm(
    query_timeout: Duration,
    transports: Option<&Transports>,
) -> Result<libp2p::Swarm<DhtBehaviour>> {
    let error = |err: &dyn std::fmt::Display| RoutingError::Dht(err.to_string());
    let Some(transports) = transports else {
        // TCP or QUIC under the DNS layer, asking Cloudflare's resolvers
        // rather than the system's: iOS devices do not expose a Unix-style
        // /etc/resolv.conf, and bootstrap/provider addresses often arrive
        // as /dnsaddr multiaddrs.
        return SwarmBuilder::with_new_identity()
            .with_tokio()
            .with_other_transport(freedom_ipfs_net::transport::ungated_dht)
            .map_err(|err| error(&err))?
            .with_behaviour(move |key| dht_behaviour(key, query_timeout))
            .map_err(|err| error(&err))
            .map(|builder| {
                builder
                    .with_swarm_config(|cfg| {
                        cfg.with_idle_connection_timeout(DHT_IDLE_CONNECTION_TIMEOUT)
                    })
                    .with_connection_timeout(DHT_CONNECTION_TIMEOUT)
                    .build()
            });
    };
    SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_other_transport(|key| transports.dht(key))
        .map_err(|err| error(&err))?
        .with_behaviour(move |key| dht_behaviour(key, query_timeout))
        .map_err(|err| error(&err))
        .map(|builder| {
            builder
                .with_swarm_config(|cfg| {
                    cfg.with_idle_connection_timeout(DHT_IDLE_CONNECTION_TIMEOUT)
                })
                .with_connection_timeout(DHT_CONNECTION_TIMEOUT)
                .build()
        })
}

fn dht_behaviour(key: &libp2p::identity::Keypair, query_timeout: Duration) -> DhtBehaviour {
    let peer_id = key.public().to_peer_id();
    let store = MemoryStore::new(peer_id);
    let mut config = kad::Config::new(kad::PROTOCOL_NAME);
    config.set_query_timeout(query_timeout);
    config.set_periodic_bootstrap_interval(None);
    let mut behaviour = kad::Behaviour::with_config(peer_id, store, config);
    behaviour.set_mode(Some(kad::Mode::Client));
    DhtBehaviour {
        kad: behaviour,
        identify: identify::Behaviour::new(identify::Config::new(
            format!("freedom-ipfs/{}", env!("CARGO_PKG_VERSION")),
            key.public(),
        )),
        ping: ping::Behaviour::new(ping::Config::new()),
        limits: connection_limits::Behaviour::new(dht_connection_limits()),
    }
}

fn providers_from_dht(
    swarm: &mut libp2p::Swarm<DhtBehaviour>,
    key: &kad::RecordKey,
    provider_ids: HashSet<PeerId>,
    max_providers: usize,
) -> Result<Vec<Provider>> {
    let records = swarm.behaviour_mut().kad.store_mut().providers(key);
    let mut providers = Vec::new();
    for peer_id in provider_ids.into_iter().take(max_providers) {
        let mut addrs = records
            .iter()
            .filter(|record| record.provider == peer_id)
            .flat_map(|record| record.addresses.iter().cloned())
            .collect::<Vec<_>>();
        if addrs.is_empty() {
            addrs = peer_addresses_from_kbuckets(&mut swarm.behaviour_mut().kad, &peer_id);
        }
        providers.push(Provider::from_parts(
            Some(peer_id.to_string()),
            addrs.into_iter().map(|addr| addr.to_string()).collect(),
        )?);
    }
    Ok(providers)
}

fn dht_connection_limits() -> connection_limits::ConnectionLimits {
    connection_limits::ConnectionLimits::default()
        .with_max_pending_outgoing(Some(DHT_MAX_PENDING_OUTGOING_CONNECTIONS))
        .with_max_established_outgoing(Some(DHT_MAX_ESTABLISHED_CONNECTIONS))
        .with_max_established(Some(DHT_MAX_ESTABLISHED_CONNECTIONS))
        .with_max_established_per_peer(Some(1))
}

fn dht_event(event: SwarmEvent<DhtBehaviourEvent>) -> Option<kad::Event> {
    match event {
        SwarmEvent::Behaviour(DhtBehaviourEvent::Kad(event)) => Some(event),
        _ => None,
    }
}

async fn resolve_missing_provider_addresses(
    swarm: &mut libp2p::Swarm<DhtBehaviour>,
    mut providers: Vec<Provider>,
    query_timeout: Duration,
) -> Result<Vec<Provider>> {
    let mut pending = Vec::new();
    for (index, provider) in providers.iter().enumerate() {
        if !provider.addrs.is_empty() {
            continue;
        }
        let Some(peer) = provider.id.as_deref().and_then(parse_peer_id) else {
            continue;
        };
        let query_id = swarm.behaviour_mut().kad.get_closest_peers(peer.to_bytes());
        pending.push((query_id, peer, index));
    }

    if pending.is_empty() {
        providers.retain(|provider| !provider.addrs.is_empty());
        return Ok(providers);
    }

    let deadline = tokio::time::sleep(query_timeout);
    tokio::pin!(deadline);
    while !pending.is_empty() {
        tokio::select! {
            _ = &mut deadline => break,
            event = swarm.select_next_some() => {
                let Some(kad::Event::OutboundQueryProgressed { id, result, .. }) = dht_event(event) else {
                    continue;
                };
                let Some(pos) = pending.iter().position(|(query_id, _, _)| *query_id == id) else {
                    continue;
                };
                let (_, target_peer, provider_index) = pending.swap_remove(pos);
                let peer_info = match result {
                    QueryResult::GetClosestPeers(Ok(ok)) => ok
                        .peers
                        .into_iter()
                        .find(|peer| peer.peer_id == target_peer),
                    QueryResult::GetClosestPeers(Err(kad::GetClosestPeersError::Timeout { peers, .. })) => peers
                        .into_iter()
                        .find(|peer| peer.peer_id == target_peer),
                    _ => None,
                };
                let Some(peer_info) = peer_info else {
                    continue;
                };
                providers[provider_index] = Provider::from_parts(
                    Some(target_peer.to_string()),
                    peer_info
                        .addrs
                        .into_iter()
                        .map(|addr| addr.to_string())
                        .collect(),
                )?;
            }
        }
    }

    providers.retain(|provider| !provider.addrs.is_empty());
    Ok(providers)
}

fn peer_addresses_from_kbuckets(
    behaviour: &mut kad::Behaviour<MemoryStore>,
    peer_id: &PeerId,
) -> Vec<Multiaddr> {
    let mut addrs = Vec::new();
    for bucket in behaviour.kbuckets() {
        for entry in bucket.iter() {
            if entry.node.key.preimage() == peer_id {
                addrs.extend(entry.node.value.iter().cloned());
            }
        }
    }
    addrs
}

fn parse_peer_id(id: &str) -> Option<PeerId> {
    PeerId::from_str(id).ok()
}

fn parse_p2p_multiaddr(addr: &str) -> Option<(PeerId, Multiaddr)> {
    let mut multiaddr = Multiaddr::from_str(addr).ok()?;
    let peer = match multiaddr.iter().last()? {
        Protocol::P2p(peer) => peer,
        _ => return None,
    };
    multiaddr.pop();
    Some((peer, multiaddr))
}

/// An HTTP provider's base URL, built from the multiaddr's parsed
/// components, never by joining its text (design 0007, "The gate"): the
/// scheme, host and port the gate judged (`classify_dialed`), an IPv6 host
/// bracketed, and without `/tcp` the scheme's default port. `None` for an
/// address that isn't an HTTP provider's, or isn't one of the shapes the
/// node dials: `/tls/sni/<name>/http` among them, until the TLS server name
/// is taken from `/sni`.
fn http_url_from_multiaddr(addr: &str) -> Option<Url> {
    let addr = Multiaddr::from_str(addr).ok()?;
    classify_dialed(&addr).ok()?.http_url()
}

#[cfg(test)]
mod tests {
    use super::*;
    use ipld_core::ipld::Ipld;
    use libp2p::{noise, tcp, tls, yamux};
    use libp2p_identity::Keypair;
    use multihash::Multihash;
    use prost::Message;
    use std::collections::BTreeMap;

    const TEST_IPNS_VALIDITY: &str = "2126-01-01T00:00:00.000000000Z";
    const IPNS_SIGNATURE_PREFIX: &[u8] = b"ipns-signature:";
    const LIBP2P_KEY_CODEC: u64 = 0x72;

    #[test]
    fn extracts_tls_http_provider_urls() {
        let body =
            r#"{"Providers":[{"ID":"peer","Addrs":["/dns4/example.com/tcp/443/tls/http"]}]}"#;
        let providers = parse_provider_response(body).unwrap();
        assert_eq!(providers[0].id.as_deref(), Some("peer"));
        assert_eq!(providers[0].http_urls[0].as_str(), "https://example.com/");
    }

    #[test]
    fn lab_drop_http_providers_for_cid_clears_only_matching_http_urls() {
        let cid = Cid::new_v1(0x55, Multihash::<64>::wrap(0x12, &[1; 32]).unwrap());
        let other = Cid::new_v1(0x55, Multihash::<64>::wrap(0x12, &[2; 32]).unwrap());
        let providers = vec![
            Provider::from_parts(
                Some("http-peer".into()),
                vec!["/dns4/example.com/tcp/443/tls/http".into()],
            )
            .unwrap(),
            Provider::from_parts(
                Some("bitswap-peer".into()),
                vec!["/ip4/127.0.0.1/tcp/4001".into()],
            )
            .unwrap(),
        ];

        assert!(!lab_drop_http_providers_for_cid_from_env_value(&cid, None));
        assert!(!lab_drop_http_providers_for_cid_from_env_value(
            &cid,
            Some(&other.to_string())
        ));
        assert!(lab_drop_http_providers_for_cid_from_env_value(
            &cid,
            Some(&format!("  {other}, {cid}  "))
        ));
        assert!(lab_drop_http_providers_for_cid_from_env_value(
            &cid,
            Some("*")
        ));

        let unchanged = lab_drop_http_providers_for_cid_with_env_value(
            &cid,
            providers.clone(),
            Some(&other.to_string()),
        );
        assert_eq!(unchanged[0].http_urls.len(), 1);
        assert_eq!(unchanged[0].addrs.len(), 1);

        let filtered =
            lab_drop_http_providers_for_cid_with_env_value(&cid, providers, Some(&cid.to_string()));
        assert!(filtered[0].http_urls.is_empty());
        assert_eq!(filtered[0].addrs[0], "/dns4/example.com/tcp/443/tls/http");
        assert!(filtered[1].http_urls.is_empty());
        assert_eq!(filtered[1].addrs[0], "/ip4/127.0.0.1/tcp/4001");
    }

    #[test]
    fn parses_ndjson_peer_records_with_uppercase_id() {
        let body = r#"{"Addrs":["/ip4/164.92.225.198/tcp/4001"],"ID":"12D3KooWNDpFqyse9kR7aZwgEzh4U1mL6Zz6jEuRNFXJxL5D2KPP","Schema":"peer"}"#;
        let providers = parse_provider_response(body).unwrap();
        assert_eq!(
            providers[0].id.as_deref(),
            Some("12D3KooWNDpFqyse9kR7aZwgEzh4U1mL6Zz6jEuRNFXJxL5D2KPP")
        );
        assert_eq!(providers[0].addrs[0], "/ip4/164.92.225.198/tcp/4001");
    }

    #[test]
    fn delegated_routing_normalizes_cidv0_to_cidv1_base32() {
        let hash = Multihash::<64>::wrap(0x12, &[0u8; 32]).unwrap();
        let cidv0 = Cid::new_v0(hash).unwrap();

        let lookup = delegated_lookup_cid(&cidv0);

        assert!(lookup.starts_with("bafy"), "{lookup}");
        assert_ne!(lookup, cidv0.to_string());
        let reparsed = lookup.parse::<Cid>().unwrap();
        assert_eq!(reparsed.codec(), cidv0.codec());
        assert_eq!(reparsed.hash(), cidv0.hash());
    }

    #[tokio::test]
    async fn delegated_routing_races_multiple_endpoints_until_success() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let (bad_endpoint, bad_task) = spawn_delegated_response("not-json").await;
        let (empty_endpoint, empty_task) = spawn_delegated_response(r#"{"Providers":[]}"#).await;
        let (good_endpoint, good_task) = spawn_delegated_response(
            r#"{"Providers":[{"ID":"peer","Addrs":["/dns4/example.com/tcp/443/tls/http"]}]}"#,
        )
        .await;

        let providers =
            DelegatedRoutingClient::with_endpoints([bad_endpoint, empty_endpoint, good_endpoint])
                .providers(&cid)
                .await
                .unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some("peer"));
        assert_eq!(providers[0].http_urls[0].as_str(), "https://example.com/");
        for task in [bad_task, empty_task, good_task] {
            task.abort();
            let _ = task.await;
        }
    }

    #[tokio::test]
    async fn delegated_routing_merges_low_diversity_endpoint_results() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let (first_endpoint, first_task) = spawn_delegated_response(
            r#"{"Providers":[{"ID":"peer-a","Addrs":["/ip4/127.0.0.1/tcp/4001"]}]}"#,
        )
        .await;
        let (second_endpoint, second_task) = spawn_delegated_response(
            r#"{"Providers":[{"ID":"peer-b","Addrs":["/ip4/127.0.0.2/tcp/4001"]}]}"#,
        )
        .await;

        let providers = DelegatedRoutingClient::with_endpoints([first_endpoint, second_endpoint])
            .providers(&cid)
            .await
            .unwrap();

        assert_eq!(providers.len(), 2);
        assert!(providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some("peer-a")));
        assert!(providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some("peer-b")));
        assert_eq!(
            bitswap_provider_diversity(&providers, &DialPolicy::legacy()),
            2
        );
        for task in [first_task, second_task] {
            task.abort();
            let _ = task.await;
        }
    }

    #[tokio::test]
    async fn delegated_routing_returns_single_low_diversity_result_when_others_empty() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let (first_endpoint, first_task) = spawn_delegated_response(
            r#"{"Providers":[{"ID":"peer-a","Addrs":["/ip4/127.0.0.1/tcp/4001"]}]}"#,
        )
        .await;
        let (empty_endpoint, empty_task) = spawn_delegated_response(r#"{"Providers":[]}"#).await;

        let providers = DelegatedRoutingClient::with_endpoints([first_endpoint, empty_endpoint])
            .providers(&cid)
            .await
            .unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some("peer-a"));
        for task in [first_task, empty_task] {
            task.abort();
            let _ = task.await;
        }
    }

    #[tokio::test]
    async fn delegated_routing_low_diversity_merge_wait_is_bounded() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let (first_endpoint, first_task) = spawn_delegated_response(
            r#"{"Providers":[{"ID":"peer-a","Addrs":["/ip4/127.0.0.1/tcp/4001"]}]}"#,
        )
        .await;
        let (slow_endpoint, slow_task) = spawn_delayed_delegated_response(
            r#"{"Providers":[{"ID":"peer-b","Addrs":["/ip4/127.0.0.2/tcp/4001"]}]}"#,
            Duration::from_secs(5),
        )
        .await;

        let started = std::time::Instant::now();
        let providers = DelegatedRoutingClient::with_endpoints([first_endpoint, slow_endpoint])
            .providers(&cid)
            .await
            .unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some("peer-a"));
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "low-diversity delegated merge wait should stay bounded"
        );
        for task in [first_task, slow_task] {
            task.abort();
            let _ = task.await;
        }
    }

    #[tokio::test]
    async fn delegated_routing_self_hedges_slow_single_endpoint() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let (endpoint, task, request_count) = spawn_sequence_delegated_responses_with_delays(vec![
            (
                r#"{"Providers":[{"ID":"slow-peer","Addrs":["/dns4/slow.example/tcp/443/tls/http"]}]}"#,
                SINGLE_DELEGATED_ENDPOINT_SELF_HEDGE_AFTER + Duration::from_millis(300),
            ),
            (
                r#"{"Providers":[{"ID":"fast-peer","Addrs":["/dns4/fast.example/tcp/443/tls/http"]}]}"#,
                Duration::ZERO,
            ),
        ])
        .await;

        let started = std::time::Instant::now();
        let providers = DelegatedRoutingClient::new(endpoint)
            .providers(&cid)
            .await
            .unwrap();

        assert!(
            started.elapsed()
                < SINGLE_DELEGATED_ENDPOINT_SELF_HEDGE_AFTER + Duration::from_millis(250),
            "delegated self hedge should return before the first slow response"
        );
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some("fast-peer"));
        assert_eq!(
            request_count.load(Ordering::Relaxed),
            2,
            "slow single endpoint should receive a duplicate request"
        );
        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn observed_delegated_routing_records_provider_lookup_stats() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let (endpoint, task) = spawn_delegated_response(
            r#"{"Providers":[{"ID":"peer","Addrs":["/dns4/example.com/tcp/443/tls/http"]}]}"#,
        )
        .await;
        let stats = RoutingStatsHandle::default();
        let client = ProviderRoutingClient::from(DelegatedRoutingClient::new(endpoint))
            .with_stats(stats.clone());

        let providers = client.providers(&cid).await.unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(
            stats.snapshot(),
            RoutingStats {
                delegated_provider_lookups: 1,
                delegated_provider_results: 1,
                delegated_provider_errors: 0,
                dht_provider_lookups: 0,
                dht_provider_results: 0,
                dht_provider_errors: 0,
            }
        );
        task.abort();
        let _ = task.await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn auto_routing_augments_low_delegated_diversity_with_dht() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let delegated_peer = "peer";
        let (dht_peer, dht_addr, dht_task) = spawn_local_dht_provider(cid).await;
        let dht_peer_string = dht_peer.to_string();
        let (endpoint, delegated_task) = spawn_delegated_response_owned(format!(
            r#"{{"Providers":[{{"ID":"{delegated_peer}","Addrs":["/ip4/127.0.0.1/tcp/4101"]}}]}}"#
        ))
        .await;
        let stats = RoutingStatsHandle::default();
        let dht = LightDhtClient::new(vec![format!("{dht_addr}/p2p/{dht_peer}")])
            .with_query_timeout(Duration::from_secs(5))
            .with_max_providers(1);
        let client = ProviderRoutingClient::from(AutoRoutingClient::new(
            DelegatedRoutingClient::new(endpoint),
            dht,
        ))
        .with_stats(stats.clone());

        let providers = client.providers(&cid).await.unwrap();

        assert!(providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some(delegated_peer)));
        assert!(providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some(dht_peer_string.as_str())));
        assert_eq!(
            stats.snapshot(),
            RoutingStats {
                delegated_provider_lookups: 1,
                delegated_provider_results: 1,
                delegated_provider_errors: 0,
                dht_provider_lookups: 1,
                dht_provider_results: 1,
                dht_provider_errors: 0,
            }
        );
        delegated_task.abort();
        dht_task.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn auto_routing_bounds_low_diversity_dht_fallback_timeout() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let (endpoint, delegated_task) = spawn_delegated_response(
            r#"{"Providers":[{"ID":"peer-a","Addrs":["/ip4/127.0.0.1/tcp/4101"]}]}"#,
        )
        .await;
        let dht = LightDhtClient::new(vec![
            "/ip4/203.0.113.1/tcp/4001/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN"
                .to_string(),
        ])
        .with_query_timeout(Duration::from_secs(5))
        .with_max_providers(1);
        let stats = RoutingStatsHandle::default();
        let client = ProviderRoutingClient::from(AutoRoutingClient::new(
            DelegatedRoutingClient::new(endpoint),
            dht,
        ))
        .with_stats(stats.clone());

        let started = std::time::Instant::now();
        let providers = client.providers(&cid).await.unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some("peer-a"));
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "low-diversity DHT fallback should use the short fallback cap"
        );
        assert_eq!(
            stats.snapshot(),
            RoutingStats {
                delegated_provider_lookups: 1,
                delegated_provider_results: 1,
                delegated_provider_errors: 0,
                dht_provider_lookups: 1,
                dht_provider_results: 0,
                dht_provider_errors: 1,
            }
        );
        delegated_task.abort();
        let _ = delegated_task.await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn auto_routing_lab_skips_low_diversity_dht_for_single_wss_provider() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let peer = Keypair::generate_ed25519().public().to_peer_id();
        let peer_string = peer.to_string();
        let delegated_providers = vec![Provider::from_parts(
            Some(peer_string.clone()),
            vec!["/dnsaddr/bitswap-v3.pinata.cloud".to_string()],
        )
        .unwrap()];
        let dht = LightDhtClient::new(vec![
            "/ip4/203.0.113.1/tcp/4001/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN"
                .to_string(),
        ])
        .with_query_timeout(Duration::from_secs(5))
        .with_max_providers(1);
        let stats = RoutingStatsHandle::default();
        let client = AutoRoutingClient::new(DelegatedRoutingClient::new("http://127.0.0.1:1"), dht);

        let providers = client
            .providers_after_delegated_results_inner(&cid, delegated_providers, Some(&stats), true)
            .await
            .unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some(peer_string.as_str()));
        assert_eq!(
            stats.snapshot(),
            RoutingStats {
                delegated_provider_lookups: 0,
                delegated_provider_results: 0,
                delegated_provider_errors: 0,
                dht_provider_lookups: 0,
                dht_provider_results: 0,
                dht_provider_errors: 0,
            }
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn auto_routing_retries_empty_delegated_result_before_dht() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let (endpoint, delegated_task, request_count) = spawn_sequence_delegated_responses(vec![
            r#"{"Providers":[]}"#,
            r#"{"Providers":[{"ID":"peer-a","Addrs":["/ip4/127.0.0.1/tcp/4101"]},{"ID":"peer-b","Addrs":["/ip4/127.0.0.2/tcp/4101"]}]}"#,
        ])
        .await;
        let stats = RoutingStatsHandle::default();
        let dht = LightDhtClient::new(vec![
            "/ip4/203.0.113.1/tcp/4001/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN"
                .to_string(),
        ])
        .with_query_timeout(Duration::from_secs(5))
        .with_max_providers(1);
        let client = ProviderRoutingClient::from(AutoRoutingClient::new(
            DelegatedRoutingClient::new(endpoint),
            dht,
        ))
        .with_stats(stats.clone());

        let providers = client.providers(&cid).await.unwrap();

        assert_eq!(providers.len(), 2);
        assert!(providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some("peer-a")));
        assert!(providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some("peer-b")));
        assert_eq!(request_count.load(Ordering::Relaxed), 2);
        assert_eq!(
            stats.snapshot(),
            RoutingStats {
                delegated_provider_lookups: 2,
                delegated_provider_results: 2,
                delegated_provider_errors: 0,
                dht_provider_lookups: 0,
                dht_provider_results: 0,
                dht_provider_errors: 0,
            }
        );
        delegated_task.abort();
        let _ = delegated_task.await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn observed_light_dht_records_provider_lookup_stats() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let stats = RoutingStatsHandle::default();
        let client = ProviderRoutingClient::from(
            LightDhtClient::new(Vec::new()).with_query_timeout(Duration::from_millis(1)),
        )
        .with_stats(stats.clone());

        let err = client.providers(&cid).await.unwrap_err();

        assert!(matches!(err, RoutingError::Dht(_)));
        assert_eq!(
            stats.snapshot(),
            RoutingStats {
                delegated_provider_lookups: 0,
                delegated_provider_results: 0,
                delegated_provider_errors: 0,
                dht_provider_lookups: 1,
                dht_provider_results: 0,
                dht_provider_errors: 1,
            }
        );
    }

    /// The provider URL converter reads the multiaddr as the gate does
    /// (#44 adversarial review, round 2): the scheme, host and port of the
    /// URL it builds are the gate's. Splitting the text on `/` read a DNS
    /// label that looks like a protocol as the protocol.
    #[test]
    fn gate_http_shape_matches_the_real_provider_url_converter() {
        use freedom_ipfs_net::gate::{classify_url, Shape};
        for (text, expected_shape, expected_port, expected_url) in [
            ("/dns/https/http", Shape::Http, 80, "http://https/"),
            ("/dns/http/https", Shape::Https, 443, "https://http/"),
            ("/dns/tls/http", Shape::Http, 80, "http://tls/"),
            (
                "/dns/example.com/http",
                Shape::Http,
                80,
                "http://example.com/",
            ),
            (
                "/dns/example.com/https",
                Shape::Https,
                443,
                "https://example.com/",
            ),
            (
                "/dns/example.com/tls/http",
                Shape::Https,
                443,
                "https://example.com/",
            ),
            (
                "/dns4/example.com/tcp/8443/tls/http",
                Shape::Https,
                8443,
                "https://example.com:8443/",
            ),
            (
                "/ip6/2001:db8::1/tcp/8080/http",
                Shape::Http,
                8080,
                "http://[2001:db8::1]:8080/",
            ),
            (
                "/ip6/2001:db8::1/https",
                Shape::Https,
                443,
                "https://[2001:db8::1]/",
            ),
        ] {
            let addr: Multiaddr = text.parse().unwrap();
            let dial = classify_dialed(&addr).unwrap();
            assert_eq!(dial.shape, expected_shape, "{text}");
            assert_eq!(dial.port, Some(expected_port), "{text}");
            let provider = Provider::from_parts(None, vec![text.to_owned()]).unwrap();
            let url = &provider.http_urls[0];
            assert_eq!(url.as_str(), expected_url, "{text}");
            let read = classify_url(url).unwrap();
            assert_eq!(read.secure, dial.shape == Shape::Https, "{text}");
            assert_eq!(read.target, dial.target, "{text}");
            assert_eq!(
                Some(read.port),
                dial.port,
                "{text}: the gate's port must equal the converter's destination port"
            );
        }
    }

    /// IPv6 providers now have a URL; `/tls/sni/<name>/http` has none, rather
    /// than one downgraded to plain HTTP; and an address the gate refuses
    /// adds no URL, while the provider keeps its other ones.
    #[test]
    fn provider_urls_come_only_from_the_shapes_the_node_dials() {
        let provider = Provider::from_parts(
            Some("peer".into()),
            vec![
                "/ip6/2001:db8::1/tcp/8080/http".into(),
                "/dns4/example.com/tcp/443/tls/sni/example.com/http".into(),
                "/ip4/8.8.8.8/ip4/127.0.0.1/tcp/80/http".into(),
                "/dns4/example.com/tcp/443/http/extra".into(),
                "/dns4/a..b/tcp/80/http".into(),
                "/dns4/example.com/tcp/443/https".into(),
            ],
        )
        .unwrap();
        assert_eq!(provider.addrs.len(), 6);
        assert_eq!(
            provider
                .http_urls
                .iter()
                .map(Url::as_str)
                .collect::<Vec<_>>(),
            ["http://[2001:db8::1]:8080/", "https://example.com/"]
        );
    }

    fn direct_policy(addresses: freedom_ipfs_net::Addresses) -> DialPolicy {
        freedom_ipfs_net::Network::with_lookup(
            freedom_ipfs_net::NetworkPolicy::direct(
                freedom_ipfs_net::gate::ConfiguredTargets::new(),
                Url::parse("https://dns.example/dns-query").unwrap(),
                addresses,
            )
            .unwrap(),
            None,
        )
        .unwrap()
        .dial_policy()
    }

    /// The diversity counters count only addresses the policy can dial
    /// (design 0007, "Candidate choice knows the transports"); the legacy
    /// policy counts as before.
    #[test]
    fn diversity_counts_only_what_the_policy_can_dial() {
        use freedom_ipfs_net::gate::Nat64State;
        use freedom_ipfs_net::{Addresses, Nat64Handle, TransportPolicy};
        let peer = Keypair::generate_ed25519().public().to_peer_id();
        let refused_only = vec![Provider::from_parts(
            Some(peer.to_string()),
            vec![
                format!("/ip4/8.8.8.8/dns/x.onion/tcp/4001/p2p/{peer}"),
                format!("/dns4/x.onion/tcp/4001/p2p/{peer}"),
                "/dns4/x.onion/tcp/443/https".to_string(),
            ],
        )
        .unwrap()];
        let legacy = DialPolicy::legacy();
        let unchecked = direct_policy(Addresses::Unchecked);
        assert_eq!(bitswap_provider_diversity(&refused_only, &legacy), 1);
        assert_eq!(
            supported_direct_bitswap_provider_diversity(&refused_only, &legacy),
            1
        );
        assert_eq!(dialable_http_url_count(&refused_only, &legacy), 1);
        assert_eq!(bitswap_provider_diversity(&refused_only, &unchecked), 0);
        assert_eq!(
            supported_direct_bitswap_provider_diversity(&refused_only, &unchecked),
            0
        );
        assert_eq!(dialable_http_url_count(&refused_only, &unchecked), 0);

        // A loopback peer passes without the address table, not with it.
        let loopback = vec![Provider::from_parts(
            Some(peer.to_string()),
            vec![format!("/ip4/127.0.0.1/tcp/4001/p2p/{peer}")],
        )
        .unwrap()];
        let checked = direct_policy(Addresses::Checked(Nat64Handle::fixed(Nat64State::NONE)));
        assert_eq!(
            supported_direct_bitswap_provider_diversity(&loopback, &unchecked),
            1
        );
        assert_eq!(
            supported_direct_bitswap_provider_diversity(&loopback, &checked),
            0
        );
        assert_eq!(bitswap_provider_diversity(&loopback, &checked), 0);

        // QUIC only, under a TCP-only policy: not dialable.
        let quic_only = vec![Provider::from_parts(
            Some(peer.to_string()),
            vec![format!("/ip4/8.8.8.8/udp/4001/quic-v1/p2p/{peer}")],
        )
        .unwrap()];
        assert_eq!(
            supported_direct_bitswap_provider_diversity(&quic_only, &unchecked),
            1
        );
        let tcp_only = unchecked.clone().with_transports(TransportPolicy::TCP_ONLY);
        assert_eq!(
            supported_direct_bitswap_provider_diversity(&quic_only, &tcp_only),
            0
        );

        // A `/dnsaddr` for an onion doesn't make a single WSS or `/dnsaddr`
        // provider.
        let onion_dnsaddr = vec![Provider::from_parts(
            Some(peer.to_string()),
            vec![format!("/dnsaddr/peers.onion/p2p/{peer}")],
        )
        .unwrap()];
        assert!(single_supported_wss_or_dnsaddr_bitswap_provider(
            &onion_dnsaddr,
            &legacy
        ));
        assert!(!single_supported_wss_or_dnsaddr_bitswap_provider(
            &onion_dnsaddr,
            &unchecked
        ));
    }

    #[test]
    fn rejects_malformed_delegated_provider_responses() {
        assert!(matches!(
            parse_provider_response("not-json").unwrap_err(),
            RoutingError::InvalidResponse(_)
        ));
    }

    /// An address no provider URL can be built from drops that URL, not the
    /// provider: it keeps its other addresses and URLs.
    #[test]
    fn an_address_without_a_url_drops_the_url_not_the_provider() {
        let providers = parse_provider_response(
            r#"{"Providers":[{"ID":"peer","Addrs":["/tcp/443/tls/http","/dns4/example.com/tcp/443/tls/http","/ip4/8.8.8.8/tcp/4001"]}]}"#,
        )
        .unwrap();
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].addrs.len(), 3);
        assert_eq!(
            providers[0]
                .http_urls
                .iter()
                .map(Url::as_str)
                .collect::<Vec<_>>(),
            ["https://example.com/"]
        );
    }

    #[test]
    fn caps_delegated_provider_records() {
        let providers = (0..(MAX_DELEGATED_ROUTING_PROVIDERS + 8))
            .map(|index| {
                Provider::from_parts(
                    Some(format!("peer-{index}")),
                    vec![format!("/ip4/127.0.0.1/tcp/{}", 4000 + index)],
                )
                .unwrap()
            })
            .collect::<Vec<_>>();

        let capped = limit_delegated_providers(providers);

        assert_eq!(capped.len(), MAX_DELEGATED_ROUTING_PROVIDERS);
        assert_eq!(capped[0].id.as_deref(), Some("peer-0"));
        let last_expected = format!("peer-{}", MAX_DELEGATED_ROUTING_PROVIDERS - 1);
        assert_eq!(
            capped[MAX_DELEGATED_ROUTING_PROVIDERS - 1].id.as_deref(),
            Some(last_expected.as_str())
        );
    }

    #[tokio::test]
    async fn delegated_routing_returns_after_enough_streamed_http_providers() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let fast_head = (0..STREAMING_DELEGATED_HTTP_PROVIDER_TARGET)
            .map(|index| {
                format!(
                    r#"{{"ID":"peer-{index}","Addrs":["/dns4/provider-{index}.example/tcp/443/tls/http"]}}"#
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let slow_tail = r#"{"ID":"late-peer","Addrs":["/dns4/late.example/tcp/443/tls/http"]}"#;
        let (endpoint, task) =
            spawn_streaming_delegated_response(fast_head, slow_tail.into(), Duration::from_secs(2))
                .await;

        let providers = tokio::time::timeout(
            Duration::from_millis(500),
            DelegatedRoutingClient::new(endpoint).providers(&cid),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(providers.len(), STREAMING_DELEGATED_HTTP_PROVIDER_TARGET);
        assert_eq!(
            providers[0].http_urls[0].as_str(),
            "https://provider-0.example/"
        );
        assert!(!providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some("late-peer")));
        task.abort();
        let _ = task.await;
    }

    /// Records that share one HTTP URL count once toward the streaming
    /// target: three peer IDs announcing one gateway don't end the lookup
    /// before a fourth provider's URL arrives (freedom-core #767: three
    /// records on one refused gateway hid a working fourth).
    #[tokio::test]
    async fn streamed_records_on_one_http_url_count_once_toward_the_target() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let shared = |index: usize| {
            format!(r#"{{"ID":"peer-{index}","Addrs":["/dns4/shared.example/tcp/443/tls/http"]}}"#)
        };
        let fast_head = (0..STREAMING_DELEGATED_HTTP_PROVIDER_TARGET)
            .map(shared)
            .chain([
                r#"{"ID":"other-peer","Addrs":["/dns4/other.example/tcp/443/tls/http"]}"#.into(),
            ])
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let slow_tail = r#"{"ID":"late-peer","Addrs":["/dns4/late.example/tcp/443/tls/http"]}"#;
        let (endpoint, task) =
            spawn_streaming_delegated_response(fast_head, slow_tail.into(), Duration::from_secs(2))
                .await;

        let providers = tokio::time::timeout(
            Duration::from_millis(1_000),
            DelegatedRoutingClient::new(endpoint).providers(&cid),
        )
        .await
        .unwrap()
        .unwrap();

        let urls = providers
            .iter()
            .flat_map(|provider| provider.http_urls.iter().map(Url::as_str))
            .collect::<Vec<_>>();
        assert!(urls.contains(&"https://other.example/"), "{urls:?}");
        assert_eq!(
            providers.len(),
            STREAMING_DELEGATED_HTTP_PROVIDER_TARGET + 1,
            "the first HTTP provider's grace ends the lookup, not the late tail"
        );
        assert_eq!(
            dialable_http_url_count(&providers, &DialPolicy::legacy()),
            2
        );
        task.abort();
        let _ = task.await;
    }

    /// A delegated router whose chunked answer gives `chunks`, one HTTP chunk
    /// each, then `tail` as is, all in one write; the connection then stays
    /// open. A malformed `tail` fails the client's body stream on the read
    /// after the chunks, before any timer of the lookup's can fire.
    async fn spawn_chunked_delegated_response(chunks: Vec<String>, tail: &'static str) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0u8; 4096];
            let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut request).await;
            let mut response = String::from(
                "HTTP/1.1 200 OK\r\ncontent-type: application/x-ndjson\r\ntransfer-encoding: chunked\r\n\r\n",
            );
            for chunk in chunks {
                response.push_str(&format!("{:x}\r\n{chunk}\r\n", chunk.len()));
            }
            response.push_str(tail);
            tokio::io::AsyncWriteExt::write_all(&mut stream, response.as_bytes())
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
        });
        format!("http://{addr}/routing/v1")
    }

    async fn spawn_cut_delegated_response(lines: String) -> String {
        spawn_chunked_delegated_response(vec![lines], "zz\r\n").await
    }

    async fn streamed_lookup(
        endpoint: String,
        max_bytes: usize,
    ) -> Result<LimitedProviderResponse> {
        let response = reqwest::get(format!("{endpoint}/providers/test"))
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_millis(1_000),
            limited_response_providers(response, max_bytes, &DialPolicy::legacy()),
        )
        .await
        .unwrap()
    }

    fn records_on_one_url(count: usize, prefix: &str) -> String {
        (0..count)
            .map(|index| {
                format!(
                    "{{\"ID\":\"{prefix}-{index}\",\"Addrs\":[\"/dns4/shared.example/tcp/443/tls/http\"]}}\n"
                )
            })
            .collect()
    }

    /// A stream cut short after records that, one per record, meet the HTTP
    /// target keeps them: the lookup returned with them there before URLs
    /// were counted once (Codex's round 1 on #97). Cut short before that,
    /// it is still an error (round 2).
    #[tokio::test]
    async fn a_stream_cut_short_keeps_its_records_only_where_they_met_the_old_target() {
        let cut = |count| async move {
            streamed_lookup(
                spawn_cut_delegated_response(records_on_one_url(count, "peer")).await,
                MAX_DELEGATED_ROUTING_RESPONSE_BYTES,
            )
            .await
        };

        let kept = cut(STREAMING_DELEGATED_HTTP_PROVIDER_TARGET).await.unwrap();
        assert_eq!(
            kept.providers.len(),
            STREAMING_DELEGATED_HTTP_PROVIDER_TARGET
        );
        assert_eq!(
            kept.stats.line_count,
            STREAMING_DELEGATED_HTTP_PROVIDER_TARGET
        );
        assert!(!kept.stats.target_returned_early);

        let short = cut(STREAMING_DELEGATED_HTTP_PROVIDER_TARGET - 1).await;
        assert!(matches!(short, Err(RoutingError::Http(_))), "{short:?}");
    }

    /// The other ways a stream ends early, after records that met the HTTP
    /// target one per record: a line that doesn't parse, and the size cap.
    /// Before URLs were counted once the lookup returned before reading
    /// either, so the records stay its answer. Short of that target, both
    /// are still errors (Codex's round 3 on #97).
    #[tokio::test]
    async fn a_bad_line_or_the_size_cap_after_the_old_target_keeps_the_records() {
        let target = STREAMING_DELEGATED_HTTP_PROVIDER_TARGET;
        let bad_line = |count| {
            let mut lines = records_on_one_url(count, "peer");
            lines.push_str("{not json\n");
            lines
        };

        let kept = streamed_lookup(
            spawn_chunked_delegated_response(vec![bad_line(target)], "0\r\n\r\n").await,
            MAX_DELEGATED_ROUTING_RESPONSE_BYTES,
        )
        .await
        .unwrap();
        assert_eq!(kept.providers.len(), target);
        let short = streamed_lookup(
            spawn_chunked_delegated_response(vec![bad_line(target - 1)], "0\r\n\r\n").await,
            MAX_DELEGATED_ROUTING_RESPONSE_BYTES,
        )
        .await;
        assert!(
            matches!(short, Err(RoutingError::InvalidResponse(_))),
            "{short:?}"
        );

        let over_the_cap = |count| {
            let head = records_on_one_url(count, "peer");
            let cap = head.len() + 16;
            (vec![head, "x".repeat(64)], cap)
        };
        let (chunks, cap) = over_the_cap(target);
        let kept = streamed_lookup(
            spawn_chunked_delegated_response(chunks, "0\r\n\r\n").await,
            cap,
        )
        .await
        .unwrap();
        assert_eq!(kept.providers.len(), target);
        let (chunks, cap) = over_the_cap(target - 1);
        let short = streamed_lookup(
            spawn_chunked_delegated_response(chunks, "0\r\n\r\n").await,
            cap,
        )
        .await;
        assert!(
            matches!(&short, Err(RoutingError::InvalidResponse(message)) if message.contains("exceeded")),
            "{short:?}"
        );
    }

    /// Two routers: the first answers two peer IDs on one URL, then its
    /// stream breaks; the second answers later with another provider. The
    /// broken answer stays an error, so the merge waits for the second
    /// router rather than ending on the first's two IDs (Codex's round 2 on
    /// #97).
    #[tokio::test]
    async fn a_cut_answer_short_of_the_target_leaves_the_other_router_to_answer() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let cut = spawn_cut_delegated_response(records_on_one_url(2, "cut")).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0u8; 4096];
            let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut request).await;
            tokio::time::sleep(Duration::from_millis(300)).await;
            let body =
                "{\"ID\":\"late-peer\",\"Addrs\":[\"/dns4/late.example/tcp/443/tls/http\"]}\n";
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/x-ndjson\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            tokio::io::AsyncWriteExt::write_all(&mut stream, response.as_bytes())
                .await
                .unwrap();
        });
        let late = format!("http://{addr}/routing/v1");

        let providers = tokio::time::timeout(
            Duration::from_secs(5),
            DelegatedRoutingClient::with_endpoints([cut, late]).providers(&cid),
        )
        .await
        .unwrap()
        .unwrap();
        let ids = providers
            .iter()
            .filter_map(|provider| provider.id.as_deref())
            .collect::<Vec<_>>();
        assert_eq!(ids, ["late-peer"]);
    }

    #[tokio::test]
    async fn streamed_delegated_response_reports_response_stats() {
        let fast_head = (0..STREAMING_DELEGATED_HTTP_PROVIDER_TARGET)
            .map(|index| {
                format!(
                    r#"{{"ID":"peer-{index}","Addrs":["/dns4/provider-{index}.example/tcp/443/tls/http"]}}"#
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let slow_tail = r#"{"ID":"late-peer","Addrs":["/dns4/late.example/tcp/443/tls/http"]}"#;
        let (endpoint, task) =
            spawn_streaming_delegated_response(fast_head, slow_tail.into(), Duration::from_secs(2))
                .await;
        let response = reqwest::get(format!("{endpoint}/providers/test"))
            .await
            .unwrap();

        let response = tokio::time::timeout(
            Duration::from_millis(500),
            limited_response_providers(
                response,
                MAX_DELEGATED_ROUTING_RESPONSE_BYTES,
                &DialPolicy::legacy(),
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(
            response.providers.len(),
            STREAMING_DELEGATED_HTTP_PROVIDER_TARGET
        );
        assert_eq!(
            response.stats.http_provider_count,
            STREAMING_DELEGATED_HTTP_PROVIDER_TARGET
        );
        assert_eq!(
            response.stats.line_count,
            STREAMING_DELEGATED_HTTP_PROVIDER_TARGET
        );
        assert!(response.stats.bytes_read > 0);
        assert!(response.stats.first_chunk_elapsed.is_some());
        assert!(response.stats.first_http_provider_elapsed.is_some());
        assert!(response.stats.target_met_elapsed.is_some());
        assert!(response.stats.target_returned_early);
        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn streamed_delegated_response_returns_after_first_http_provider_grace() {
        let fast_head = r#"{"ID":"peer-0","Addrs":["/dns4/provider-0.example/tcp/443/tls/http"]}"#
            .to_string()
            + "\n";
        let slow_tail = r#"{"ID":"late-peer","Addrs":["/dns4/late.example/tcp/443/tls/http"]}"#;
        let (endpoint, task) =
            spawn_streaming_delegated_response(fast_head, slow_tail.into(), Duration::from_secs(2))
                .await;
        let response = reqwest::get(format!("{endpoint}/providers/test"))
            .await
            .unwrap();

        let response = tokio::time::timeout(
            Duration::from_millis(800),
            limited_response_providers(
                response,
                MAX_DELEGATED_ROUTING_RESPONSE_BYTES,
                &DialPolicy::legacy(),
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(response.providers.len(), 1);
        assert_eq!(response.providers[0].id.as_deref(), Some("peer-0"));
        assert_eq!(response.stats.http_provider_count, 1);
        assert_eq!(response.stats.line_count, 1);
        assert!(response.stats.first_http_provider_elapsed.is_some());
        assert!(response.stats.target_met_elapsed.is_none());
        assert!(!response.stats.target_returned_early);
        assert!(!response
            .providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some("late-peer")));
        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn streamed_delegated_response_can_return_after_direct_bitswap_target() {
        let fast_head = (0..STREAMING_DELEGATED_DIRECT_BITSWAP_PROVIDER_TARGET)
            .map(|index| {
                format!(
                    r#"{{"ID":"{}","Addrs":["/ip4/127.0.0.{}/tcp/{}"]}}"#,
                    Keypair::generate_ed25519().public().to_peer_id(),
                    index + 1,
                    4100 + index
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let slow_tail = r#"{"ID":"late-peer","Addrs":["/dns4/late.example/tcp/443/tls/http"]}"#;
        let (endpoint, task) =
            spawn_streaming_delegated_response(fast_head, slow_tail.into(), Duration::from_secs(2))
                .await;
        let response = reqwest::get(format!("{endpoint}/providers/test"))
            .await
            .unwrap();

        let response = tokio::time::timeout(
            Duration::from_millis(500),
            limited_response_providers_with_direct_bitswap_target(
                response,
                MAX_DELEGATED_ROUTING_RESPONSE_BYTES,
                true,
                Duration::ZERO,
                &DialPolicy::legacy(),
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(
            supported_direct_bitswap_provider_diversity(&response.providers, &DialPolicy::legacy()),
            STREAMING_DELEGATED_DIRECT_BITSWAP_PROVIDER_TARGET
        );
        assert_eq!(response.stats.target_kind, Some("direct_bitswap"));
        assert!(response.stats.target_met_elapsed.is_some());
        assert!(response.stats.target_returned_early);
        assert_eq!(response.stats.http_provider_count, 0);
        assert!(!response
            .providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some("late-peer")));
        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn direct_bitswap_target_waits_for_http_tail_inside_grace() {
        let fast_head = (0..STREAMING_DELEGATED_DIRECT_BITSWAP_PROVIDER_TARGET)
            .map(|index| {
                format!(
                    r#"{{"ID":"{}","Addrs":["/ip4/127.0.0.{}/tcp/{}"]}}"#,
                    Keypair::generate_ed25519().public().to_peer_id(),
                    index + 1,
                    4100 + index
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let http_tail = (0..STREAMING_DELEGATED_HTTP_PROVIDER_TARGET)
            .map(|index| {
                format!(
                    r#"{{"ID":"http-peer-{index}","Addrs":["/dns4/provider-{index}.example/tcp/443/tls/http"]}}"#
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let (endpoint, task) = spawn_streaming_delegated_response(
            fast_head,
            http_tail,
            Duration::from_millis(
                (STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET_GRACE.as_millis() as u64) / 2,
            ),
        )
        .await;
        let response = reqwest::get(format!("{endpoint}/providers/test"))
            .await
            .unwrap();

        let response = tokio::time::timeout(
            Duration::from_millis(500),
            limited_response_providers_with_direct_bitswap_target(
                response,
                MAX_DELEGATED_ROUTING_RESPONSE_BYTES,
                true,
                Duration::ZERO,
                &DialPolicy::legacy(),
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(
            response.stats.http_provider_count,
            STREAMING_DELEGATED_HTTP_PROVIDER_TARGET
        );
        assert_eq!(response.stats.target_kind, Some("http_provider"));
        assert!(response.stats.target_returned_early);
        assert!(response
            .providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some("http-peer-0")));
        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn direct_bitswap_target_can_wait_for_min_elapsed_floor() {
        let fast_head = (0..STREAMING_DELEGATED_DIRECT_BITSWAP_PROVIDER_TARGET)
            .map(|index| {
                format!(
                    r#"{{"ID":"{}","Addrs":["/ip4/127.0.0.{}/tcp/{}"]}}"#,
                    Keypair::generate_ed25519().public().to_peer_id(),
                    index + 1,
                    4100 + index
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let slow_tail = r#"{"ID":"late-peer","Addrs":["/dns4/late.example/tcp/443/tls/http"]}"#;
        let (endpoint, task) =
            spawn_streaming_delegated_response(fast_head, slow_tail.into(), Duration::from_secs(1))
                .await;
        let response = reqwest::get(format!("{endpoint}/providers/test"))
            .await
            .unwrap();

        let min_elapsed = Duration::from_millis(250);
        let started = Instant::now();
        let response = tokio::time::timeout(
            Duration::from_millis(700),
            limited_response_providers_with_direct_bitswap_target(
                response,
                MAX_DELEGATED_ROUTING_RESPONSE_BYTES,
                true,
                min_elapsed,
                &DialPolicy::legacy(),
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert!(
            started.elapsed() >= Duration::from_millis(200),
            "direct Bitswap target should wait for the configured floor before returning"
        );
        assert_eq!(response.stats.target_kind, Some("direct_bitswap"));
        assert!(response.stats.target_returned_early);
        assert!(!response
            .providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some("late-peer")));
        task.abort();
        let _ = task.await;
    }

    #[test]
    fn direct_bitswap_target_ignores_http_relay_and_peerless_addrs() {
        let peer = Keypair::generate_ed25519().public().to_peer_id();
        let providers = vec![
            Provider::from_parts(
                Some(peer.to_string()),
                vec![
                    "/dns4/provider.example/tcp/443/tls/http".to_string(),
                    "/ip4/127.0.0.1/tcp/4001/p2p-circuit".to_string(),
                    "/ip4/127.0.0.1/udp/4001/quic-v1/webtransport".to_string(),
                    "/ip4/127.0.0.1/tcp/4001".to_string(),
                ],
            )
            .unwrap(),
            Provider::from_parts(None, vec!["/ip4/127.0.0.2/tcp/4002".to_string()]).unwrap(),
        ];

        assert_eq!(
            supported_direct_bitswap_provider_diversity(&providers, &DialPolicy::legacy()),
            1
        );
    }

    #[test]
    fn detects_single_supported_wss_or_dnsaddr_bitswap_provider() {
        let peer = Keypair::generate_ed25519().public().to_peer_id();
        let peer_two = Keypair::generate_ed25519().public().to_peer_id();
        let single_wss = vec![Provider::from_parts(
            Some(peer.to_string()),
            vec!["/dns4/bitswap-v3.pinata.cloud/tcp/443/wss".to_string()],
        )
        .unwrap()];
        assert!(single_supported_wss_or_dnsaddr_bitswap_provider(
            &single_wss,
            &DialPolicy::legacy()
        ));

        let single_dnsaddr = vec![Provider::from_parts(
            Some(peer.to_string()),
            vec!["/dnsaddr/bitswap-v3.pinata.cloud".to_string()],
        )
        .unwrap()];
        assert!(single_supported_wss_or_dnsaddr_bitswap_provider(
            &single_dnsaddr,
            &DialPolicy::legacy()
        ));

        let mixed_wss_and_tcp = vec![Provider::from_parts(
            Some(peer.to_string()),
            vec![
                "/dns4/bitswap-v3.pinata.cloud/tcp/443/wss".to_string(),
                "/ip4/127.0.0.1/tcp/4001".to_string(),
            ],
        )
        .unwrap()];
        assert!(!single_supported_wss_or_dnsaddr_bitswap_provider(
            &mixed_wss_and_tcp,
            &DialPolicy::legacy()
        ));

        let two_wss = vec![
            Provider::from_parts(
                Some(peer.to_string()),
                vec!["/dns4/bitswap-a.example/tcp/443/wss".to_string()],
            )
            .unwrap(),
            Provider::from_parts(
                Some(peer_two.to_string()),
                vec!["/dns4/bitswap-b.example/tcp/443/wss".to_string()],
            )
            .unwrap(),
        ];
        assert!(!single_supported_wss_or_dnsaddr_bitswap_provider(
            &two_wss,
            &DialPolicy::legacy()
        ));

        let http_only = vec![Provider::from_parts(
            Some(peer.to_string()),
            vec!["/dns4/provider.example/tcp/443/tls/http".to_string()],
        )
        .unwrap()];
        assert!(!single_supported_wss_or_dnsaddr_bitswap_provider(
            &http_only,
            &DialPolicy::legacy()
        ));
    }

    #[test]
    fn direct_bitswap_target_min_elapsed_parses_override() {
        assert_eq!(
            streaming_delegated_direct_bitswap_target_min_elapsed_from_env_value(None),
            Duration::ZERO
        );
        assert_eq!(
            streaming_delegated_direct_bitswap_target_min_elapsed_from_env_value(Some("250")),
            Duration::from_millis(250)
        );
        assert_eq!(
            streaming_delegated_direct_bitswap_target_min_elapsed_from_env_value(Some("bad")),
            Duration::ZERO
        );
    }

    #[test]
    fn delegated_self_hedge_after_parses_override() {
        assert_eq!(
            single_delegated_endpoint_self_hedge_after_from_env_value(None),
            SINGLE_DELEGATED_ENDPOINT_SELF_HEDGE_AFTER
        );
        assert_eq!(
            single_delegated_endpoint_self_hedge_after_from_env_value(Some("250")),
            Duration::from_millis(250)
        );
        assert_eq!(
            single_delegated_endpoint_self_hedge_after_from_env_value(Some("0")),
            Duration::from_millis(0)
        );
        assert_eq!(
            single_delegated_endpoint_self_hedge_after_from_env_value(Some("bad")),
            SINGLE_DELEGATED_ENDPOINT_SELF_HEDGE_AFTER
        );
    }

    #[tokio::test]
    async fn rejects_oversized_delegated_response_body() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let response =
                b"HTTP/1.1 200 OK\r\ncontent-length: 8\r\nconnection: close\r\n\r\n12345678";
            tokio::io::AsyncWriteExt::write_all(&mut stream, response)
                .await
                .unwrap();
        });

        let response = reqwest::get(format!("http://{addr}/routing/v1/providers/test"))
            .await
            .unwrap();
        let err = limited_response_providers(response, 4, &DialPolicy::legacy())
            .await
            .unwrap_err();

        assert!(matches!(err, RoutingError::InvalidResponse(_)));
        task.await.unwrap();
    }

    async fn spawn_delegated_response(body: &'static str) -> (String, tokio::task::JoinHandle<()>) {
        spawn_delegated_response_owned(body.to_string()).await
    }

    async fn spawn_delayed_delegated_response(
        body: &'static str,
        delay: Duration,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let body = body.to_string();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0u8; 4096];
            let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut request).await;
            tokio::time::sleep(delay).await;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            tokio::io::AsyncWriteExt::write_all(&mut stream, response.as_bytes())
                .await
                .unwrap();
        });
        (format!("http://{addr}/routing/v1"), task)
    }

    async fn spawn_delegated_response_owned(body: String) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0u8; 4096];
            let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut request).await;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            tokio::io::AsyncWriteExt::write_all(&mut stream, response.as_bytes())
                .await
                .unwrap();
        });
        (format!("http://{addr}/routing/v1"), task)
    }

    async fn spawn_streaming_delegated_response(
        fast_head: String,
        slow_tail: String,
        tail_delay: Duration,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0u8; 4096];
            let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut request).await;
            let response_head = b"HTTP/1.1 200 OK\r\ncontent-type: application/x-ndjson\r\nconnection: close\r\n\r\n";
            tokio::io::AsyncWriteExt::write_all(&mut stream, response_head)
                .await
                .unwrap();
            tokio::io::AsyncWriteExt::write_all(&mut stream, fast_head.as_bytes())
                .await
                .unwrap();
            tokio::time::sleep(tail_delay).await;
            let _ = tokio::io::AsyncWriteExt::write_all(&mut stream, slow_tail.as_bytes()).await;
        });
        (format!("http://{addr}/routing/v1"), task)
    }

    async fn spawn_sequence_delegated_responses(
        bodies: Vec<&'static str>,
    ) -> (
        String,
        tokio::task::JoinHandle<()>,
        Arc<std::sync::atomic::AtomicU64>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let request_count = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let task_request_count = request_count.clone();
        let bodies = bodies.into_iter().map(str::to_string).collect::<Vec<_>>();
        let task = tokio::spawn(async move {
            for body in bodies {
                let (mut stream, _) = listener.accept().await.unwrap();
                task_request_count.fetch_add(1, Ordering::Relaxed);
                let mut request = vec![0u8; 4096];
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut request).await;
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                tokio::io::AsyncWriteExt::write_all(&mut stream, response.as_bytes())
                    .await
                    .unwrap();
            }
        });
        (format!("http://{addr}/routing/v1"), task, request_count)
    }

    async fn spawn_sequence_delegated_responses_with_delays(
        responses: Vec<(&'static str, Duration)>,
    ) -> (
        String,
        tokio::task::JoinHandle<()>,
        Arc<std::sync::atomic::AtomicU64>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let request_count = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let task_request_count = request_count.clone();
        let responses = responses
            .into_iter()
            .map(|(body, delay)| (body.to_string(), delay))
            .collect::<std::collections::VecDeque<_>>();
        let responses = Arc::new(tokio::sync::Mutex::new(responses));
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let Some((body, delay)) = responses.lock().await.pop_front() else {
                    break;
                };
                let request_count = task_request_count.clone();
                tokio::spawn(async move {
                    request_count.fetch_add(1, Ordering::Relaxed);
                    let mut request = vec![0u8; 4096];
                    let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut request).await;
                    tokio::time::sleep(delay).await;
                    let response = format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ =
                        tokio::io::AsyncWriteExt::write_all(&mut stream, response.as_bytes()).await;
                });
            }
        });
        (format!("http://{addr}/routing/v1"), task, request_count)
    }

    #[test]
    fn parses_dht_bootstrap_multiaddr() {
        let (peer, addr) = parse_p2p_multiaddr(
            "/dnsaddr/ny5.bootstrap.libp2p.io/p2p/QmQCU2EcMqAqQPR2i9bChDtGNJchTbq5TbXJJ16u19uLTa",
        )
        .unwrap();
        assert_eq!(
            peer.to_string(),
            "QmQCU2EcMqAqQPR2i9bChDtGNJchTbq5TbXJJ16u19uLTa"
        );
        assert_eq!(addr.to_string(), "/dnsaddr/ny5.bootstrap.libp2p.io");
    }

    #[test]
    fn configures_max_dht_providers_with_floor() {
        assert_eq!(
            LightDhtClient::default()
                .with_max_providers(4)
                .max_providers,
            4
        );
        assert_eq!(
            LightDhtClient::default()
                .with_max_providers(0)
                .max_providers,
            1
        );
    }

    #[test]
    fn configures_dht_query_timeout_with_floor() {
        assert_eq!(
            LightDhtClient::default()
                .with_query_timeout(Duration::from_secs(7))
                .query_timeout,
            Duration::from_secs(7)
        );
        assert_eq!(
            LightDhtClient::default()
                .with_query_timeout(Duration::ZERO)
                .query_timeout,
            Duration::from_secs(1)
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn light_dht_swarm_is_client_mode_and_has_no_listeners() {
        let swarm = build_dht_swarm(Duration::from_secs(5), None).await.unwrap();

        assert!(matches!(swarm.behaviour().kad.mode(), kad::Mode::Client));
        assert_eq!(swarm.listeners().count(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn light_dht_finds_provider_from_local_server_peer() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let (peer_id, addr, swarm_task) = spawn_local_dht_provider(cid).await;
        let bootstrap = format!("{addr}/p2p/{peer_id}");

        let providers = LightDhtClient::new(vec![bootstrap])
            .with_query_timeout(Duration::from_secs(5))
            .with_max_providers(1)
            .providers(&cid)
            .await
            .unwrap();

        let expected_peer_id = peer_id.to_string();
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some(expected_peer_id.as_str()));
        assert!(providers[0].addrs.iter().any(|provider_addr| {
            provider_addr == &addr.to_string() || provider_addr.starts_with("/ip4/127.0.0.1/tcp/")
        }));
        swarm_task.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dht_ipns_resolver_reads_verified_record_from_local_server_peer() {
        let value = "/ipfs/bafkqaddwgevxmmraojswg33smq";
        let (name, record) = signed_ipns_record(value);
        let (peer_id, addr, swarm_task) = spawn_local_dht_record(&name, record).await;
        let bootstrap = format!("{addr}/p2p/{peer_id}");
        let resolver = DhtIpnsResolver::new(
            LightDhtClient::new(vec![bootstrap]).with_query_timeout(Duration::from_secs(5)),
        );

        let resolved = resolver.resolve_ipns(&name).await.unwrap();

        assert_eq!(resolved.value, value);
        assert_eq!(resolved.sequence, 7);
        swarm_task.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "network smoke test against the public Amino DHT; set FREEDOM_IPFS_LIVE_DHT_CID"]
    async fn live_light_dht_finds_public_providers() {
        let Ok(cid) = std::env::var("FREEDOM_IPFS_LIVE_DHT_CID") else {
            eprintln!(
                "skipping public DHT smoke; set FREEDOM_IPFS_LIVE_DHT_CID to a CID with known Amino DHT providers"
            );
            return;
        };
        let cid = cid.parse::<Cid>().unwrap();
        let providers = LightDhtClient::default()
            .with_query_timeout(Duration::from_secs(30))
            .providers(&cid)
            .await
            .unwrap();
        eprintln!("DHT found {} providers for {cid}", providers.len());
        for provider in &providers {
            eprintln!(
                "provider {} addrs={:?}",
                provider.id.as_deref().unwrap_or("<unknown>"),
                provider.addrs
            );
        }
        assert!(!providers.is_empty());
    }

    fn signed_ipns_record(value: &str) -> (String, Vec<u8>) {
        let keypair = Keypair::generate_ed25519();
        let public = keypair.public();
        let name = Cid::new_v1(
            LIBP2P_KEY_CODEC,
            Multihash::<64>::from_bytes(&public.to_peer_id().to_bytes()).unwrap(),
        )
        .to_string();
        let data = ipns_data(value);
        let mut signed = IPNS_SIGNATURE_PREFIX.to_vec();
        signed.extend_from_slice(&data);
        let signature = keypair.sign(&signed).unwrap();

        let entry = TestIpnsEntry {
            signature_v2: Some(signature),
            data: Some(data),
            ..TestIpnsEntry::default()
        };
        (name, entry.encode_to_vec())
    }

    fn ipns_data(value: &str) -> Vec<u8> {
        let mut map = BTreeMap::new();
        map.insert("Sequence".to_string(), Ipld::Integer(7));
        map.insert("TTL".to_string(), Ipld::Integer(300_000_000_000));
        map.insert(
            "Validity".to_string(),
            Ipld::Bytes(TEST_IPNS_VALIDITY.as_bytes().to_vec()),
        );
        map.insert("ValidityType".to_string(), Ipld::Integer(0));
        map.insert("Value".to_string(), Ipld::Bytes(value.as_bytes().to_vec()));
        serde_ipld_dagcbor::to_vec(&Ipld::Map(map)).unwrap()
    }

    async fn spawn_local_dht_provider(
        cid: Cid,
    ) -> (PeerId, Multiaddr, tokio::task::JoinHandle<()>) {
        let mut swarm = build_local_dht_server().await;
        let peer_id = *swarm.local_peer_id();
        swarm
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
            .unwrap();
        let addr = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
                break address;
            }
        };
        let key = kad::RecordKey::new(&cid.hash().to_bytes());
        let provider = kad::ProviderRecord::new(key, peer_id, vec![addr.clone()]);
        swarm
            .behaviour_mut()
            .store_mut()
            .add_provider(provider)
            .unwrap();

        let task = tokio::spawn(async move {
            loop {
                let _ = swarm.select_next_some().await;
            }
        });
        (peer_id, addr, task)
    }

    async fn spawn_local_dht_record(
        name: &str,
        value: Vec<u8>,
    ) -> (PeerId, Multiaddr, tokio::task::JoinHandle<()>) {
        let mut swarm = build_local_dht_server().await;
        let peer_id = *swarm.local_peer_id();
        swarm
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
            .unwrap();
        let addr = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
                break address;
            }
        };
        let key = kad::RecordKey::new(&ipns_dht_record_key(name).unwrap());
        swarm
            .behaviour_mut()
            .store_mut()
            .put(kad::Record::new(key, value))
            .unwrap();

        let task = tokio::spawn(async move {
            loop {
                let _ = swarm.select_next_some().await;
            }
        });
        (peer_id, addr, task)
    }

    /// A canary: a TCP listener that counts the connections it accepts.
    fn transport_canary() -> (u16, Arc<std::sync::atomic::AtomicUsize>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = accepted.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                drop(stream);
            }
        });
        (port, accepted)
    }

    async fn reached(accepted: &std::sync::atomic::AtomicUsize, limit: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + limit;
        while tokio::time::Instant::now() < deadline {
            if accepted.load(std::sync::atomic::Ordering::SeqCst) > 0 {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        accepted.load(std::sync::atomic::Ordering::SeqCst) > 0
    }

    /// The #45 lifecycle review's probe (finding 1): a node's DHT dials
    /// through its network, so once the network is revoked it opens no
    /// socket; unrevoked (the control), the same lookup dials the bootstrap
    /// peer.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_revoked_networks_dht_opens_no_socket() {
        for revoked in [true, false] {
            let (port, accepted) = transport_canary();
            let peer = Keypair::generate_ed25519().public().to_peer_id();
            let network = freedom_ipfs_net::Network::legacy();
            let dht = LightDhtClient::new(vec![format!("/ip4/127.0.0.1/tcp/{port}/p2p/{peer}")])
                .with_query_timeout(Duration::from_secs(1))
                .with_network(&network);
            if revoked {
                network.revoke();
            }
            let cid = Cid::new_v1(0x55, Multihash::<64>::wrap(0x12, &[7; 32]).unwrap());
            let query = tokio::spawn(async move { dht.providers(&cid).await });
            let reached =
                reached(&accepted, Duration::from_secs(if revoked { 1 } else { 5 })).await;
            query.abort();
            assert_eq!(reached, !revoked, "revoked: {revoked}");
        }
    }

    /// A DHT peer answers closer peers with a private address: with checked
    /// addresses Kademlia's own dial to it is refused by the transport, and
    /// the canary sees nothing; without the address table (the control), it
    /// is dialed. The bootstrap peer is a configured target, so it is
    /// reached in both.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_kad_learned_private_address_never_reaches_a_canary() {
        use freedom_ipfs_net::gate::{ConfiguredTargets, Nat64State};
        use freedom_ipfs_net::{Addresses, Nat64Handle, Network, NetworkPolicy};
        for checked in [true, false] {
            let (canary_port, accepted) = transport_canary();
            let mut server = build_listening_only_dht_server();
            let server_peer = *server.local_peer_id();
            server
                .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
                .unwrap();
            let server_addr = loop {
                if let SwarmEvent::NewListenAddr { address, .. } = server.select_next_some().await {
                    break address;
                }
            };
            let learned = Keypair::generate_ed25519().public().to_peer_id();
            server.behaviour_mut().kad.add_address(
                &learned,
                format!("/ip4/127.0.0.1/tcp/{canary_port}").parse().unwrap(),
            );
            let task = tokio::spawn(async move {
                loop {
                    let _ = server.select_next_some().await;
                }
            });

            let mut configured = ConfiguredTargets::new();
            let server_socket = match server_addr.iter().collect::<Vec<_>>().as_slice() {
                [Protocol::Ip4(ip), Protocol::Tcp(port)] => {
                    std::net::SocketAddr::new((*ip).into(), *port)
                }
                other => panic!("{other:?}"),
            };
            configured.add_endpoint(server_socket);
            let addresses = if checked {
                Addresses::Checked(Nat64Handle::fixed(Nat64State::NONE))
            } else {
                Addresses::Unchecked
            };
            let network = Network::with_lookup(
                NetworkPolicy::direct(
                    configured,
                    url::Url::parse("https://dns.example/dns-query").unwrap(),
                    addresses,
                )
                .unwrap(),
                None,
            )
            .unwrap();
            let dht = LightDhtClient::new(vec![format!("{server_addr}/p2p/{server_peer}")])
                .with_query_timeout(Duration::from_secs(3))
                .with_network(&network);
            let cid = Cid::new_v1(0x55, Multihash::<64>::wrap(0x12, &[9; 32]).unwrap());
            // The server itself never dials it: it can't dial at all.
            assert!(!reached(&accepted, Duration::from_millis(300)).await);
            let query = tokio::spawn(async move { dht.providers(&cid).await });
            let reached =
                reached(&accepted, Duration::from_secs(if checked { 4 } else { 10 })).await;
            query.abort();
            task.abort();
            assert_eq!(reached, !checked, "checked: {checked}");
        }
    }

    /// A DHT server that never dials: it answers, and its closer-peer
    /// answers are the only way the canary's address reaches the client.
    #[derive(NetworkBehaviour)]
    #[behaviour(prelude = "libp2p::swarm::derive_prelude")]
    struct ListeningOnlyServer {
        kad: kad::Behaviour<MemoryStore>,
        limits: connection_limits::Behaviour,
    }

    fn build_listening_only_dht_server() -> libp2p::Swarm<ListeningOnlyServer> {
        SwarmBuilder::with_new_identity()
            .with_tokio()
            .with_tcp(
                tcp::Config::default(),
                (tls::Config::new, noise::Config::new),
                yamux::Config::default,
            )
            .unwrap()
            .with_behaviour(|key| {
                let peer_id = key.public().to_peer_id();
                let mut config = kad::Config::new(kad::PROTOCOL_NAME);
                config.set_periodic_bootstrap_interval(None);
                let mut kad =
                    kad::Behaviour::with_config(peer_id, MemoryStore::new(peer_id), config);
                kad.set_mode(Some(kad::Mode::Server));
                ListeningOnlyServer {
                    kad,
                    limits: connection_limits::Behaviour::new(
                        connection_limits::ConnectionLimits::default()
                            .with_max_pending_outgoing(Some(0)),
                    ),
                }
            })
            .unwrap()
            .build()
    }

    async fn build_local_dht_server() -> libp2p::Swarm<kad::Behaviour<MemoryStore>> {
        SwarmBuilder::with_new_identity()
            .with_tokio()
            .with_tcp(
                tcp::Config::default(),
                (tls::Config::new, noise::Config::new),
                yamux::Config::default,
            )
            .unwrap()
            .with_behaviour(|key| {
                let peer_id = key.public().to_peer_id();
                let store = MemoryStore::new(peer_id);
                let mut config = kad::Config::new(kad::PROTOCOL_NAME);
                config.set_query_timeout(Duration::from_secs(5));
                config.set_periodic_bootstrap_interval(None);
                let mut behaviour = kad::Behaviour::with_config(peer_id, store, config);
                behaviour.set_mode(Some(kad::Mode::Server));
                behaviour
            })
            .unwrap()
            .build()
    }

    #[derive(Clone, PartialEq, Message)]
    struct TestIpnsEntry {
        #[prost(bytes = "vec", optional, tag = "1")]
        value: Option<Vec<u8>>,
        #[prost(bytes = "vec", optional, tag = "2")]
        signature_v1: Option<Vec<u8>>,
        #[prost(enumeration = "TestValidityType", optional, tag = "3")]
        validity_type: Option<i32>,
        #[prost(bytes = "vec", optional, tag = "4")]
        validity: Option<Vec<u8>>,
        #[prost(uint64, optional, tag = "5")]
        sequence: Option<u64>,
        #[prost(uint64, optional, tag = "6")]
        ttl: Option<u64>,
        #[prost(bytes = "vec", optional, tag = "7")]
        pub_key: Option<Vec<u8>>,
        #[prost(bytes = "vec", optional, tag = "8")]
        signature_v2: Option<Vec<u8>>,
        #[prost(bytes = "vec", optional, tag = "9")]
        data: Option<Vec<u8>>,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
    #[repr(i32)]
    enum TestValidityType {
        Eol = 0,
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dht_queries_wait_for_a_shared_permit_and_hold_it_while_they_run() {
        let limiter = Arc::new(tokio::sync::Semaphore::new(1));
        let cid = Cid::new_v1(0x55, Multihash::<64>::wrap(0x12, &[3; 32]).unwrap());
        // Without bootstrap peers, a query that starts fails at once.
        let dht = LightDhtClient::new(Vec::new()).with_query_limiter(limiter.clone());
        let held = limiter.clone().acquire_owned().await.unwrap();
        let waiting = tokio::time::timeout(Duration::from_millis(200), dht.providers(&cid)).await;
        assert!(waiting.is_err(), "a provider lookup waits for the permit");
        let waiting = tokio::time::timeout(Duration::from_millis(200), dht.records(b"key")).await;
        assert!(waiting.is_err(), "so does a record lookup");
        // The dropped waits took nothing.
        drop(held);
        assert_eq!(limiter.available_permits(), 1);
        let err = dht.records(b"key").await.unwrap_err();
        assert!(
            err.to_string().contains("no valid DHT bootstrap peers"),
            "{err}"
        );
        assert!(dht.providers(&cid).await.is_err());
        assert_eq!(limiter.available_permits(), 1);

        // A query holds its permit while it runs: one whose bootstrap peer
        // accepts and never answers runs to its timeout.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let silent = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let peer = Keypair::generate_ed25519().public().to_peer_id();
        let stalled = LightDhtClient::new(vec![format!("/ip4/127.0.0.1/tcp/{port}/p2p/{peer}")])
            .with_query_timeout(Duration::from_millis(600))
            .with_query_limiter(limiter.clone());
        let query = tokio::spawn(async move { stalled.providers(&cid).await });
        let deadline = Instant::now() + Duration::from_secs(5);
        while limiter.available_permits() != 0 {
            assert!(Instant::now() < deadline, "the query never took its permit");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(limiter.available_permits(), 0, "held while it runs");
        // It ends at its timeout, empty or timed out, and gives it back.
        if let Ok(providers) = query.await.unwrap() {
            assert!(providers.is_empty());
        }
        assert_eq!(limiter.available_permits(), 1);
        silent.abort();
    }
}
