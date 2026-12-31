use cid::Cid;
use freedom_ipfs_core::{
    block_data_range, btree_map_bytes, encode_car_v1, parse_car_v1, verify_block, Block,
    BlockProvider, CarBlock, ChargedBytes, CoreError, FixedPool, HeldBytes, PoolShare, Reservation,
    Result as CoreResult, HASH_IDENTITY,
};
use parking_lot::Mutex;
use rusqlite::{params, Connection, ErrorCode, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::Cursor;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;

mod fail_stop;

pub use fail_stop::{fail_stop_on_oom, FailStopError, OUT_OF_MEMORY_EXIT, OUT_OF_MEMORY_LINE};

const DEFAULT_CACHE_BYTES: u64 = 256 * 1024 * 1024;
const DEFAULT_HOT_CACHE_BYTES: u64 = 16 * 1024 * 1024;
const HOT_CACHE_TOUCH_INTERVAL: Duration = Duration::from_secs(30);
const MAX_NAME_CACHE_RECORDS: i64 = 128;
/// The most IPNS names whose newest record the store keeps.
const MAX_IPNS_RECORDS: i64 = 128;

/// The newest verified record a node has seen for one IPNS name, kept until
/// the record stops being valid so that an older record can't replace it
/// (see `install_ipns_record`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredIpnsRecord {
    pub value: String,
    pub sequence: u64,
    /// The record's EOL validity, RFC 3339 as it was signed.
    pub validity: String,
    /// The record's TTL, in nanoseconds.
    pub ttl: u64,
    /// When `validity` passes, exactly: seconds since the Unix epoch (as
    /// RFC 3339 reaches them, years 0000 to 9999, negative before 1970)
    /// and the nanosecond within that second. What orders two records of
    /// one sequence, and when the store drops the record.
    pub eol: IpnsEol,
    /// Until when, in seconds since the Unix epoch, the record answers
    /// without the network being asked again: its TTL from when it was
    /// installed, capped by the caller, and never past `eol`.
    pub cached_until: u64,
}

/// A record's EOL validity: seconds since the Unix epoch, and the
/// nanosecond within that second (below 1,000,000,000). Ordered as the
/// instant it names, in Rust and in the store's SQL alike.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct IpnsEol {
    pub secs: i64,
    pub nanos: u32,
}

impl IpnsEol {
    /// Now.
    pub fn now() -> Self {
        let since = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        Self {
            secs: i64::try_from(since.as_secs()).unwrap_or(i64::MAX),
            nanos: since.subsec_nanos(),
        }
    }
}

impl StoredIpnsRecord {
    /// Whether `self` is newer than `other` as IPNS orders records: the
    /// higher sequence, then the later validity. The store's install
    /// applies the same order in SQL.
    pub fn is_newer_than(&self, other: &StoredIpnsRecord) -> bool {
        (self.sequence, self.eol) > (other.sequence, other.eol)
    }
}

#[derive(Debug, Error)]
pub enum StoreError {
    /// Any SQLite error but out of memory.
    #[error("sqlite: {0}")]
    Sqlite(#[source] rusqlite::Error),
    /// SQLite ran out of memory: `SQLITE_NOMEM`, or `SQLITE_IOERR_NOMEM`
    /// from its file layer. Its own kind, never a [`StoreError::Sqlite`],
    /// and never left uncached as a write that meets the page cap is: under
    /// a memory cap, a host ends the process when one reaches it (exit 71),
    /// and answers no request with it (freedom-core's design 0010, "The
    /// memory cap"). Every SQLite error the store returns is classified
    /// here, whichever method it comes from.
    ///
    /// With [`fail_stop_on_oom`] installed, SQLite's own allocation failures
    /// end the process before they become one. What is left is an
    /// `SQLITE_NOMEM` SQLite reports without its allocator failing: a size
    /// past its allocation limit, or a heap limit set on it.
    #[error("out of memory: sqlite: {0}")]
    OutOfMemory(#[source] rusqlite::Error),
    #[error("core: {0}")]
    Core(#[from] CoreError),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    /// SQLite can't hold the store to the page cap asked for: the database
    /// already has more pages, or the cap is past SQLite's own limit.
    #[error("page cap {requested} can't be installed (SQLite keeps {installed})")]
    PageCap { requested: u32, installed: i64 },
}

impl From<rusqlite::Error> for StoreError {
    /// Out of memory is [`StoreError::OutOfMemory`], anything else
    /// [`StoreError::Sqlite`].
    fn from(error: rusqlite::Error) -> Self {
        if sqlite_out_of_memory(&error) {
            Self::OutOfMemory(error)
        } else {
            Self::Sqlite(error)
        }
    }
}

impl StoreError {
    /// Whether the error is out of memory: [`StoreError::OutOfMemory`], or
    /// a variant built elsewhere around an out-of-memory error
    /// ([`CoreError::OutOfMemory`], or an `SQLITE_NOMEM` in
    /// [`StoreError::Sqlite`]). A host under a memory cap ends the process
    /// on it.
    pub fn is_out_of_memory(&self) -> bool {
        match self {
            Self::OutOfMemory(_) => true,
            Self::Sqlite(error) => sqlite_out_of_memory(error),
            Self::Core(error) => error.is_out_of_memory(),
            Self::Json(_) | Self::PageCap { .. } => false,
        }
    }
}

/// Whether SQLite failed for want of memory: `SQLITE_NOMEM`, or its file
/// layer's `SQLITE_IOERR_NOMEM` (an extended code, which rusqlite turns on).
fn sqlite_out_of_memory(error: &rusqlite::Error) -> bool {
    matches!(
        error,
        rusqlite::Error::SqliteFailure(failure, _)
            if failure.code == ErrorCode::OutOfMemory
                || failure.extended_code == rusqlite::ffi::SQLITE_IOERR_NOMEM
    )
}

pub type Result<T> = std::result::Result<T, StoreError>;

/// How a store is sized. The default is what [`SqliteBlockStore::open`] and
/// [`SqliteBlockStore::in_memory`] have always done: 256 MiB of blocks, a hot
/// cache of `min(max_bytes, 16 MiB)`, and SQLite's own page limits.
///
/// A host that must bound the store's memory (an in-memory store holds every
/// block twice: in SQLite's pages and, while hot, in the hot cache) sets the
/// hot cache apart from `max_bytes`, and caps SQLite's pages. A write that
/// meets the page cap leaves its entry uncached and succeeds: the block, name
/// or provider record still serves the request that fetched it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StoreOptions {
    /// Block bytes kept before the least recently used are evicted; 0 means
    /// 256 MiB.
    pub max_bytes: u64,
    /// The verified hot cache's capacity in bytes; `None` keeps
    /// `min(max_bytes, 16 MiB)`, and `Some(0)` turns it off.
    pub hot_cache_bytes: Option<u64>,
    /// SQLite's page cap (`PRAGMA max_page_count`). A write past it fails
    /// with `SQLITE_FULL` inside the store, which leaves the entry uncached.
    pub max_page_count: Option<u32>,
    /// SQLite's page cache in KiB (`PRAGMA cache_size = -N`).
    pub cache_kib: Option<u32>,
    /// Where SQLite keeps temporary tables, indices and sorts that outgrow
    /// the page cache: [`TempStore::Default`], today's, or in memory.
    pub temp_store: TempStore,
}

/// Where SQLite keeps a store's temporary data (`PRAGMA temp_store`): the
/// temporary tables and indices its statements build, and the sorts that
/// outgrow the page cache.
///
/// **What the store's statements can put there:**
/// - The eviction scan (`ORDER BY last_accessed_at, inserted_at, rowid`)
///   reads the `(last_accessed_at, inserted_at)` index in its order, and
///   sorts nothing.
/// - The name cache's pruning sorts the same way, over at most a few hundred
///   names.
/// - [`SqliteBlockStore::export_car`] sorts every block with its data
///   (`ORDER BY inserted_at`, with no index). In memory, that is a second
///   copy of the store while it runs. It collects every block anyway.
/// - Everything else reads or writes single rows, counts, or deletes by key
///   or by expiry, and needs no temporary data.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TempStore {
    /// SQLite's default. A file store writes temporary data that outgrows the
    /// page cache to a temporary file, in the system's temporary directory.
    /// An in-memory store keeps it in memory regardless.
    #[default]
    Default,
    /// In memory (`PRAGMA temp_store = MEMORY`): no temporary file at all.
    /// This is for a host confined to writing only the store's own directory
    /// (freedom-core's design 0010). The memory is the temporary data's size
    /// (above).
    Memory,
}

impl StoreOptions {
    /// The block bytes kept: `max_bytes`, or 256 MiB for 0.
    fn effective_max_bytes(&self) -> u64 {
        if self.max_bytes == 0 {
            DEFAULT_CACHE_BYTES
        } else {
            self.max_bytes
        }
    }

    /// The hot cache's capacity asked for: `hot_cache_bytes`, or
    /// `min(max_bytes, 16 MiB)`.
    fn hot_bytes(&self) -> u64 {
        self.hot_cache_bytes
            .unwrap_or_else(|| hot_cache_bytes(self.effective_max_bytes()))
    }

    /// The hot cache's fixed capacity a store opened with these options has:
    /// what [`SqliteBlockStore::hot_cache_capacity`] reports once it is open,
    /// so a host can reserve it before opening the store. It is at least the
    /// cache's own structures, which even a cache that caches nothing (or is
    /// turned off) keeps.
    pub fn hot_cache_fixed_bytes(&self) -> u64 {
        hot_cache_fixed_bytes(self.hot_bytes()) as u64
    }
}

#[derive(Clone)]
pub struct SqliteBlockStore {
    conn: Arc<Mutex<Connection>>,
    max_bytes: u64,
    hot: Arc<Mutex<VerifiedHotCache>>,
    retained: Arc<Mutex<HashMap<Vec<u8>, usize>>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CachedProviderRecord {
    pub id: Option<String>,
    pub addrs: Vec<String>,
}

impl SqliteBlockStore {
    pub fn open(path: impl AsRef<Path>, max_bytes: u64) -> Result<Self> {
        Self::open_with(
            path,
            StoreOptions {
                max_bytes,
                ..StoreOptions::default()
            },
        )
    }

    pub fn in_memory(max_bytes: u64) -> Result<Self> {
        Self::in_memory_with(StoreOptions {
            max_bytes,
            ..StoreOptions::default()
        })
    }

    /// A store in the file at `path`, sized by `options`.
    pub fn open_with(path: impl AsRef<Path>, options: StoreOptions) -> Result<Self> {
        fail_stop::opening();
        Self::with_connection(Connection::open(path)?, options)
    }

    /// A store in memory, sized by `options`. Its temporary tables and
    /// indices are kept in memory too (`PRAGMA temp_store = MEMORY`), so it
    /// never writes a temporary file.
    pub fn in_memory_with(options: StoreOptions) -> Result<Self> {
        fail_stop::opening();
        let conn = Connection::open_in_memory()?;
        conn.execute_batch("PRAGMA temp_store = MEMORY;")?;
        Self::with_connection(conn, options)
    }

    fn with_connection(conn: Connection, options: StoreOptions) -> Result<Self> {
        let max_bytes = options.effective_max_bytes();
        let hot_bytes = options.hot_bytes();
        if options.temp_store == TempStore::Memory {
            conn.execute_batch("PRAGMA temp_store = MEMORY;")?;
        }
        if let Some(pages) = options.max_page_count {
            // SQLite answers the cap it installed, which isn't the one asked
            // for when the database already has more pages or the value is
            // past its limit. A cap the host reserved memory by must hold.
            let installed =
                conn.query_row(&format!("PRAGMA max_page_count = {pages}"), [], |row| {
                    row.get::<_, i64>(0)
                })?;
            if installed != i64::from(pages) {
                return Err(StoreError::PageCap {
                    requested: pages,
                    installed,
                });
            }
        }
        if let Some(kib) = options.cache_kib {
            conn.execute_batch(&format!("PRAGMA cache_size = -{kib};"))?;
        }
        let store = Self {
            conn: Arc::new(Mutex::new(conn)),
            max_bytes,
            hot: Arc::new(Mutex::new(VerifiedHotCache::new(hot_bytes))),
            retained: Arc::new(Mutex::new(HashMap::new())),
        };
        store.init()?;
        Ok(store)
    }

    /// The bytes SQLite's pages take: `page_count × page_size`. For an
    /// in-memory store, that is the memory the database holds.
    pub fn page_bytes(&self) -> Result<u64> {
        let conn = self.conn.lock();
        let count = conn.query_row("PRAGMA page_count", [], |row| row.get::<_, i64>(0))?;
        let size = conn.query_row("PRAGMA page_size", [], |row| row.get::<_, i64>(0))?;
        Ok((count.max(0) as u64).saturating_mul(size.max(0) as u64))
    }

    fn init(&self) -> Result<()> {
        self.conn.lock().execute_batch(
            r#"
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            CREATE TABLE IF NOT EXISTS blocks (
                cid BLOB PRIMARY KEY NOT NULL,
                codec INTEGER NOT NULL,
                size INTEGER NOT NULL,
                data BLOB NOT NULL,
                inserted_at INTEGER NOT NULL,
                last_accessed_at INTEGER NOT NULL
            );
            -- Eviction's order, oldest first: the scan reads it off this
            -- index and sorts nothing (#83). It replaces the index on
            -- last_accessed_at alone, which made each eviction sort a whole
            -- second's blocks.
            CREATE INDEX IF NOT EXISTS blocks_eviction
                ON blocks(last_accessed_at, inserted_at);
            DROP INDEX IF EXISTS blocks_last_accessed;
            -- The blocks' total size, kept by triggers, so the store's size
            -- is one row's read, not a scan of every block (#83). The
            -- triggers come first: a block written before the row exists is
            -- in the sum that makes it, and one written after is counted by
            -- them.
            CREATE TABLE IF NOT EXISTS block_bytes (
                id INTEGER PRIMARY KEY NOT NULL CHECK (id = 0),
                bytes INTEGER NOT NULL
            );
            CREATE TRIGGER IF NOT EXISTS block_bytes_insert AFTER INSERT ON blocks
            BEGIN
                UPDATE block_bytes SET bytes = bytes + NEW.size WHERE id = 0;
            END;
            CREATE TRIGGER IF NOT EXISTS block_bytes_delete AFTER DELETE ON blocks
            BEGIN
                UPDATE block_bytes SET bytes = bytes - OLD.size WHERE id = 0;
            END;
            CREATE TRIGGER IF NOT EXISTS block_bytes_update AFTER UPDATE OF size ON blocks
            BEGIN
                UPDATE block_bytes SET bytes = bytes - OLD.size + NEW.size WHERE id = 0;
            END;
            INSERT OR IGNORE INTO block_bytes(id, bytes)
                SELECT 0, COALESCE(SUM(size), 0) FROM blocks;
            CREATE TABLE IF NOT EXISTS bad_providers (
                peer_or_url TEXT PRIMARY KEY NOT NULL,
                reason TEXT NOT NULL,
                expires_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS provider_cache (
                cid BLOB PRIMARY KEY NOT NULL,
                providers_json TEXT NOT NULL,
                expires_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS name_cache (
                name TEXT PRIMARY KEY NOT NULL,
                resolved_target TEXT NOT NULL,
                expires_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS name_cache_updated_at
                ON name_cache(updated_at);
            CREATE TABLE IF NOT EXISTS ipns_records (
                name TEXT PRIMARY KEY NOT NULL,
                value TEXT NOT NULL,
                sequence BLOB NOT NULL,
                validity TEXT NOT NULL,
                ttl BLOB NOT NULL,
                eol_secs INTEGER NOT NULL,
                eol_nanos INTEGER NOT NULL,
                cached_until INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS metadata (
                key TEXT PRIMARY KEY NOT NULL,
                value TEXT NOT NULL
            );
            "#,
        )?;
        self.migrate_ipns_records()
    }

    /// An `ipns_records` table from before EOLs were stored exactly (an
    /// unreleased build's: a single `eol` or `expires_at` column) is
    /// dropped and made again: its rows are a cache of records the network
    /// still has, and can't be ordered without their exact EOLs.
    fn migrate_ipns_records(&self) -> Result<()> {
        let conn = self.conn.lock();
        let exact = conn
            .prepare("SELECT 1 FROM pragma_table_info('ipns_records') WHERE name = 'eol_nanos'")?
            .exists([])?;
        if !exact {
            conn.execute_batch(
                r#"
                DROP TABLE IF EXISTS ipns_records;
                CREATE TABLE ipns_records (
                    name TEXT PRIMARY KEY NOT NULL,
                    value TEXT NOT NULL,
                    sequence BLOB NOT NULL,
                    validity TEXT NOT NULL,
                    ttl BLOB NOT NULL,
                    eol_secs INTEGER NOT NULL,
                    eol_nanos INTEGER NOT NULL,
                    cached_until INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL
                );
                "#,
            )?;
        }
        Ok(())
    }

    /// Closes the database connection now, even while clones of this store
    /// are still alive (for example held by blocking work that outlived its
    /// runtime). The connection is swapped for an empty in-memory database, so
    /// later calls through any clone fail with an SQLite error instead of
    /// touching the file, and the file can be reopened right away. Waits at
    /// most `timeout` for a statement already in progress; returns `false`,
    /// leaving the connection open, if that does not finish in time, or if
    /// the empty database can't be opened. Under [`fail_stop_on_oom`], an
    /// out-of-memory opening it ends the process instead (exit 71).
    pub fn close(&self, timeout: Duration) -> bool {
        match self.conn.try_lock_for(timeout) {
            Some(conn) => self.close_locked(conn),
            None => false,
        }
    }

    /// Like [`close`](Self::close), but when the statement in progress is
    /// still running after `timeout`, hands the store to a background thread
    /// that closes it as soon as that statement releases the connection,
    /// instead of leaving it open until the last clone is dropped. Returns
    /// whether the store was closed within `timeout`.
    ///
    /// The background thread has no deadline: it blocks on the connection
    /// lock for exactly as long as the running statement holds it. A statement
    /// that never returns therefore parks one `freedom-ipfs-store-close`
    /// thread (and keeps the database open) for the rest of the process, one
    /// per call that timed out. That is the same lifetime the connection
    /// would have had without this call, plus one idle thread.
    pub fn close_or_close_later(self, timeout: Duration) -> bool {
        if self.close(timeout) {
            return true;
        }
        // If the thread cannot be spawned the store is dropped here and the
        // connection closes with its last clone, as before.
        let _ = std::thread::Builder::new()
            .name("freedom-ipfs-store-close".into())
            .spawn(move || {
                let conn = self.conn.lock();
                self.close_locked(conn);
            });
        false
    }

    fn close_locked(&self, mut conn: parking_lot::MutexGuard<'_, Connection>) -> bool {
        let closed = match Connection::open_in_memory() {
            Ok(closed) => closed,
            Err(error) => {
                // A close answers only whether it closed, which can't carry
                // the kind: under fail-stop, out of memory here ends the
                // process as SQLite's allocator does. Otherwise the store
                // stays open, as for a close that timed out.
                if sqlite_out_of_memory(&error) {
                    fail_stop::exit_if_fail_stop();
                }
                return false;
            }
        };
        drop(std::mem::replace(&mut *conn, closed));
        // No hot cache at all from now on: one a store handle kept after
        // the close would hold heap no reservation stands for. Blocks the
        // old one covers stay covered, by its pool, until they are freed.
        *self.hot.lock() = VerifiedHotCache::closed();
        true
    }

    /// Stores a block. The hot cache, if it keeps the block, keeps a copy
    /// of its own, made only once it has room for it.
    pub fn put_block(&self, cid: &Cid, data: &[u8]) -> Result<()> {
        self.put_verified_block(cid, data, HotInput::Copy(data))
    }

    /// Stores a block from bytes that may carry memory charges. The hot
    /// cache, if it keeps the block, shares those bytes rather than copying
    /// them: it counts them in its own capacity, and takes over their charge
    /// once it holds the last reference (until then they count twice).
    pub fn put_charged(&self, cid: &Cid, data: &ChargedBytes) -> Result<()> {
        self.put_verified_block(cid, data, HotInput::Shared(data.clone()))
    }

    fn put_verified_block(&self, cid: &Cid, data: &[u8], hot_data: HotInput<'_>) -> Result<()> {
        verify_block(cid, data)?;
        // An identity CID's block is answered from the CID itself
        // ([`identity_block_data`]): storing it would only take room.
        if identity_block_data(cid).is_some() {
            return Ok(());
        }
        let cid_bytes = block_key(cid);
        let now = now_secs();
        let stored = cached_unless_full(self.conn.lock().execute(
            r#"
            INSERT INTO blocks(cid, codec, size, data, inserted_at, last_accessed_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?5)
            ON CONFLICT(cid) DO UPDATE SET
                codec = excluded.codec,
                size = excluded.size,
                data = excluded.data,
                last_accessed_at = excluded.last_accessed_at
            "#,
            params![
                &cid_bytes,
                cid.codec() as i64,
                data.len() as i64,
                data,
                now as i64
            ],
        ))?;
        if !stored {
            return Ok(());
        }
        let inserted_block_evicted = self.evict_if_needed_tracking(&cid_bytes)?;
        if inserted_block_evicted {
            self.hot.lock().remove(&cid_bytes);
        } else {
            self.hot.lock().put_input(cid_bytes, hot_data, now);
        }
        Ok(())
    }

    /// Stores `block`, sharing its bytes with the hot cache
    /// ([`SqliteBlockStore::put_charged`]).
    pub fn put(&self, block: &Block) -> Result<()> {
        self.put_charged(block.cid(), block.charged())
    }

    /// The hot cache's fixed capacity in bytes: a host that budgets memory
    /// reserves it as the cache's fixed reservation. The cache never covers
    /// more: it counts each block by its allocation's footprint, for as long
    /// as the allocation lives, including after the cache has let it go, and
    /// its own structures (itself, its maps' nodes and keys) besides. Even a
    /// hot cache that caches nothing keeps itself (a few hundred bytes),
    /// which counts.
    pub fn hot_cache_capacity(&self) -> u64 {
        self.hot.lock().pool.capacity() as u64
    }

    /// Ties `lease`, the fixed reservation the hot cache is reserved by, to
    /// its memory ([`FixedPool::keep_lease`]): it goes only once the cache
    /// and every block it covers, one a reader still holds included, are
    /// gone. Closing the store lets go of the cache, but not of such a block,
    /// and leaves no hot cache: a closed store keeps no lease (`false`).
    pub fn keep_hot_cache_lease(&self, lease: Arc<Reservation>) -> bool {
        self.hot.lock().pool.keep_lease(lease)
    }

    /// The bytes the hot cache counts now, of its fixed capacity: the blocks
    /// it covers and its own structures.
    pub fn hot_cache_used(&self) -> u64 {
        self.hot.lock().pool.used() as u64
    }

    /// The block `cid` names, if the store holds it. An identity CID's
    /// block is always there: its bytes are the CID's own digest
    /// ([`identity_block_data`]), read from neither the database nor the
    /// hot cache.
    pub fn get(&self, cid: &Cid) -> Result<Option<Block>> {
        if let Some(data) = identity_block_data(cid) {
            return Ok(Some(Block::unchecked(*cid, data.to_vec())));
        }
        let cid_bytes = block_key(cid);
        let now = now_secs();
        // The hot cache's guard ends with this statement, before
        // `touch_at` takes the connection: the lock order is the
        // connection, the retained set, then the hot cache, and nothing
        // holds the hot cache while it takes either.
        let hit = self.hot.lock().get_verified(&cid_bytes, now);
        if let Some(hit) = hit {
            if hit.touch_persistent {
                self.touch_at(cid, now)?;
            }
            return Ok(Some(Block::unchecked_charged(*cid, hit.data)));
        }

        let row = self
            .conn
            .lock()
            .query_row(
                "SELECT data FROM blocks WHERE cid = ?1",
                params![cid_bytes],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .optional()?;

        match row {
            Some(data) => {
                verify_block(cid, &data)?;
                self.touch_at(cid, now)?;
                let data = ChargedBytes::from_vec(data);
                self.hot.lock().put_verified(cid_bytes, data.clone(), now);
                Ok(Some(Block::unchecked_charged(*cid, data)))
            }
            None => Ok(None),
        }
    }

    /// Bytes `start..=end` of the block `cid` names, if the store holds it;
    /// an identity CID's, as [`SqliteBlockStore::get`] answers it.
    pub fn get_range(&self, cid: &Cid, start: u64, end: u64) -> Result<Option<Vec<u8>>> {
        if let Some(data) = identity_block_data(cid) {
            return Ok(Some(block_data_range(data, start, end)));
        }
        let cid_bytes = block_key(cid);
        let now = now_secs();
        // As in `get`: the hot cache's guard ends here, before `touch_at`
        // takes the connection.
        let hit = self
            .hot
            .lock()
            .get_verified_range(&cid_bytes, now, start, end);
        if let Some(hit) = hit {
            if hit.touch_persistent {
                self.touch_at(cid, now)?;
            }
            return Ok(Some(hit.data));
        }

        let row = self
            .conn
            .lock()
            .query_row(
                "SELECT data FROM blocks WHERE cid = ?1",
                params![&cid_bytes],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .optional()?;

        match row {
            Some(data) => {
                verify_block(cid, &data)?;
                self.touch_at(cid, now)?;
                let range = block_data_range(&data, start, end);
                self.hot
                    .lock()
                    .put_verified(cid_bytes, ChargedBytes::from_vec(data), now);
                Ok(Some(range))
            }
            None => Ok(None),
        }
    }

    pub fn import_car(&self, bytes: &[u8]) -> Result<Vec<Cid>> {
        let car = parse_car_v1(bytes)?;
        let mut imported = Vec::with_capacity(car.blocks.len());
        for block in car.blocks {
            self.put_block(&block.cid, &block.data)?;
            imported.push(block.cid);
        }
        Ok(imported)
    }

    pub fn export_car(&self) -> Result<Vec<u8>> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare("SELECT cid, data FROM blocks ORDER BY inserted_at ASC")?;
        let blocks = stmt
            .query_map([], |row| {
                let cid_bytes = row.get::<_, Vec<u8>>(0)?;
                let data = row.get::<_, Vec<u8>>(1)?;
                Ok((cid_bytes, data))
            })?
            .map(|row| {
                let (cid_bytes, data) = row?;
                let cid = Cid::read_bytes(&mut Cursor::new(cid_bytes))
                    .map_err(|err| CoreError::InvalidCid(err.to_string()))?;
                Ok(CarBlock { cid, data })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(encode_car_v1(&blocks))
    }

    pub fn put_provider_records(
        &self,
        cid: &Cid,
        providers: &[CachedProviderRecord],
        ttl: Duration,
    ) -> Result<()> {
        let expires_at = now_secs().saturating_add(ttl.as_secs());
        let providers_json = serde_json::to_string(providers)?;
        let conn = self.conn.lock();
        let stored = cached_unless_full(conn.execute(
            r#"
            INSERT INTO provider_cache(cid, providers_json, expires_at)
            VALUES (?1, ?2, ?3)
            ON CONFLICT(cid) DO UPDATE SET
                providers_json = excluded.providers_json,
                expires_at = excluded.expires_at
            "#,
            params![provider_cache_key(cid), providers_json, expires_at as i64],
        ))?;
        if !stored {
            // The refused update left the old row: it must not answer for
            // the new one.
            conn.execute(
                "DELETE FROM provider_cache WHERE cid = ?1",
                params![provider_cache_key(cid)],
            )?;
        }
        Ok(())
    }

    pub fn get_provider_records(&self, cid: &Cid) -> Result<Option<Vec<CachedProviderRecord>>> {
        let cid_bytes = provider_cache_key(cid);
        let row = self
            .conn
            .lock()
            .query_row(
                "SELECT providers_json, expires_at FROM provider_cache WHERE cid = ?1",
                params![cid_bytes],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()?;

        let Some((providers_json, expires_at)) = row else {
            return Ok(None);
        };
        if expires_at <= now_secs() as i64 {
            self.conn.lock().execute(
                "DELETE FROM provider_cache WHERE cid = ?1",
                params![provider_cache_key(cid)],
            )?;
            return Ok(None);
        }
        Ok(Some(serde_json::from_str(&providers_json)?))
    }

    pub fn put_name_record(&self, name: &str, resolved_target: &str, ttl: Duration) -> Result<()> {
        if ttl.is_zero() {
            return Ok(());
        }
        let now = now_secs();
        let expires_at = now.saturating_add(ttl.as_secs());
        let conn = self.conn.lock();
        let stored = cached_unless_full(conn.execute(
            r#"
            INSERT INTO name_cache(name, resolved_target, expires_at, updated_at)
            VALUES (?1, ?2, ?3, ?4)
            ON CONFLICT(name) DO UPDATE SET
                resolved_target = excluded.resolved_target,
                expires_at = excluded.expires_at,
                updated_at = excluded.updated_at
            "#,
            params![name, resolved_target, expires_at as i64, now as i64],
        ))?;
        if !stored {
            // The refused update left the old target: it must not answer.
            conn.execute("DELETE FROM name_cache WHERE name = ?1", params![name])?;
            return Ok(());
        }
        drop(conn);
        self.prune_name_cache()?;
        Ok(())
    }

    pub fn get_name_record(&self, name: &str) -> Result<Option<String>> {
        let row = self
            .conn
            .lock()
            .query_row(
                "SELECT resolved_target, expires_at FROM name_cache WHERE name = ?1",
                params![name],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()?;

        let Some((resolved_target, expires_at)) = row else {
            return Ok(None);
        };
        if expires_at <= now_secs() as i64 {
            self.conn
                .lock()
                .execute("DELETE FROM name_cache WHERE name = ?1", params![name])?;
            return Ok(None);
        }
        Ok(Some(resolved_target))
    }

    /// Installs `record` for the IPNS `name` (its canonical spelling) unless
    /// the store keeps a newer one, in one statement under the store's lock
    /// (so two lookups that race can't let the older record write last), and
    /// returns the winner: the record the name now has, which the caller
    /// answers with. Newer is IPNS's order ([`StoredIpnsRecord::is_newer_than`]):
    /// the higher sequence, then the later validity; a record of the same
    /// sequence and validity replaces the kept one (its `cached_until`
    /// refreshes). A kept record past its validity loses to any record, and
    /// a `record` past its own isn't installed.
    pub fn install_ipns_record(
        &self,
        name: &str,
        record: &StoredIpnsRecord,
    ) -> Result<StoredIpnsRecord> {
        let now = IpnsEol::now();
        let conn = self.conn.lock();
        if record.eol > now {
            // Ordered as (sequence, eol_secs, eol_nanos), lexicographically:
            // the new record wins unless the kept one is newer, and a kept
            // record past its validity (at or before now) always loses.
            let written = conn.execute(
                r#"
                INSERT INTO ipns_records(name, value, sequence, validity, ttl, eol_secs, eol_nanos, cached_until, updated_at)
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                ON CONFLICT(name) DO UPDATE SET
                    value = excluded.value,
                    sequence = excluded.sequence,
                    validity = excluded.validity,
                    ttl = excluded.ttl,
                    eol_secs = excluded.eol_secs,
                    eol_nanos = excluded.eol_nanos,
                    cached_until = excluded.cached_until,
                    updated_at = excluded.updated_at
                WHERE excluded.sequence > ipns_records.sequence
                    OR (excluded.sequence = ipns_records.sequence
                        AND (excluded.eol_secs > ipns_records.eol_secs
                            OR (excluded.eol_secs = ipns_records.eol_secs
                                AND excluded.eol_nanos >= ipns_records.eol_nanos)))
                    OR ipns_records.eol_secs < ?10
                    OR (ipns_records.eol_secs = ?10 AND ipns_records.eol_nanos <= ?11)
                "#,
                params![
                    name,
                    record.value,
                    // Big-endian: SQLite compares BLOBs bytewise, so this
                    // orders as the unsigned number.
                    record.sequence.to_be_bytes(),
                    record.validity,
                    record.ttl.to_be_bytes(),
                    record.eol.secs,
                    record.eol.nanos,
                    i64::try_from(record.cached_until).unwrap_or(i64::MAX),
                    now_secs() as i64,
                    now.secs,
                    now.nanos
                ],
            );
            // A full store keeps the old row: still the newest this node
            // knows to be valid, and the comparison below picks the winner.
            cached_unless_full(written)?;
        }
        let winner = ipns_record_row(&conn, name, now)?;
        conn.execute(
            "DELETE FROM ipns_records WHERE eol_secs < ?1 OR (eol_secs = ?1 AND eol_nanos <= ?2)",
            params![now.secs, now.nanos],
        )?;
        conn.execute(
            r#"
            DELETE FROM ipns_records
            WHERE name IN (
                SELECT name FROM ipns_records
                ORDER BY updated_at DESC, name DESC
                LIMIT -1 OFFSET ?1
            )
            "#,
            params![MAX_IPNS_RECORDS],
        )?;
        // No row: `record` was past its validity, or the store couldn't
        // write it; it is still the answer.
        Ok(match winner {
            Some(kept) if !record.is_newer_than(&kept) => kept,
            _ => record.clone(),
        })
    }

    /// The newest record the store keeps for the IPNS `name`, while it is
    /// still valid.
    pub fn get_ipns_record(&self, name: &str) -> Result<Option<StoredIpnsRecord>> {
        let conn = self.conn.lock();
        ipns_record_row(&conn, name, IpnsEol::now())
    }

    pub fn mark_bad_provider(&self, peer_or_url: &str, reason: &str, ttl: Duration) -> Result<()> {
        let expires_at = now_secs().saturating_add(ttl.as_secs());
        let conn = self.conn.lock();
        let stored = cached_unless_full(conn.execute(
            r#"
            INSERT INTO bad_providers(peer_or_url, reason, expires_at)
            VALUES (?1, ?2, ?3)
            ON CONFLICT(peer_or_url) DO UPDATE SET
                reason = excluded.reason,
                expires_at = excluded.expires_at
            "#,
            params![peer_or_url, reason, expires_at as i64],
        ))?;
        if !stored {
            // The refused update left the old mark and its expiry.
            conn.execute(
                "DELETE FROM bad_providers WHERE peer_or_url = ?1",
                params![peer_or_url],
            )?;
        }
        Ok(())
    }

    pub fn is_bad_provider(&self, peer_or_url: &str) -> Result<bool> {
        let expires_at = self
            .conn
            .lock()
            .query_row(
                "SELECT expires_at FROM bad_providers WHERE peer_or_url = ?1",
                params![peer_or_url],
                |row| row.get::<_, i64>(0),
            )
            .optional()?;
        let Some(expires_at) = expires_at else {
            return Ok(false);
        };
        if expires_at <= now_secs() as i64 {
            self.conn.lock().execute(
                "DELETE FROM bad_providers WHERE peer_or_url = ?1",
                params![peer_or_url],
            )?;
            return Ok(false);
        }
        Ok(true)
    }

    /// The blocks' total size, as the `block_bytes` triggers keep it.
    pub fn total_bytes(&self) -> Result<u64> {
        total_bytes_in(&self.conn.lock())
    }

    pub fn block_count(&self) -> Result<u64> {
        let count = self
            .conn
            .lock()
            .query_row("SELECT COUNT(*) FROM blocks", [], |row| {
                row.get::<_, i64>(0)
            })?;
        Ok(count.max(0) as u64)
    }

    pub fn clear(&self) -> Result<()> {
        self.conn.lock().execute("DELETE FROM blocks", [])?;
        self.conn.lock().execute("DELETE FROM provider_cache", [])?;
        self.conn.lock().execute("DELETE FROM bad_providers", [])?;
        self.conn.lock().execute("DELETE FROM name_cache", [])?;
        self.hot.lock().clear();
        Ok(())
    }

    pub fn clear_provider_metadata(&self) -> Result<()> {
        self.conn.lock().execute("DELETE FROM provider_cache", [])?;
        self.conn.lock().execute("DELETE FROM bad_providers", [])?;
        self.conn.lock().execute("DELETE FROM name_cache", [])?;
        Ok(())
    }

    pub fn trim_blocks_to(&self, max_bytes: u64) -> Result<()> {
        self.evict_until(max_bytes)
    }

    fn touch_at(&self, cid: &Cid, now: u64) -> Result<()> {
        self.conn.lock().execute(
            "UPDATE blocks SET last_accessed_at = ?1 WHERE cid = ?2",
            params![now as i64, block_key(cid)],
        )?;
        Ok(())
    }

    fn evict_if_needed_tracking(&self, tracked_cid_bytes: &[u8]) -> Result<bool> {
        self.evict_until_tracking(self.max_bytes, tracked_cid_bytes)
    }

    fn prune_name_cache(&self) -> Result<()> {
        let now = now_secs() as i64;
        let conn = self.conn.lock();
        conn.execute(
            "DELETE FROM name_cache WHERE expires_at <= ?1",
            params![now],
        )?;
        conn.execute(
            r#"
            DELETE FROM name_cache
            WHERE name IN (
                SELECT name FROM name_cache
                ORDER BY updated_at DESC, name DESC
                LIMIT -1 OFFSET ?1
            )
            "#,
            params![MAX_NAME_CACHE_RECORDS],
        )?;
        Ok(())
    }

    fn evict_until(&self, max_bytes: u64) -> Result<()> {
        self.evict_until_tracking(max_bytes, &[]).map(|_| ())
    }

    /// Evicts the oldest blocks until the store holds `max_bytes` or less,
    /// or only retained blocks are left: oldest by last access, then by
    /// insertion, then by row (the order they were first stored in). It
    /// reads the total once, then walks the eviction index in batches of
    /// [`EVICTION_BATCH`], each after the last one's key, and deletes them in
    /// one transaction: it holds one batch at a time, however many blocks
    /// go. Each batch's retained check and deletes happen under the
    /// retained set's lock, so a `retain_block` that has returned is always
    /// seen. Whether `tracked_cid_bytes` was evicted is the answer.
    ///
    /// Lock order: the connection, then the retained set, then the hot
    /// cache. `retain_block` and `release_block` take the retained set
    /// alone, and nothing else takes it, so none waits on the connection
    /// while holding it. Every other use of the hot cache ends its guard
    /// before taking the connection (a hit in `get` and `get_range` is
    /// taken out of the cache first, then touched); the close takes the
    /// hot cache under the connection, in this order.
    fn evict_until_tracking(&self, max_bytes: u64, tracked_cid_bytes: &[u8]) -> Result<bool> {
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        let total = total_bytes_in(&tx)?;
        let Some(mut excess) = total.checked_sub(max_bytes).filter(|excess| *excess > 0) else {
            return Ok(false);
        };
        let mut tracked_evicted = false;
        {
            let mut next = tx.prepare(EVICTION_BATCH_QUERY)?;
            let mut delete = tx.prepare("DELETE FROM blocks WHERE rowid = ?1")?;
            let mut after = (i64::MIN, i64::MIN, i64::MIN);
            let mut batch: Vec<(Vec<u8>, u64, i64)> = Vec::with_capacity(EVICTION_BATCH);
            while excess > 0 {
                batch.clear();
                let mut rows =
                    next.query(params![after.0, after.1, after.2, EVICTION_BATCH as i64])?;
                while let Some(row) = rows.next()? {
                    let key = (row.get(2)?, row.get(3)?, row.get(4)?);
                    after = key;
                    batch.push((
                        row.get::<_, Vec<u8>>(0)?,
                        row.get::<_, i64>(1)?.max(0) as u64,
                        key.2,
                    ));
                }
                drop(rows);
                if batch.is_empty() {
                    break;
                }
                let retained = self.retained.lock();
                let mut hot = self.hot.lock();
                for (cid_bytes, size, rowid) in batch.drain(..) {
                    if excess == 0 {
                        break;
                    }
                    if retained.contains_key(&cid_bytes) {
                        continue;
                    }
                    delete.execute(params![rowid])?;
                    excess = excess.saturating_sub(size);
                    // The database is the source of truth: a block dropped
                    // here before a rollback is read from it again.
                    hot.remove(&cid_bytes);
                    tracked_evicted |=
                        !tracked_cid_bytes.is_empty() && cid_bytes == tracked_cid_bytes;
                }
            }
        }
        tx.commit()?;
        Ok(tracked_evicted)
    }

    fn retain_cid_bytes(&self, cid_bytes: Vec<u8>) {
        let mut retained = self.retained.lock();
        *retained.entry(cid_bytes).or_insert(0) += 1;
    }

    fn release_cid_bytes(&self, cid_bytes: &[u8]) {
        let mut retained = self.retained.lock();
        let Some(count) = retained.get_mut(cid_bytes) else {
            return;
        };
        *count = count.saturating_sub(1);
        if *count == 0 {
            retained.remove(cid_bytes);
        }
    }
}

impl BlockProvider for SqliteBlockStore {
    fn get_block(&self, cid: &Cid) -> CoreResult<Option<Block>> {
        self.get(cid).map_err(provider_error)
    }

    fn get_block_range(&self, cid: &Cid, start: u64, end: u64) -> CoreResult<Option<Vec<u8>>> {
        self.get_range(cid, start, end).map_err(provider_error)
    }

    fn retain_block(&self, cid: &Cid) -> CoreResult<()> {
        self.retain_cid_bytes(block_key(cid));
        Ok(())
    }

    fn release_block(&self, cid: &Cid) {
        self.release_cid_bytes(&block_key(cid));
    }
}

/// The bytes of the block an identity CID names (multihash code 0x00): the
/// CID's own digest, so no store, cache or network needs to hold them. As
/// boxo's `idstore` does, the store answers them for every reader, which
/// keeps a node from asking routers and providers for bytes the request
/// already carries. The bytes need no verifying (they are the digest), and
/// they are at most 64 bytes, a CID's largest digest. `None` for any other
/// CID.
fn identity_block_data(cid: &Cid) -> Option<&[u8]> {
    (cid.hash().code() == HASH_IDENTITY).then(|| cid.hash().digest())
}

/// A store error as the block provider reports it: out of memory stays its
/// own kind ([`CoreError::OutOfMemory`]); anything else is a
/// [`CoreError::Storage`], with the error's text.
fn provider_error(error: StoreError) -> CoreError {
    if error.is_out_of_memory() {
        CoreError::OutOfMemory(error.to_string())
    } else {
        CoreError::Storage(error.to_string())
    }
}

/// The IPNS record `name` has, if it is still valid at `now`.
fn ipns_record_row(
    conn: &Connection,
    name: &str,
    now: IpnsEol,
) -> Result<Option<StoredIpnsRecord>> {
    let row = conn
        .query_row(
            "SELECT value, sequence, validity, ttl, eol_secs, eol_nanos, cached_until FROM ipns_records WHERE name = ?1",
            params![name],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, u32>(5)?,
                    row.get::<_, i64>(6)?,
                ))
            },
        )
        .optional()?;
    let Some((value, sequence, validity, ttl, eol_secs, eol_nanos, cached_until)) = row else {
        return Ok(None);
    };
    let (Ok(sequence), Ok(ttl)) = (<[u8; 8]>::try_from(sequence), <[u8; 8]>::try_from(ttl)) else {
        return Ok(None);
    };
    let eol = IpnsEol {
        secs: eol_secs,
        nanos: eol_nanos,
    };
    if eol <= now {
        return Ok(None);
    }
    Ok(Some(StoredIpnsRecord {
        value,
        sequence: u64::from_be_bytes(sequence),
        validity,
        ttl: u64::from_be_bytes(ttl),
        eol,
        cached_until: u64::try_from(cached_until).unwrap_or(0),
    }))
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn provider_cache_key(cid: &Cid) -> Vec<u8> {
    cid.hash().to_bytes()
}

fn block_key(cid: &Cid) -> Vec<u8> {
    Cid::new_v1(cid.codec(), *cid.hash()).to_bytes()
}

fn hot_cache_bytes(max_bytes: u64) -> u64 {
    max_bytes.min(DEFAULT_HOT_CACHE_BYTES)
}

/// The most blocks eviction reads and holds at once.
const EVICTION_BATCH: usize = 64;

/// The next [`EVICTION_BATCH`] blocks to evict, oldest first, after the
/// last batch's key: `(last_accessed_at, inserted_at, rowid)`. It reads
/// them off the `blocks_eviction` index, and sorts nothing.
const EVICTION_BATCH_QUERY: &str = "SELECT cid, size, last_accessed_at, inserted_at, rowid \
     FROM blocks WHERE (last_accessed_at, inserted_at, rowid) > (?1, ?2, ?3) \
     ORDER BY last_accessed_at ASC, inserted_at ASC, rowid ASC LIMIT ?4";

/// The blocks' total size on `conn`, as the `block_bytes` triggers keep it.
fn total_bytes_in(conn: &Connection) -> Result<u64> {
    let total = conn.query_row("SELECT bytes FROM block_bytes WHERE id = 0", [], |row| {
        row.get::<_, i64>(0)
    })?;
    Ok(total.max(0) as u64)
}

/// A cache write's outcome: whether the entry was stored. One that met the
/// page cap (`SQLITE_FULL`) wasn't, and that is not an error: the entry is
/// left uncached, and the request it served goes on. SQLite rolls back the
/// failed statement, so nothing of it is left behind; but a refused update
/// leaves the row it would have replaced, which a metadata caller deletes.
///
/// Only `SQLITE_FULL` is left uncached. Out of memory isn't a full store: it
/// is [`StoreError::OutOfMemory`], passed up as every other error is.
fn cached_unless_full(written: rusqlite::Result<usize>) -> Result<bool> {
    match written {
        Ok(_) => Ok(true),
        Err(rusqlite::Error::SqliteFailure(failure, _)) if failure.code == ErrorCode::DiskFull => {
            Ok(false)
        }
        Err(error) => Err(error.into()),
    }
}

// Private cache for block bytes that were already verified on put or cold read.
//
// Its capacity is a fixed reservation: a pool that counts each block by its
// allocation's footprint (its backing capacity, not its length, and its
// header) for as long as the allocation lives, so a block a reader still
// holds after the cache evicted it stays counted, and the cache never covers
// more than its capacity. A block shared with the fetch that charged it
// dynamically counts twice until the cache holds the last reference; then
// the cache takes the charge over.
//
// Its own structures count against the same pool, so many tiny blocks can't
// grow it past its capacity either: the cache itself, its maps' nodes
// (`btree_map_bytes`, which bounds them by entry count alone) and their keys'
// heap, by capacity. Room for them is taken before an entry goes in, oldest
// blocks making way.
struct VerifiedHotCache {
    pool: FixedPool,
    /// Whether it caches anything: not when its capacity is zero, or too
    /// small for its maps.
    enabled: bool,
    /// The pool's room for the cache's own structures ([`Self::index_bytes`]),
    /// itself alone when it caches nothing.
    index: PoolShare,
    /// The heap the keys of both maps own.
    key_heap: usize,
    clock: u64,
    entries: BTreeMap<Vec<u8>, VerifiedHotBlock>,
    /// Entries whose bytes still carry a dynamic charge, to hand over once
    /// the cache holds them alone.
    charged: BTreeSet<Vec<u8>>,
}

/// What the hot cache's own structures take besides its maps' nodes and
/// keys: the cache in its store's `Arc<Mutex<_>>`, and its pool's counter in
/// its own `Arc`. All a hot cache that caches nothing takes.
const HOT_CACHE_OWN_BYTES: usize = std::mem::size_of::<Mutex<VerifiedHotCache>>()
    + 2 * std::mem::size_of::<usize>()
    + FixedPool::HEAP_BYTES;

/// The fixed capacity of a hot cache of `max_bytes`: at least its own
/// structures, which even one that caches nothing keeps.
fn hot_cache_fixed_bytes(max_bytes: u64) -> usize {
    usize::try_from(max_bytes)
        .unwrap_or(usize::MAX)
        .max(HOT_CACHE_OWN_BYTES)
}

/// What the hot cache is given: bytes to share, or bytes to copy (once
/// it has room for the copy).
enum HotInput<'a> {
    Shared(ChargedBytes),
    Copy(&'a [u8]),
}

struct VerifiedHotBlock {
    data: HeldBytes,
    last_accessed: u64,
    last_persistent_touch: u64,
}

struct VerifiedHotCacheHit<T> {
    data: T,
    touch_persistent: bool,
}

impl Drop for VerifiedHotCache {
    /// The cached blocks, the maps and their keys go first: the room, and
    /// with the last of the pool's handles or covers its lease, go only
    /// after them, so the reservation is given back only once what it stands
    /// for is freed. (Fields would drop in their order, the room and the
    /// pool before the maps, and the last block's cover before the maps'
    /// last node and the charged set's keys.) The pool's counter is freed in
    /// the same drop, right after.
    fn drop(&mut self) {
        self.entries.clear();
        self.charged.clear();
    }
}

impl VerifiedHotCache {
    /// A closed store's hot cache: none. It holds, counts and allocates
    /// nothing (its pool is the pool of nothing), and keeps no lease.
    fn closed() -> Self {
        let pool = FixedPool::none();
        let index = pool.share(0).expect("a share of nothing fits");
        Self {
            enabled: false,
            index,
            pool,
            key_heap: 0,
            clock: 0,
            entries: BTreeMap::new(),
            charged: BTreeSet::new(),
        }
    }

    /// What its own structures count: nothing once its store is closed.
    fn own_bytes(&self) -> usize {
        if self.pool.capacity() == 0 {
            0
        } else {
            HOT_CACHE_OWN_BYTES
        }
    }

    fn new(max_bytes: u64) -> Self {
        let pool = FixedPool::new(hot_cache_fixed_bytes(max_bytes));
        // Its own structures count from the start.
        let index = pool
            .share(HOT_CACHE_OWN_BYTES)
            .expect("a cache's capacity holds its own structures");
        let mut cache = Self {
            enabled: max_bytes > 0,
            index,
            pool,
            key_heap: 0,
            clock: 0,
            entries: BTreeMap::new(),
            charged: BTreeSet::new(),
        };
        // Then room for its maps: a pool too small for them caches nothing.
        if cache.enabled && !cache.true_index() {
            cache.enabled = false;
        }
        cache
    }

    /// What its structures take, at most, with `entries` and `charged` more
    /// entries in its maps, and `key_heap` more bytes of keys.
    fn index_bytes(&self, entries: usize, charged: usize, key_heap: usize) -> usize {
        if !self.enabled {
            // It never allocates its maps' nodes.
            return self.own_bytes();
        }
        HOT_CACHE_OWN_BYTES
            .saturating_add(btree_map_bytes::<Vec<u8>, VerifiedHotBlock>(
                self.entries.len().saturating_add(entries),
            ))
            .saturating_add(btree_map_bytes::<Vec<u8>, ()>(
                self.charged.len().saturating_add(charged),
            ))
            .saturating_add(self.key_heap)
            .saturating_add(key_heap)
    }

    /// Sizes the room for its structures to what they take now: `false` if
    /// it can't grow to it.
    fn true_index(&mut self) -> bool {
        let bytes = self.index_bytes(0, 0, 0);
        self.index.try_resize(bytes)
    }

    /// Takes over the dynamic charges of the entries the cache now holds
    /// alone.
    fn take_over_charges(&mut self) {
        let Self {
            entries,
            charged,
            key_heap,
            ..
        } = self;
        let before = charged.len();
        charged.retain(|cid| {
            let keep = entries.get(cid).is_some_and(|entry| {
                !entry.data.take_over_if_only_held() && entry.data.bytes().charged_bytes() > 0
            });
            if !keep {
                *key_heap = key_heap.saturating_sub(cid.capacity());
            }
            keep
        });
        if charged.len() != before {
            self.true_index();
        }
    }

    fn touch(&mut self, cid: &[u8], now: u64) -> Option<(&VerifiedHotBlock, bool)> {
        let entry = self.entries.get_mut(cid)?;
        self.clock = self.clock.saturating_add(1);
        entry.last_accessed = self.clock;
        let touch_persistent =
            now.saturating_sub(entry.last_persistent_touch) >= HOT_CACHE_TOUCH_INTERVAL.as_secs();
        if touch_persistent {
            entry.last_persistent_touch = now;
        }
        Some((entry, touch_persistent))
    }

    fn get_verified(&mut self, cid: &[u8], now: u64) -> Option<VerifiedHotCacheHit<ChargedBytes>> {
        self.take_over_charges();
        let (entry, touch_persistent) = self.touch(cid, now)?;
        Some(VerifiedHotCacheHit {
            data: entry.data.bytes().clone(),
            touch_persistent,
        })
    }

    fn get_verified_range(
        &mut self,
        cid: &[u8],
        now: u64,
        start: u64,
        end: u64,
    ) -> Option<VerifiedHotCacheHit<Vec<u8>>> {
        self.take_over_charges();
        let (entry, touch_persistent) = self.touch(cid, now)?;
        Some(VerifiedHotCacheHit {
            data: block_data_range(entry.data.bytes(), start, end),
            touch_persistent,
        })
    }

    fn put_verified(&mut self, cid: Vec<u8>, data: ChargedBytes, now: u64) {
        self.put_input(cid, HotInput::Shared(data), now);
    }

    fn put_input(&mut self, cid: Vec<u8>, input: HotInput<'_>, now: u64) {
        self.take_over_charges();
        self.remove(&cid);
        if !self.enabled {
            return;
        }
        // Bytes to copy (plain input, or bytes another pool covers: one
        // cover per allocation) are copied only once this pool has room for
        // the copy. Make room oldest first: evicting a block a reader still
        // holds frees no room, as it stays covered until it is freed.
        let copy: Option<&[u8]> = match &input {
            HotInput::Copy(data) => Some(data),
            HotInput::Shared(data) if data.is_covered() && !self.pool.covers(data) => {
                Some(data.as_slice())
            }
            HotInput::Shared(_) => None,
        };
        let (footprint, charged) = match (copy, &input) {
            (Some(bytes), _) => (bytes.len().saturating_add(ChargedBytes::HEADER_BYTES), 0),
            (None, HotInput::Shared(data)) if self.pool.covers(data) => {
                (0, usize::from(data.charged_bytes() > 0))
            }
            (None, HotInput::Shared(data)) => {
                (data.footprint(), usize::from(data.charged_bytes() > 0))
            }
            (None, HotInput::Copy(_)) => return,
        };
        // Its key, and the charged set's copy of it.
        let key_heap = cid.capacity().saturating_add(charged * cid.len());
        // Even alone in the cache it wouldn't fit: evict nothing for it.
        let alone = HOT_CACHE_OWN_BYTES
            .saturating_add(btree_map_bytes::<Vec<u8>, VerifiedHotBlock>(1))
            .saturating_add(btree_map_bytes::<Vec<u8>, ()>(charged))
            .saturating_add(key_heap)
            .saturating_add(footprint);
        if alone > self.pool.capacity() {
            return;
        }
        let data = loop {
            // Room for its entry in the maps first, then for its bytes: each
            // taken before anything is allocated for it.
            let index = self.index_bytes(1, charged, key_heap);
            let roomy = self.index.try_resize(index);
            if roomy {
                let held = match (copy, &input) {
                    (Some(bytes), _) => self.pool.hold_copy(bytes.len(), || {
                        #[cfg(test)]
                        tests::HOT_CACHE_COPIES.with(|copies| copies.set(copies.get() + 1));
                        bytes.to_vec()
                    }),
                    (None, HotInput::Shared(data)) => self.pool.hold(data),
                    (None, HotInput::Copy(_)) => None,
                };
                if let Some(held) = held {
                    break held;
                }
            }
            if !self.evict_oldest() {
                self.true_index();
                return;
            }
        };
        self.clock = self.clock.saturating_add(1);
        if data.bytes().charged_bytes() > 0 {
            let key = cid.clone();
            self.key_heap = self.key_heap.saturating_add(key.capacity());
            self.charged.insert(key);
        }
        self.key_heap = self.key_heap.saturating_add(cid.capacity());
        self.entries.insert(
            cid,
            VerifiedHotBlock {
                data,
                last_accessed: self.clock,
                last_persistent_touch: now,
            },
        );
        self.take_over_charges();
        // Its room was taken before it went in, for its key's copy at the
        // key's length, which is all a copy takes: this only shrinks. Were it
        // ever to grow past the pool, the block wouldn't stay.
        if !self.true_index() {
            self.remove_used_at(self.clock);
        }
    }

    fn evict_oldest(&mut self) -> bool {
        let Some(oldest) = self.entries.values().map(|block| block.last_accessed).min() else {
            return false;
        };
        self.remove_used_at(oldest);
        true
    }

    /// Removes the entry last used at `tick` (ticks are unique), its key
    /// going with it rather than copied to look it up by.
    fn remove_used_at(&mut self, tick: u64) {
        let Self {
            entries,
            charged,
            key_heap,
            ..
        } = self;
        entries.retain(|cid, block| {
            if block.last_accessed != tick {
                return true;
            }
            *key_heap = key_heap.saturating_sub(cid.capacity());
            if let Some(key) = charged.take(cid) {
                *key_heap = key_heap.saturating_sub(key.capacity());
            }
            false
        });
        self.true_index();
    }

    fn remove(&mut self, cid: &[u8]) {
        if let Some((key, _)) = self.entries.remove_entry(cid) {
            self.key_heap = self.key_heap.saturating_sub(key.capacity());
        }
        if let Some(key) = self.charged.take(cid) {
            self.key_heap = self.key_heap.saturating_sub(key.capacity());
        }
        self.true_index();
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.charged.clear();
        self.key_heap = 0;
        self.true_index();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use freedom_ipfs_core::{cid_from_data, CODEC_DAG_PB, CODEC_RAW};

    fn pragma(store: &SqliteBlockStore, name: &str) -> i64 {
        store
            .conn
            .lock()
            .query_row(&format!("PRAGMA {name}"), [], |row| row.get(0))
            .unwrap()
    }

    /// Eviction's cost at scale (#83), measured by hand:
    ///
    /// `FREEDOM_IPFS_EVICTION_BLOCKS=262144 cargo test --release -p freedom-ipfs-store eviction_timing -- --ignored --nocapture`
    ///
    /// A file store of that many 1 KiB blocks, at its limit, every block
    /// last touched in the same second, or one second apart. Then ten puts,
    /// each evicting one block, and a trim of `FREEDOM_IPFS_EVICTION_TRIM`
    /// blocks (100 by default). It prints each eviction query's plan, and
    /// the times.
    #[test]
    #[ignore = "a measurement, run by hand"]
    fn eviction_timing() {
        let env = |name: &str, default: usize| {
            std::env::var(name)
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(default)
        };
        let blocks = env("FREEDOM_IPFS_EVICTION_BLOCKS", 262_144);
        let trim = env("FREEDOM_IPFS_EVICTION_TRIM", 100);
        let data = |i: usize| {
            let mut data = vec![0u8; 1024];
            data[..8].copy_from_slice(&(i as u64).to_le_bytes());
            data
        };
        for (layout, spread) in [("same second", false), ("one a second", true)] {
            let dir = tempfile::tempdir().unwrap();
            let store =
                SqliteBlockStore::open(dir.path().join("blocks.sqlite"), (blocks * 1024) as u64)
                    .unwrap();
            let started = std::time::Instant::now();
            {
                let mut conn = store.conn.lock();
                let tx = conn.transaction().unwrap();
                {
                    let mut insert = tx
                        .prepare(
                            "INSERT INTO blocks(cid, codec, size, data, inserted_at, last_accessed_at) \
                             VALUES (?1, ?2, 1024, ?3, ?4, ?4)",
                        )
                        .unwrap();
                    for i in 0..blocks {
                        let data = data(i);
                        let cid = cid_from_data(CODEC_RAW, &data);
                        let at = 1_000_000 + if spread { i as i64 } else { 0 };
                        insert
                            .execute(params![block_key(&cid), CODEC_RAW as i64, data, at])
                            .unwrap();
                    }
                }
                tx.commit().unwrap();
            }
            let filled = started.elapsed();
            if !spread {
                let conn = store.conn.lock();
                let mut plan = conn
                    .prepare(&format!("EXPLAIN QUERY PLAN {EVICTION_BATCH_QUERY}"))
                    .unwrap();
                let mut rows = Vec::new();
                let mut query = plan
                    .query(params![i64::MIN, i64::MIN, i64::MIN, EVICTION_BATCH as i64])
                    .unwrap();
                while let Some(row) = query.next().unwrap() {
                    rows.push(row.get::<_, String>(3).unwrap());
                }
                println!("EVICTION plan: {rows:?}");
            }
            let started = std::time::Instant::now();
            for _ in 0..10 {
                store.total_bytes().unwrap();
            }
            let sum = started.elapsed() / 10;
            let started = std::time::Instant::now();
            for _ in 0..10 {
                let conn = store.conn.lock();
                let mut oldest = conn.prepare(EVICTION_BATCH_QUERY).unwrap();
                let mut rows = oldest
                    .query(params![i64::MIN, i64::MIN, i64::MIN, EVICTION_BATCH as i64])
                    .unwrap();
                rows.next().unwrap().unwrap();
            }
            let oldest = started.elapsed() / 10;
            println!("EVICTION {blocks} blocks, {layout}: total_bytes {sum:?}; the oldest evictable CID {oldest:?}");
            let started = std::time::Instant::now();
            for i in 0..10 {
                let data = data(blocks + i);
                store
                    .put_block(&cid_from_data(CODEC_RAW, &data), &data)
                    .unwrap();
            }
            let per_put = started.elapsed() / 10;
            let started = std::time::Instant::now();
            store
                .trim_blocks_to(((blocks - trim) * 1024) as u64)
                .unwrap();
            let trimmed = started.elapsed();
            assert_eq!(store.block_count().unwrap() as usize, blocks - trim);
            println!(
                "EVICTION {blocks} blocks, {layout}: filled in {filled:?}; a put that evicts one \
                 block {per_put:?}; a trim of {trim} blocks {trimmed:?}"
            );
        }
    }

    #[test]
    fn default_options_size_the_store_as_before() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        assert_eq!(store.max_bytes, 1024 * 1024);
        assert_eq!(store.hot_cache_capacity(), 1024 * 1024);
        let store = SqliteBlockStore::in_memory(0).unwrap();
        assert_eq!(store.max_bytes, DEFAULT_CACHE_BYTES);
        assert_eq!(store.hot_cache_capacity(), DEFAULT_HOT_CACHE_BYTES);
    }

    #[test]
    fn an_in_memory_store_keeps_temporary_tables_in_memory() {
        // 2 is MEMORY.
        assert_eq!(
            pragma(&SqliteBlockStore::in_memory(0).unwrap(), "temp_store"),
            2
        );
        let store = SqliteBlockStore::in_memory_with(StoreOptions::default()).unwrap();
        assert_eq!(pragma(&store, "temp_store"), 2);
    }

    #[test]
    fn the_temp_store_option_keeps_temporary_data_in_memory() {
        let dir = tempfile::tempdir().unwrap();
        // Today's default: a file store keeps SQLite's default; an in-memory
        // store keeps its temporary data in memory regardless.
        let file = SqliteBlockStore::open(dir.path().join("default.sqlite3"), 0).unwrap();
        assert_eq!(pragma(&file, "temp_store"), 0);
        assert_eq!(
            pragma(&SqliteBlockStore::in_memory(0).unwrap(), "temp_store"),
            2
        );
        let memory = SqliteBlockStore::open_with(
            dir.path().join("memory.sqlite3"),
            StoreOptions {
                temp_store: TempStore::Memory,
                ..StoreOptions::default()
            },
        )
        .unwrap();
        assert_eq!(pragma(&memory, "temp_store"), 2);
    }

    /// A sort far past the page cache (every block's data, with a page cache
    /// of a few pages) completes with its temporary data in memory.
    #[test]
    fn a_sort_past_the_page_cache_completes_in_memory() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteBlockStore::open_with(
            dir.path().join("spill.sqlite3"),
            StoreOptions {
                temp_store: TempStore::Memory,
                cache_kib: Some(16),
                ..StoreOptions::default()
            },
        )
        .unwrap();
        // 4 MiB of blocks: past SQLite's 1 MiB minimum before a sort spills.
        let blocks: Vec<Vec<u8>> = (0..512u32)
            .map(|i| {
                let mut data = vec![0u8; 8192];
                data[..4].copy_from_slice(&i.to_be_bytes());
                data
            })
            .collect();
        for data in &blocks {
            let cid = cid_from_data(CODEC_RAW, data);
            store.put_block(&cid, data).unwrap();
        }
        let car = store.export_car().unwrap();
        assert!(car.len() > 512 * 8192, "{}", car.len());
    }

    #[test]
    fn options_set_the_page_cap_and_the_page_cache() {
        let store = SqliteBlockStore::in_memory_with(StoreOptions {
            max_page_count: Some(500),
            cache_kib: Some(1024),
            ..StoreOptions::default()
        })
        .unwrap();
        assert_eq!(pragma(&store, "max_page_count"), 500);
        assert_eq!(pragma(&store, "cache_size"), -1024);
        let size = pragma(&store, "page_size") as u64;
        assert_eq!(
            store.page_bytes().unwrap(),
            pragma(&store, "page_count") as u64 * size
        );
    }

    #[test]
    fn a_page_cap_that_cant_be_installed_fails_the_open() {
        let dir = std::env::temp_dir().join(format!(
            "freedom-ipfs-store-cap-{}-{}",
            std::process::id(),
            now_secs()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("store.sqlite");
        let store = SqliteBlockStore::open(&path, 0).unwrap();
        for i in 0..4u8 {
            let data = vec![i; 64 * 1024];
            store
                .put_block(&cid_from_data(CODEC_RAW, &data), &data)
                .unwrap();
        }
        let pages = pragma(&store, "page_count");
        assert!(store.close(Duration::from_secs(5)));
        drop(store);
        // Below the pages the database already has.
        let refused = SqliteBlockStore::open_with(
            &path,
            StoreOptions {
                max_page_count: Some(1),
                ..StoreOptions::default()
            },
        );
        assert!(
            matches!(refused, Err(StoreError::PageCap { requested: 1, installed }) if installed >= pages),
            "{:?}",
            refused.err()
        );
        // At or above them it holds.
        let held = SqliteBlockStore::open_with(
            &path,
            StoreOptions {
                max_page_count: Some(pages as u32 + 10),
                ..StoreOptions::default()
            },
        )
        .unwrap();
        assert_eq!(pragma(&held, "max_page_count"), pages + 10);
        drop(held);
        // Past SQLite's own limit.
        let past = SqliteBlockStore::in_memory_with(StoreOptions {
            max_page_count: Some(u32::MAX),
            ..StoreOptions::default()
        });
        assert!(
            matches!(past, Err(StoreError::PageCap { .. })),
            "{:?}",
            past.err()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A fetched block's bytes as a view into a larger, charged receive
    /// buffer: `len` of `backing` bytes, `backing` reserved from `budget`.
    fn charged_view(
        budget: &freedom_ipfs_core::MemoryBudget,
        data: &[u8],
        backing: usize,
    ) -> ChargedBytes {
        let mut buffer =
            freedom_ipfs_core::ReservedVec::zeroed(backing, budget.try_reserve(backing).unwrap())
                .unwrap();
        buffer.as_mut_slice()[..data.len()].copy_from_slice(data);
        buffer.into_charged().slice(0, data.len())
    }

    thread_local! {
        /// Copies the hot cache made of another pool's bytes, on this thread.
        pub(super) static HOT_CACHE_COPIES: std::cell::Cell<usize> =
            const { std::cell::Cell::new(0) };
    }

    /// What the hot cache counts for its blocks' bytes alone: its pool's use
    /// but for its own structures.
    fn covered(store: &SqliteBlockStore) -> u64 {
        let hot = store.hot.lock();
        (hot.pool.used() - hot.index.bytes()) as u64
    }

    /// A hot cache's capacity for exactly one block of `len` bytes, copied
    /// in (so uncharged), with its entry.
    fn room_for_one(cid: &Cid, len: usize) -> u64 {
        (HOT_CACHE_OWN_BYTES
            + btree_map_bytes::<Vec<u8>, VerifiedHotBlock>(1)
            + btree_map_bytes::<Vec<u8>, ()>(0)
            + block_key(cid).capacity()
            + len
            + ChargedBytes::HEADER_BYTES) as u64
    }

    #[test]
    fn a_full_hot_cache_copies_no_foreign_block_it_can_not_hold() {
        const N: usize = 123_457;
        let capacity = room_for_one(&cid_from_data(CODEC_RAW, b"key"), N);
        let store = || {
            SqliteBlockStore::in_memory_with(StoreOptions {
                max_bytes: 4 << 20,
                hot_cache_bytes: Some(capacity),
                ..StoreOptions::default()
            })
            .unwrap()
        };
        let (a, b) = (store(), store());
        let first = vec![1u8; N];
        let second = vec![2u8; N];
        let (first_cid, second_cid) = (
            cid_from_data(CODEC_RAW, &first),
            cid_from_data(CODEC_RAW, &second),
        );
        a.put_block(&first_cid, &first).unwrap();
        b.put_block(&second_cid, &second).unwrap();
        let from_a = a.get(&first_cid).unwrap().unwrap();
        assert!(from_a.charged().is_covered());
        // A reader pins B's only block: B has no room it can make.
        let pinned = b.get(&second_cid).unwrap().unwrap();
        HOT_CACHE_COPIES.with(|copies| copies.set(0));
        b.put(&from_a).unwrap();
        assert_eq!(
            HOT_CACHE_COPIES.with(std::cell::Cell::get),
            0,
            "no uncovered copy"
        );
        assert_eq!(covered(&b), (N + ChargedBytes::HEADER_BYTES) as u64);
        // With room, it copies once, into room it holds.
        drop(pinned);
        let third = vec![3u8; 1_000];
        b.put_block(&cid_from_data(CODEC_RAW, &third), &third)
            .unwrap();
        HOT_CACHE_COPIES.with(|copies| copies.set(0));
        b.put(&from_a).unwrap();
        assert_eq!(HOT_CACHE_COPIES.with(std::cell::Cell::get), 1);
        assert!(b.hot.lock().entries.contains_key(&block_key(&first_cid)));
        assert!(b.hot_cache_used() <= capacity);
    }

    #[test]
    fn a_full_hot_cache_copies_no_plain_put_it_can_not_hold() {
        const N: usize = 123_457;
        let capacity = room_for_one(&cid_from_data(CODEC_RAW, b"key"), N);
        let store = SqliteBlockStore::in_memory_with(StoreOptions {
            max_bytes: 4 << 20,
            hot_cache_bytes: Some(capacity),
            ..StoreOptions::default()
        })
        .unwrap();
        let (first, second) = (vec![1u8; N], vec![2u8; N]);
        let (first_cid, second_cid) = (
            cid_from_data(CODEC_RAW, &first),
            cid_from_data(CODEC_RAW, &second),
        );
        store.put_block(&first_cid, &first).unwrap();
        // A reader pins the cache's only block: it has no room to make.
        let pinned = store.get(&first_cid).unwrap().unwrap();
        HOT_CACHE_COPIES.with(|copies| copies.set(0));
        store.put_block(&second_cid, &second).unwrap();
        assert_eq!(
            HOT_CACHE_COPIES.with(std::cell::Cell::get),
            0,
            "no uncovered copy"
        );
        assert_eq!(covered(&store), (N + ChargedBytes::HEADER_BYTES) as u64);
        assert!(
            store.get(&second_cid).unwrap().is_some(),
            "stored all the same"
        );
        // With room, the copy is made once, into room it holds.
        drop(pinned);
        let third = vec![3u8; N];
        HOT_CACHE_COPIES.with(|copies| copies.set(0));
        store
            .put_block(&cid_from_data(CODEC_RAW, &third), &third)
            .unwrap();
        assert_eq!(HOT_CACHE_COPIES.with(std::cell::Cell::get), 1);
        assert!(store.hot_cache_used() <= capacity);
    }

    #[test]
    fn the_hot_cache_counts_allocations_and_takes_charges_over_from_the_last_owner() {
        let budget = freedom_ipfs_core::MemoryBudget::new(1 << 20);
        let store = SqliteBlockStore::in_memory_with(StoreOptions {
            max_bytes: 1 << 20,
            hot_cache_bytes: Some(16 * 1024),
            ..StoreOptions::default()
        })
        .unwrap();
        assert_eq!(store.hot_cache_capacity(), 16 * 1024);
        let data = vec![7u8; 3_000];
        let cid = cid_from_data(CODEC_RAW, &data);
        let fetched = charged_view(&budget, &data, 4_000);

        // Shared with the fetch, the block counts twice: its whole 4,000-byte
        // allocation (and its header) in the cache's capacity, and its
        // dynamic charge.
        const FOOTPRINT: u64 = 4_000 + ChargedBytes::HEADER_BYTES as u64;
        store.put_charged(&cid, &fetched).unwrap();
        assert_eq!(covered(&store), FOOTPRINT);
        assert_eq!(budget.used(), 4_000);
        let hit = store.get(&cid).unwrap().unwrap();
        assert_eq!(hit.data(), &data[..]);
        assert_eq!(hit.charged().backing_capacity(), 4_000, "no copy");
        assert_eq!(budget.used(), 4_000);

        // Once the cache holds the last reference, it takes the charge over,
        // as the last other handle is dropped.
        drop(fetched);
        assert_eq!(budget.used(), 4_000);
        drop(hit);
        assert_eq!(budget.used(), 0);
        assert_eq!(covered(&store), FOOTPRINT);
        assert!(store.get(&cid).unwrap().is_some());

        // A reader holds it while the cache evicts it: it stays counted
        // until the reader lets go, so other blocks can't take its room.
        let reader = store.get(&cid).unwrap().unwrap();
        for n in 0..6u8 {
            let other = vec![n; 3_000];
            store
                .put_block(&cid_from_data(CODEC_RAW, &other), &other)
                .unwrap();
        }
        assert!(!store.hot.lock().entries.contains_key(&block_key(&cid)));
        assert!(store.hot_cache_used() <= 16 * 1024);
        let held = covered(&store);
        drop(reader);
        assert_eq!(covered(&store), held - FOOTPRINT);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn the_hot_cache_is_sized_apart_from_max_bytes() {
        let off = SqliteBlockStore::in_memory_with(StoreOptions {
            hot_cache_bytes: Some(0),
            ..StoreOptions::default()
        })
        .unwrap();
        let data = b"not kept twice";
        let cid = cid_from_data(CODEC_RAW, data);
        off.put_block(&cid, data).unwrap();
        assert!(off.hot.lock().entries.is_empty());
        assert_eq!(off.get(&cid).unwrap().unwrap().data(), data);

        let large = SqliteBlockStore::in_memory_with(StoreOptions {
            max_bytes: 1024,
            hot_cache_bytes: Some(64 * 1024 * 1024),
            ..StoreOptions::default()
        })
        .unwrap();
        assert_eq!(large.hot_cache_capacity(), 64 * 1024 * 1024);
    }

    #[test]
    fn a_write_past_the_page_cap_leaves_its_entry_uncached() {
        let store = SqliteBlockStore::in_memory_with(StoreOptions {
            max_page_count: Some(64),
            ..StoreOptions::default()
        })
        .unwrap();
        let cap = 64 * pragma(&store, "page_size") as u64;
        // 64 KiB blocks until one doesn't fit: every put succeeds.
        let mut stored = Vec::new();
        let mut refused = None;
        for i in 0..16u8 {
            let data = vec![i; 64 * 1024];
            let cid = cid_from_data(CODEC_RAW, &data);
            store.put_block(&cid, &data).unwrap();
            if store.get(&cid).unwrap().is_some() {
                stored.push((cid, data));
            } else {
                refused = Some(cid);
                break;
            }
        }
        let refused = refused.expect("the page cap was never met");
        assert!(!stored.is_empty());
        assert!(!store.hot.lock().entries.contains_key(&block_key(&refused)));
        for (cid, data) in &stored {
            assert_eq!(store.get(cid).unwrap().unwrap().data(), &data[..]);
        }
        assert!(store.page_bytes().unwrap() <= cap);

        // Names, provider records and bad providers that need new pages
        // are left uncached too.
        let long = "x".repeat(16 * 1024);
        store
            .put_name_record("example.com", &long, Duration::from_secs(60))
            .unwrap();
        assert_eq!(store.get_name_record("example.com").unwrap(), None);
        let providers = vec![CachedProviderRecord {
            id: Some("peer".to_string()),
            addrs: vec![long.clone()],
        }];
        store
            .put_provider_records(&refused, &providers, Duration::from_secs(60))
            .unwrap();
        assert_eq!(store.get_provider_records(&refused).unwrap(), None);
        store
            .mark_bad_provider(&long, "slow", Duration::from_secs(60))
            .unwrap();
        assert!(!store.is_bad_provider(&long).unwrap());

        // A refreshed entry that no longer fits is gone, not left stale.
        // (Seeded first, then the store filled again.)
        store.trim_blocks_to(0).unwrap();
        store
            .put_name_record("seeded.example", "old-target", Duration::from_secs(60))
            .unwrap();
        let seeded = vec![CachedProviderRecord {
            id: Some("old".to_string()),
            addrs: vec![],
        }];
        store
            .put_provider_records(&refused, &seeded, Duration::from_secs(60))
            .unwrap();
        store
            .mark_bad_provider("seeded-peer", "old", Duration::from_secs(60))
            .unwrap();
        assert_eq!(
            store.get_name_record("seeded.example").unwrap().as_deref(),
            Some("old-target")
        );
        assert!(store.get_provider_records(&refused).unwrap().is_some());
        assert!(store.is_bad_provider("seeded-peer").unwrap());
        for i in 0..16u8 {
            let data = vec![i.wrapping_add(100); 64 * 1024];
            let cid = cid_from_data(CODEC_RAW, &data);
            store.put_block(&cid, &data).unwrap();
            if store.get(&cid).unwrap().is_none() {
                break;
            }
        }
        store
            .put_name_record("seeded.example", &long, Duration::from_secs(60))
            .unwrap();
        assert_eq!(store.get_name_record("seeded.example").unwrap(), None);
        store
            .put_provider_records(&refused, &providers, Duration::from_secs(60))
            .unwrap();
        assert_eq!(store.get_provider_records(&refused).unwrap(), None);
        let long_reason = "r".repeat(16 * 1024);
        store
            .mark_bad_provider("seeded-peer", &long_reason, Duration::from_secs(60))
            .unwrap();
        assert!(!store.is_bad_provider("seeded-peer").unwrap());

        // Room made, the same block is cached again.
        store.trim_blocks_to(0).unwrap();
        let data = vec![0u8; 64 * 1024];
        let cid = cid_from_data(CODEC_RAW, &data);
        store.put_block(&cid, &data).unwrap();
        assert!(store.get(&cid).unwrap().is_some());
    }

    /// An SQLite error with `code`, as rusqlite gives it.
    fn sqlite_error(code: std::ffi::c_int) -> rusqlite::Error {
        rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(code), None)
    }

    #[track_caller]
    fn assert_out_of_memory<T: std::fmt::Debug>(result: Result<T>) {
        assert!(
            matches!(result, Err(StoreError::OutOfMemory(_))),
            "{result:?}"
        );
    }

    #[test]
    fn out_of_memory_is_its_own_kind() {
        use rusqlite::ffi;
        for code in [ffi::SQLITE_NOMEM, ffi::SQLITE_IOERR_NOMEM] {
            let error = StoreError::from(sqlite_error(code));
            assert!(matches!(error, StoreError::OutOfMemory(_)), "{error:?}");
            assert!(error.is_out_of_memory());
        }
        // Anything else is an SQLite error, as before.
        for code in [
            ffi::SQLITE_FULL,
            ffi::SQLITE_ERROR,
            ffi::SQLITE_IOERR,
            ffi::SQLITE_IOERR_WRITE,
            ffi::SQLITE_BUSY,
            ffi::SQLITE_TOOBIG,
        ] {
            let error = StoreError::from(sqlite_error(code));
            assert!(matches!(error, StoreError::Sqlite(_)), "{error:?}");
            assert!(!error.is_out_of_memory());
        }
        // Built around one elsewhere, it is told all the same.
        assert!(StoreError::Sqlite(sqlite_error(ffi::SQLITE_NOMEM)).is_out_of_memory());
        assert!(StoreError::Core(CoreError::OutOfMemory("sqlite".into())).is_out_of_memory());
        assert!(!StoreError::Core(CoreError::Storage("sqlite".into())).is_out_of_memory());

        // A full store's write is left uncached; out of memory passes up.
        assert!(!cached_unless_full(Err(sqlite_error(ffi::SQLITE_FULL))).unwrap());
        assert_out_of_memory(cached_unless_full(Err(sqlite_error(ffi::SQLITE_NOMEM))));

        // The block provider keeps the kind, and anything else's text.
        let provided = provider_error(StoreError::from(sqlite_error(ffi::SQLITE_NOMEM)));
        assert!(provided.is_out_of_memory(), "{provided:?}");
        let other = StoreError::from(sqlite_error(ffi::SQLITE_ERROR));
        let text = other.to_string();
        assert!(matches!(provider_error(other), CoreError::Storage(kept) if kept == text));
    }

    /// Makes every insert, update and delete on `tables` fail as SQLite does
    /// when it runs out of memory, with no allocation failing: a temporary
    /// trigger calls a function that answers `SQLITE_NOMEM`.
    fn writes_run_out_of_memory(store: &SqliteBlockStore, tables: &[&str]) {
        let conn = store.conn.lock();
        conn.create_scalar_function(
            "out_of_memory",
            0,
            rusqlite::functions::FunctionFlags::SQLITE_UTF8,
            |_| Err::<i64, _>(sqlite_error(rusqlite::ffi::SQLITE_NOMEM)),
        )
        .unwrap();
        for table in tables {
            for event in ["INSERT", "UPDATE", "DELETE"] {
                conn.execute_batch(&format!(
                    "CREATE TEMP TRIGGER out_of_memory_{table}_{event} BEFORE {event} ON {table} \
                     BEGIN SELECT out_of_memory(); END;"
                ))
                .unwrap();
            }
        }
    }

    #[test]
    fn out_of_memory_passes_up_from_every_write() {
        let store = SqliteBlockStore::in_memory(1 << 20).unwrap();
        let ttl = Duration::from_secs(60);
        // Seeded first: a block a read finds cold, and expired entries a
        // read deletes.
        let kept = vec![1u8; 1024];
        let kept_cid = cid_from_data(CODEC_RAW, &kept);
        store.put_block(&kept_cid, &kept).unwrap();
        store.hot.lock().clear();
        store
            .put_name_record("expired.example", "/ipfs/target", ttl)
            .unwrap();
        store.put_provider_records(&kept_cid, &[], ttl).unwrap();
        store
            .mark_bad_provider("expired-peer", "slow", ttl)
            .unwrap();
        store
            .conn
            .lock()
            .execute_batch(
                "UPDATE name_cache SET expires_at = 0;
                 UPDATE provider_cache SET expires_at = 0;
                 UPDATE bad_providers SET expires_at = 0;",
            )
            .unwrap();
        writes_run_out_of_memory(
            &store,
            &[
                "blocks",
                "name_cache",
                "provider_cache",
                "bad_providers",
                "ipns_records",
            ],
        );

        // The writes a full store leaves uncached (`cached_unless_full`).
        let data = vec![2u8; 1024];
        let cid = cid_from_data(CODEC_RAW, &data);
        assert_out_of_memory(store.put_block(&cid, &data));
        assert_out_of_memory(store.put(&Block::new(cid, data.clone()).unwrap()));
        assert_out_of_memory(store.put_name_record("example.com", "/ipfs/target", ttl));
        assert_out_of_memory(store.put_provider_records(&cid, &[], ttl));
        assert_out_of_memory(store.mark_bad_provider("peer", "slow", ttl));
        assert_out_of_memory(store.install_ipns_record("name", &ipns_record(1, eol_in(3600))));
        // Reads that write: a cold block's touch, and expired entries'
        // deletes; and the block provider's reads.
        assert_out_of_memory(store.get(&kept_cid));
        assert_out_of_memory(store.get_range(&kept_cid, 0, 9));
        let provided = store.get_block(&kept_cid);
        assert!(
            matches!(provided, Err(CoreError::OutOfMemory(_))),
            "{provided:?}"
        );
        let provided = store.get_block_range(&kept_cid, 0, 9);
        assert!(
            matches!(provided, Err(CoreError::OutOfMemory(_))),
            "{provided:?}"
        );
        assert_out_of_memory(store.get_name_record("expired.example"));
        assert_out_of_memory(store.get_provider_records(&kept_cid));
        assert_out_of_memory(store.is_bad_provider("expired-peer"));
        // Eviction, and clearing.
        assert_out_of_memory(store.trim_blocks_to(0));
        assert_out_of_memory(store.clear());
        assert_out_of_memory(store.clear_provider_metadata());
        // Nothing was written.
        store
            .conn
            .lock()
            .execute_batch(
                "DROP TRIGGER out_of_memory_blocks_INSERT;
                 DROP TRIGGER out_of_memory_blocks_UPDATE;",
            )
            .unwrap();
        assert_eq!(store.block_count().unwrap(), 1);
        assert_eq!(store.get(&cid).unwrap(), None);
    }

    #[test]
    fn close_releases_the_file_while_clones_are_alive() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.db");
        let store = SqliteBlockStore::open(&path, 0).unwrap();
        let data = b"closed store fixture".to_vec();
        let cid = cid_from_data(CODEC_RAW, &data);
        store.put_block(&cid, &data).unwrap();
        let leaked = store.clone();

        assert!(store.close(Duration::from_secs(1)));
        drop(store);

        // A clone that outlived close() gets errors, not the file or the hot cache.
        assert!(leaked.block_count().is_err());
        assert!(leaked.get(&cid).is_err());
        assert!(leaked.put_block(&cid, &data).is_err());

        let reopened = SqliteBlockStore::open(&path, 0).unwrap();
        assert_eq!(reopened.get(&cid).unwrap().unwrap().data(), data.as_slice());
    }

    #[test]
    fn close_gives_up_after_timeout_when_a_statement_holds_the_connection() {
        let store = SqliteBlockStore::in_memory(0).unwrap();
        let guard = store.conn.lock();
        assert!(!store.close(Duration::from_millis(20)));
        drop(guard);
        assert!(store.block_count().is_ok());
    }

    #[test]
    fn close_or_close_later_closes_once_the_statement_releases_the_connection() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.db");
        let store = SqliteBlockStore::open(&path, 0).unwrap();
        let data = b"close later fixture".to_vec();
        let cid = cid_from_data(CODEC_RAW, &data);
        store.put_block(&cid, &data).unwrap();
        let leaked = store.clone();

        // Stands in for a statement that leaked blocking work is still running.
        let guard = leaked.conn.lock();
        assert!(!store.close_or_close_later(Duration::from_millis(20)));
        drop(guard);

        // Nothing but the background close touches the store from here on;
        // it must close the file even though `leaked` is never dropped.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while leaked.block_count().is_ok() {
            assert!(
                std::time::Instant::now() < deadline,
                "store was not closed after the statement released the connection"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(leaked.get(&cid).is_err());
        assert!(leaked.put_block(&cid, &data).is_err());
        let reopened = SqliteBlockStore::open(&path, 0).unwrap();
        assert_eq!(reopened.get(&cid).unwrap().unwrap().data(), data.as_slice());
    }

    #[test]
    fn stores_and_verifies_blocks() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"cached block";
        let cid = cid_from_data(CODEC_RAW, data);
        store.put_block(&cid, data).unwrap();

        let block = store.get(&cid).unwrap().unwrap();
        assert_eq!(block.data(), data);
        assert_eq!(block.cid(), &cid);
        assert_eq!(store.block_count().unwrap(), 1);
    }

    #[test]
    fn rejected_put_does_not_populate_verified_hot_cache() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let cid = cid_from_data(CODEC_RAW, b"valid block");

        assert!(store.put_block(&cid, b"invalid block").is_err());
        assert!(!store.hot.lock().entries.contains_key(&block_key(&cid)));
    }

    #[test]
    fn evicted_put_does_not_populate_verified_hot_cache() {
        let store = SqliteBlockStore::in_memory(1).unwrap();
        let data = b"larger than cache budget";
        let cid = cid_from_data(CODEC_RAW, data);

        store.put_block(&cid, data).unwrap();

        assert_eq!(store.block_count().unwrap(), 0);
        assert!(!store.hot.lock().entries.contains_key(&block_key(&cid)));
    }

    #[test]
    fn cold_read_verifies_before_populating_verified_hot_cache() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let cid = cid_from_data(CODEC_RAW, b"valid block");
        let cid_bytes = block_key(&cid);
        store
            .conn
            .lock()
            .execute(
                r#"
                INSERT INTO blocks(cid, codec, size, data, inserted_at, last_accessed_at)
                VALUES (?1, ?2, ?3, ?4, ?5, ?5)
                "#,
                params![
                    &cid_bytes,
                    cid.codec() as i64,
                    13i64,
                    b"invalid block".as_slice(),
                    now_secs() as i64
                ],
            )
            .unwrap();

        let err = store.get(&cid).unwrap_err();
        assert!(matches!(
            err,
            StoreError::Core(CoreError::HashMismatch { .. })
        ));
        assert!(!store.hot.lock().entries.contains_key(&cid_bytes));
    }

    #[test]
    fn range_read_verifies_cold_block_before_populating_verified_hot_cache() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let cid = cid_from_data(CODEC_RAW, b"valid block");
        let cid_bytes = block_key(&cid);
        store
            .conn
            .lock()
            .execute(
                r#"
                INSERT INTO blocks(cid, codec, size, data, inserted_at, last_accessed_at)
                VALUES (?1, ?2, ?3, ?4, ?5, ?5)
                "#,
                params![
                    &cid_bytes,
                    cid.codec() as i64,
                    13i64,
                    b"invalid block".as_slice(),
                    now_secs() as i64
                ],
            )
            .unwrap();

        let err = store.get_range(&cid, 0, 4).unwrap_err();
        assert!(matches!(
            err,
            StoreError::Core(CoreError::HashMismatch { .. })
        ));
        assert!(!store.hot.lock().entries.contains_key(&cid_bytes));
    }

    /// An identity CID's block is the CID's own digest: every read finds it
    /// without a put, from neither the database nor the hot cache, and a
    /// put stores nothing (one whose bytes don't match is still refused).
    #[test]
    fn identity_cids_are_answered_from_the_cid() {
        let identity = |codec: u64, data: &[u8]| {
            Cid::new_v1(
                codec,
                cid::multihash::Multihash::<64>::wrap(HASH_IDENTITY, data).unwrap(),
            )
        };
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let empty: Cid = "bafkqaaa".parse().unwrap();
        assert_eq!(empty, identity(CODEC_RAW, b""));
        let hello = identity(CODEC_RAW, b"hello, identity");
        let node = identity(CODEC_DAG_PB, b"\x0a\x02\x08\x01");

        for (cid, data) in [
            (empty, &b""[..]),
            (hello, b"hello, identity"),
            (node, b"\x0a\x02\x08\x01"),
        ] {
            let block = store
                .get(&cid)
                .unwrap()
                .expect("an identity block is there");
            assert_eq!(block.cid(), &cid);
            assert_eq!(block.data(), data);
            assert_eq!(
                store.get_block(&cid).unwrap().unwrap().data(),
                data,
                "as the block provider reads it"
            );
        }
        assert_eq!(
            store.get_range(&hello, 7, 14).unwrap().unwrap(),
            b"identity"
        );
        assert_eq!(store.get_range(&empty, 0, 0).unwrap().unwrap(), b"");
        assert!(store.hot.lock().entries.is_empty());

        store.put_block(&hello, b"hello, identity").unwrap();
        store
            .import_car(&encode_car_v1(&[CarBlock {
                cid: node,
                data: b"\x0a\x02\x08\x01".to_vec(),
            }]))
            .unwrap();
        assert_eq!(store.block_count().unwrap(), 0);
        assert_eq!(store.total_bytes().unwrap(), 0);
        assert!(store.hot.lock().entries.is_empty());
        assert!(matches!(
            store.put_block(&hello, b"not these bytes"),
            Err(StoreError::Core(CoreError::HashMismatch { .. }))
        ));
    }

    #[test]
    fn hot_cache_range_hit_returns_requested_bytes() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"0123456789";
        let cid = cid_from_data(CODEC_RAW, data);
        store.put_block(&cid, data).unwrap();
        set_block_last_accessed_at(&store, &cid, 1);

        assert_eq!(store.get_range(&cid, 2, 5).unwrap().unwrap(), b"2345");
        assert_eq!(block_last_accessed_at(&store, &cid), 1);
    }

    #[test]
    fn cold_range_read_populates_verified_hot_cache() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"cold range block";
        let cid = cid_from_data(CODEC_RAW, data);
        store.put_block(&cid, data).unwrap();
        store.hot.lock().clear();

        assert_eq!(store.get_range(&cid, 5, 9).unwrap().unwrap(), b"range");

        assert!(store.hot.lock().entries.contains_key(&block_key(&cid)));
    }

    #[test]
    fn dag_pb_blocks_are_addressable_by_cidv0_and_cidv1() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"dag-pb alias block";
        let cidv1 = cid_from_data(CODEC_DAG_PB, data);
        let cidv0 = Cid::new_v0(*cidv1.hash()).unwrap();

        store.put_block(&cidv0, data).unwrap();

        assert_eq!(store.get(&cidv0).unwrap().unwrap().data(), data);
        let block = store.get(&cidv1).unwrap().unwrap();
        assert_eq!(block.cid(), &cidv1);
        assert_eq!(block.data(), data);
        assert_eq!(store.block_count().unwrap(), 1);
    }

    #[test]
    fn cidv0_cidv1_aliases_share_retention_state() {
        let store = SqliteBlockStore::in_memory(20).unwrap();
        let first = vec![1u8; 16];
        let second = vec![2u8; 16];
        let first_cidv1 = cid_from_data(CODEC_DAG_PB, &first);
        let first_cidv0 = Cid::new_v0(*first_cidv1.hash()).unwrap();
        let second_cid = cid_from_data(CODEC_RAW, &second);

        store.put_block(&first_cidv0, &first).unwrap();
        store.retain_block(&first_cidv1).unwrap();
        store.put_block(&second_cid, &second).unwrap();

        assert_eq!(store.get(&first_cidv0).unwrap().unwrap().data(), first);
        assert!(store.get(&second_cid).unwrap().is_none());

        store.release_block(&first_cidv1);
        store.put_block(&second_cid, &second).unwrap();

        assert!(store.get(&first_cidv0).unwrap().is_none());
        assert_eq!(store.get(&second_cid).unwrap().unwrap().data(), second);
    }

    #[test]
    fn evicts_lru_blocks_when_over_budget() {
        let store = SqliteBlockStore::in_memory(20).unwrap();
        let first = vec![1u8; 16];
        let second = vec![2u8; 16];
        let first_cid = cid_from_data(CODEC_RAW, &first);
        let second_cid = cid_from_data(CODEC_RAW, &second);
        store.put_block(&first_cid, &first).unwrap();
        store.put_block(&second_cid, &second).unwrap();

        assert!(store.total_bytes().unwrap() <= 20);
        assert_eq!(store.get(&second_cid).unwrap().unwrap().data(), second);
    }

    #[test]
    fn clear_removes_hot_cache_entries() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"hot cache clear";
        let cid = cid_from_data(CODEC_RAW, data);
        store.put_block(&cid, data).unwrap();
        store
            .put_name_record(
                "example.test",
                "/ipfs/bafkqaddwgevxmmraojswg33smq",
                Duration::from_secs(60),
            )
            .unwrap();
        assert_eq!(store.get(&cid).unwrap().unwrap().data(), data);
        assert!(store.get_name_record("example.test").unwrap().is_some());

        store.clear().unwrap();

        assert!(store.get(&cid).unwrap().is_none());
        assert!(store.get_name_record("example.test").unwrap().is_none());
    }

    #[test]
    fn hot_cache_hit_skips_redundant_sqlite_touch() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"hot cache touch skip";
        let cid = cid_from_data(CODEC_RAW, data);
        store.put_block(&cid, data).unwrap();
        set_block_last_accessed_at(&store, &cid, 1);

        assert_eq!(store.get(&cid).unwrap().unwrap().data(), data);

        assert_eq!(block_last_accessed_at(&store, &cid), 1);
    }

    #[test]
    fn hot_cache_hit_periodically_refreshes_sqlite_touch() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"hot cache touch refresh";
        let cid = cid_from_data(CODEC_RAW, data);
        store.put_block(&cid, data).unwrap();
        set_block_last_accessed_at(&store, &cid, 1);
        store
            .hot
            .lock()
            .entries
            .get_mut(&block_key(&cid))
            .unwrap()
            .last_persistent_touch = 0;

        assert_eq!(store.get(&cid).unwrap().unwrap().data(), data);

        assert!(block_last_accessed_at(&store, &cid) > 1);
    }

    /// A hot-cache hit whose persistent touch is due lets the hot cache go
    /// before it takes the connection, so it can't deadlock with eviction,
    /// which takes the connection, the retained set, then the hot cache.
    /// The schedule, for `get` and `get_range`:
    /// - eviction holds the connection and waits for the retained set;
    /// - the read hits the hot cache and waits for the connection, to touch;
    /// - the retained set is let go.
    ///
    /// When the read held the hot cache while it waited, eviction then
    /// waited for the hot cache, and neither finished.
    #[test]
    fn a_hot_hit_that_touches_never_deadlocks_with_eviction() {
        for range in [false, true] {
            let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
            let data = b"a hot block, its touch due".to_vec();
            let cid = cid_from_data(CODEC_RAW, &data);
            store.put_block(&cid, &data).unwrap();
            store
                .hot
                .lock()
                .entries
                .get_mut(&block_key(&cid))
                .unwrap()
                .last_persistent_touch = 0;

            let retained = store.retained.lock();
            let trim = {
                let store = store.clone();
                std::thread::spawn(move || store.trim_blocks_to(0))
            };
            // Eviction has the connection: it waits for the retained set.
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while store.conn.try_lock().is_some() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the trim never took the connection"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
            let read = {
                let store = store.clone();
                std::thread::spawn(move || {
                    if range {
                        store.get_range(&cid, 0, 4).map(|bytes| bytes.is_some())
                    } else {
                        store.get(&cid).map(|block| block.is_some())
                    }
                })
            };
            // The read has hit the hot cache and waits for the connection.
            std::thread::sleep(Duration::from_millis(100));
            drop(retained);

            let (done, finished) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let _ = done.send((trim.join(), read.join()));
            });
            let (trimmed, read) = finished
                .recv_timeout(Duration::from_secs(10))
                .unwrap_or_else(|_| panic!("range {range}: the trim and the read deadlocked"));
            trimmed.unwrap().unwrap();
            assert!(read.unwrap().unwrap(), "range {range}: the hit is answered");
            assert_eq!(store.block_count().unwrap(), 0);
        }
    }

    #[test]
    fn trim_removes_hot_cache_entries() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"hot cache trim";
        let cid = cid_from_data(CODEC_RAW, data);
        store.put_block(&cid, data).unwrap();
        assert_eq!(store.get(&cid).unwrap().unwrap().data(), data);

        store.trim_blocks_to(0).unwrap();

        assert_eq!(store.block_count().unwrap(), 0);
        assert!(store.get(&cid).unwrap().is_none());
    }

    #[test]
    fn trims_blocks_to_requested_budget() {
        let store = SqliteBlockStore::in_memory(1024).unwrap();
        let first = vec![1u8; 16];
        let second = vec![2u8; 16];
        let first_cid = cid_from_data(CODEC_RAW, &first);
        let second_cid = cid_from_data(CODEC_RAW, &second);
        store.put_block(&first_cid, &first).unwrap();
        store.put_block(&second_cid, &second).unwrap();

        store.trim_blocks_to(20).unwrap();

        assert!(store.total_bytes().unwrap() <= 20);
        assert_eq!(store.block_count().unwrap(), 1);
    }

    #[test]
    fn retained_blocks_are_not_evicted_until_released() {
        let store = SqliteBlockStore::in_memory(20).unwrap();
        let first = vec![1u8; 16];
        let second = vec![2u8; 16];
        let third = vec![3u8; 16];
        let first_cid = cid_from_data(CODEC_RAW, &first);
        let second_cid = cid_from_data(CODEC_RAW, &second);
        let third_cid = cid_from_data(CODEC_RAW, &third);

        store.put_block(&first_cid, &first).unwrap();
        store.retain_block(&first_cid).unwrap();
        store.put_block(&second_cid, &second).unwrap();

        assert_eq!(store.get(&first_cid).unwrap().unwrap().data(), first);
        assert!(store.get(&second_cid).unwrap().is_none());

        store.release_block(&first_cid);
        store.put_block(&third_cid, &third).unwrap();

        assert!(store.get(&first_cid).unwrap().is_none());
        assert_eq!(store.get(&third_cid).unwrap().unwrap().data(), third);
    }

    /// Rows straight into `blocks`, in this order, each 16 bytes with
    /// these timestamps: `(last_accessed_at, inserted_at)`.
    fn insert_blocks_at(store: &SqliteBlockStore, rows: &[(u8, i64, i64)]) -> Vec<Cid> {
        let conn = store.conn.lock();
        rows.iter()
            .map(|&(byte, last_accessed_at, inserted_at)| {
                let data = vec![byte; 16];
                let cid = cid_from_data(CODEC_RAW, &data);
                conn.execute(
                    "INSERT INTO blocks(cid, codec, size, data, inserted_at, last_accessed_at) \
                     VALUES (?1, ?2, 16, ?3, ?4, ?5)",
                    params![
                        block_key(&cid),
                        CODEC_RAW as i64,
                        data,
                        inserted_at,
                        last_accessed_at
                    ],
                )
                .unwrap();
                cid
            })
            .collect()
    }

    /// Eviction takes the oldest by last access, then by insertion, then
    /// the first stored, whatever their CIDs, and passes over retained
    /// blocks: here every block shares one second of last access but two,
    /// and four share their insertion second too.
    #[test]
    fn eviction_with_tied_timestamps_takes_the_first_stored() {
        let store = SqliteBlockStore::in_memory(1 << 20).unwrap();
        // Bytes chosen so the CIDs' order isn't the order stored in.
        let cids = insert_blocks_at(
            &store,
            &[
                (9, 100, 50), // 0: tied with 1, 2 and 3; first stored
                (3, 100, 50), // 1
                (7, 100, 50), // 2
                (1, 100, 50), // 3
                (5, 100, 40), // 4: inserted earlier: the oldest of all
                (8, 200, 10), // 5: touched later: the newest, though first inserted
                (2, 100, 60), // 6: inserted later than 0..3
            ],
        );
        assert_eq!(store.total_bytes().unwrap(), 7 * 16);
        store.retain_block(&cids[1]).unwrap();
        // Read straight from the table: a get would touch the block.
        let kept = |store: &SqliteBlockStore| -> Vec<usize> {
            let conn = store.conn.lock();
            (0..cids.len())
                .filter(|&i| {
                    conn.prepare("SELECT 1 FROM blocks WHERE cid = ?1")
                        .unwrap()
                        .exists(params![block_key(&cids[i])])
                        .unwrap()
                })
                .collect()
        };
        // Three evicted: 4, then 0, then 2 (1 is retained).
        store.trim_blocks_to(4 * 16).unwrap();
        assert_eq!(kept(&store), [1, 3, 5, 6]);
        // Two more: 3 (the last of the tie), then 6.
        store.trim_blocks_to(2 * 16).unwrap();
        assert_eq!(kept(&store), [1, 5]);
        // The retained block stays; 5 goes.
        store.trim_blocks_to(0).unwrap();
        assert_eq!(kept(&store), [1]);
        assert_eq!(store.total_bytes().unwrap(), 16);
    }

    /// Eviction holds one batch at a time, however many blocks it evicts:
    /// trimming 50,000 one-byte blocks peaks at no more heap than trimming
    /// 5,000, and at a few KiB. (Holding every evicted CID, it grew with
    /// the count: about 3 MB at 50,000.)
    #[test]
    fn eviction_holds_one_batch_whatever_it_evicts() {
        let peak_for = |blocks: usize| -> isize {
            let store = SqliteBlockStore::in_memory(1 << 30).unwrap();
            {
                let mut conn = store.conn.lock();
                let tx = conn.transaction().unwrap();
                {
                    let mut insert = tx
                        .prepare(
                            "INSERT INTO blocks(cid, codec, size, data, inserted_at, last_accessed_at) \
                             VALUES (?1, ?2, 1, ?3, 1, 1)",
                        )
                        .unwrap();
                    for i in 0..blocks {
                        let data = (i as u64).to_le_bytes();
                        let cid = cid_from_data(CODEC_RAW, &data);
                        insert
                            .execute(params![block_key(&cid), CODEC_RAW as i64, &data[..]])
                            .unwrap();
                    }
                }
                tx.commit().unwrap();
            }
            let origin = heap::live();
            store.trim_blocks_to(0).unwrap();
            let peak = heap::peak() - origin;
            assert_eq!(store.block_count().unwrap(), 0);
            peak
        };
        let few = peak_for(5_000);
        let many = peak_for(50_000);
        assert!(
            many < 32 * 1024,
            "{many} bytes at the peak, trimming 50,000 blocks"
        );
        assert!(
            many <= few + 1024,
            "{few} bytes at the peak for 5,000 blocks, {many} for 50,000"
        );
    }

    /// A block retained while a trim waits for the connection is kept: the
    /// retained check and the deletes come after the wait, under the
    /// retained set's lock. (With the retained set read before the wait,
    /// the second block was deleted.)
    #[test]
    fn a_block_retained_while_a_trim_waits_is_kept() {
        let store = SqliteBlockStore::in_memory(1 << 20).unwrap();
        let cids = insert_blocks_at(&store, &[(1, 100, 1), (2, 200, 1)]);
        let held = store.conn.lock();
        let trimming = {
            let store = store.clone();
            std::thread::spawn(move || store.trim_blocks_to(0))
        };
        std::thread::sleep(Duration::from_millis(100));
        store.retain_block(&cids[1]).unwrap();
        drop(held);
        trimming.join().unwrap().unwrap();
        let conn = store.conn.lock();
        let present = |cid: &Cid| {
            conn.prepare("SELECT 1 FROM blocks WHERE cid = ?1")
                .unwrap()
                .exists(params![block_key(cid)])
                .unwrap()
        };
        assert!(!present(&cids[0]), "the unretained block is evicted");
        assert!(
            present(&cids[1]),
            "the block retained during the wait is kept"
        );
    }

    /// The total the triggers keep is the blocks' sum after every kind of
    /// write: puts, a put of a stored block with other bytes, touches,
    /// eviction, and clear.
    #[test]
    fn the_kept_total_is_the_blocks_sum() {
        let store = SqliteBlockStore::in_memory(64).unwrap();
        let sum = |store: &SqliteBlockStore| -> u64 {
            store
                .conn
                .lock()
                .query_row("SELECT COALESCE(SUM(size), 0) FROM blocks", [], |row| {
                    row.get::<_, i64>(0)
                })
                .unwrap() as u64
        };
        let mut cids = Vec::new();
        for byte in 0..6u8 {
            let data = vec![byte; 10 + byte as usize];
            let cid = cid_from_data(CODEC_RAW, &data);
            store.put_block(&cid, &data).unwrap();
            cids.push(cid);
            assert_eq!(store.total_bytes().unwrap(), sum(&store));
        }
        assert!(store.total_bytes().unwrap() <= 64);
        // The same block again, and a row updated in place with a new size.
        let data = vec![5u8; 15];
        store.put_block(&cids[5], &data).unwrap();
        store
            .conn
            .lock()
            .execute(
                "UPDATE blocks SET size = size + 3 WHERE cid = ?1",
                params![block_key(&cids[5])],
            )
            .unwrap();
        assert_eq!(store.total_bytes().unwrap(), sum(&store));
        store.touch_at(&cids[5], now_secs() + 10).unwrap();
        assert_eq!(store.total_bytes().unwrap(), sum(&store));
        store.trim_blocks_to(0).unwrap();
        assert_eq!((store.total_bytes().unwrap(), sum(&store)), (0, 0));
        store.put_block(&cids[0], &[0u8; 10]).unwrap();
        store.clear().unwrap();
        assert_eq!((store.total_bytes().unwrap(), sum(&store)), (0, 0));
    }

    /// The eviction scan reads its order off the index, with no sort: on a
    /// fresh store, and on one made before the index, whose single-column
    /// index is dropped and whose total is counted once when it opens.
    #[test]
    fn the_eviction_scan_sorts_nothing_and_old_stores_migrate() {
        // A seek into the index after the last batch's key, then its order:
        // no temporary B-tree.
        const EVICTION_PLAN: [&str; 1] =
            ["SEARCH blocks USING INDEX blocks_eviction ((last_accessed_at,inserted_at)>(?,?))"];
        let plan = |store: &SqliteBlockStore| -> Vec<String> {
            let conn = store.conn.lock();
            let mut plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {EVICTION_BATCH_QUERY}"))
                .unwrap();
            let mut rows = plan
                .query(params![i64::MIN, i64::MIN, i64::MIN, EVICTION_BATCH as i64])
                .unwrap();
            let mut steps = Vec::new();
            while let Some(row) = rows.next().unwrap() {
                steps.push(row.get::<_, String>(3).unwrap());
            }
            steps
        };
        let indexes = |store: &SqliteBlockStore| -> Vec<String> {
            let conn = store.conn.lock();
            let mut names = conn
                .prepare(
                    "SELECT name FROM sqlite_master WHERE type = 'index' \
                     AND tbl_name = 'blocks' AND sql IS NOT NULL ORDER BY name",
                )
                .unwrap();
            let mut rows = names.query([]).unwrap();
            let mut found = Vec::new();
            while let Some(row) = rows.next().unwrap() {
                found.push(row.get::<_, String>(0).unwrap());
            }
            found
        };
        let fresh = SqliteBlockStore::in_memory(1 << 20).unwrap();
        assert_eq!(plan(&fresh), EVICTION_PLAN);
        assert_eq!(indexes(&fresh), ["blocks_eviction"]);

        // A store as the code before #83 made it: the single-column index,
        // no total table, and blocks already in it.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.sqlite");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                r#"
                CREATE TABLE blocks (
                    cid BLOB PRIMARY KEY NOT NULL,
                    codec INTEGER NOT NULL,
                    size INTEGER NOT NULL,
                    data BLOB NOT NULL,
                    inserted_at INTEGER NOT NULL,
                    last_accessed_at INTEGER NOT NULL
                );
                CREATE INDEX blocks_last_accessed ON blocks(last_accessed_at);
                "#,
            )
            .unwrap();
            for byte in 0..3u8 {
                let data = vec![byte; 100];
                let cid = cid_from_data(CODEC_RAW, &data);
                conn.execute(
                    "INSERT INTO blocks(cid, codec, size, data, inserted_at, last_accessed_at) \
                     VALUES (?1, ?2, 100, ?3, 1, 1)",
                    params![block_key(&cid), CODEC_RAW as i64, data],
                )
                .unwrap();
            }
        }
        let old = SqliteBlockStore::open(&path, 1 << 20).unwrap();
        assert_eq!(indexes(&old), ["blocks_eviction"]);
        assert_eq!(plan(&old), EVICTION_PLAN);
        assert_eq!(old.total_bytes().unwrap(), 300);
        drop(old);
        // Opened again, the total isn't counted twice.
        let again = SqliteBlockStore::open(&path, 1 << 20).unwrap();
        assert_eq!(again.total_bytes().unwrap(), 300);
        again.trim_blocks_to(150).unwrap();
        assert_eq!(again.total_bytes().unwrap(), 100);
    }

    #[test]
    fn trim_skips_retained_blocks() {
        let store = SqliteBlockStore::in_memory(1024).unwrap();
        let first = vec![1u8; 16];
        let second = vec![2u8; 16];
        let first_cid = cid_from_data(CODEC_RAW, &first);
        let second_cid = cid_from_data(CODEC_RAW, &second);
        store.put_block(&first_cid, &first).unwrap();
        store.put_block(&second_cid, &second).unwrap();
        store.retain_block(&first_cid).unwrap();

        store.trim_blocks_to(0).unwrap();

        assert_eq!(store.get(&first_cid).unwrap().unwrap().data(), first);
        assert!(store.get(&second_cid).unwrap().is_none());

        store.release_block(&first_cid);
        store.trim_blocks_to(0).unwrap();

        assert_eq!(store.block_count().unwrap(), 0);
    }

    fn set_block_last_accessed_at(store: &SqliteBlockStore, cid: &Cid, value: i64) {
        store
            .conn
            .lock()
            .execute(
                "UPDATE blocks SET last_accessed_at = ?1 WHERE cid = ?2",
                params![value, block_key(cid)],
            )
            .unwrap();
    }

    fn block_last_accessed_at(store: &SqliteBlockStore, cid: &Cid) -> i64 {
        store
            .conn
            .lock()
            .query_row(
                "SELECT last_accessed_at FROM blocks WHERE cid = ?1",
                params![block_key(cid)],
                |row| row.get(0),
            )
            .unwrap()
    }

    #[test]
    fn caches_name_records_with_ttl() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();

        store
            .put_name_record(
                "example.test",
                "/ipfs/bafkqaddwgevxmmraojswg33smq",
                Duration::from_secs(60),
            )
            .unwrap();

        assert_eq!(
            store.get_name_record("example.test").unwrap().as_deref(),
            Some("/ipfs/bafkqaddwgevxmmraojswg33smq")
        );
        assert!(store.get_name_record("missing.test").unwrap().is_none());
    }

    /// An EOL `offset` seconds from now.
    fn eol_in(offset: i64) -> IpnsEol {
        let now = IpnsEol::now();
        IpnsEol {
            secs: now.secs + offset,
            nanos: now.nanos,
        }
    }

    fn ipns_record(sequence: u64, eol: IpnsEol) -> StoredIpnsRecord {
        StoredIpnsRecord {
            value: format!("/ipfs/bafkq{sequence}"),
            sequence,
            validity: "2126-01-01T00:00:00Z".into(),
            ttl: u64::MAX,
            eol,
            cached_until: 0,
        }
    }

    #[test]
    fn installs_the_newer_ipns_record_and_answers_with_the_winner() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let later = eol_in(3600);
        assert_eq!(store.get_ipns_record("k51name").unwrap(), None);
        // Sequences and TTLs past i64 round-trip, and compare as numbers.
        let top = ipns_record(u64::MAX, later);
        assert_eq!(store.install_ipns_record("k51name", &top).unwrap(), top);
        assert_eq!(store.get_ipns_record("k51name").unwrap(), Some(top.clone()));
        let nine = ipns_record(9, later);
        assert_eq!(store.install_ipns_record("k51other", &nine).unwrap(), nine);
        // An older record loses, and the winner comes back.
        for older in [ipns_record(3, later), ipns_record(8, eol_in(7200))] {
            assert_eq!(store.install_ipns_record("k51other", &older).unwrap(), nine);
        }
        let a_nanosecond_sooner = IpnsEol {
            secs: later.secs - i64::from(later.nanos == 0),
            nanos: later.nanos.checked_sub(1).unwrap_or(999_999_999),
        };
        assert_eq!(
            store
                .install_ipns_record("k51other", &ipns_record(9, a_nanosecond_sooner))
                .unwrap(),
            nine
        );
        // The same sequence with a later validity wins, and so does a higher
        // sequence with an earlier one; the same record refreshes.
        let nine_later = ipns_record(9, eol_in(3601));
        assert_eq!(
            store.install_ipns_record("k51other", &nine_later).unwrap(),
            nine_later
        );
        let ten = ipns_record(10, eol_in(1800));
        assert_eq!(store.install_ipns_record("k51other", &ten).unwrap(), ten);
        let refreshed = StoredIpnsRecord {
            cached_until: 42,
            ..ten.clone()
        };
        assert_eq!(
            store.install_ipns_record("k51other", &refreshed).unwrap(),
            refreshed
        );
        // A record past its validity is neither installed nor answered, and a
        // kept one past its validity loses to any record.
        let expired = ipns_record(1, IpnsEol::now());
        assert_eq!(
            store.install_ipns_record("k51expired", &expired).unwrap(),
            expired
        );
        assert_eq!(store.get_ipns_record("k51expired").unwrap(), None);
        store
            .conn
            .lock()
            .execute(
                "UPDATE ipns_records SET eol_secs = 1 WHERE name = 'k51name'",
                [],
            )
            .unwrap();
        assert_eq!(store.get_ipns_record("k51name").unwrap(), None);
        let one = ipns_record(1, later);
        assert_eq!(store.install_ipns_record("k51name", &one).unwrap(), one);
        // At most MAX_IPNS_RECORDS names, the oldest updates dropped.
        for index in 0..(MAX_IPNS_RECORDS + 2) {
            store
                .install_ipns_record(&format!("k51-{index:03}"), &ipns_record(1, later))
                .unwrap();
        }
        let count: i64 = store
            .conn
            .lock()
            .query_row("SELECT COUNT(*) FROM ipns_records", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, MAX_IPNS_RECORDS);
    }

    /// Review of #66, round 2: an EOL saturated to i64 nanoseconds made
    /// every one after 2262 equal, so the last to arrive won. Pairs across
    /// that limit, and at RFC 3339's end, keep their order both ways round.
    #[test]
    fn far_future_validities_keep_their_order() {
        let eol = |secs: i64, nanos: u32| IpnsEol { secs, nanos };
        // i64::MAX nanoseconds: 2262-04-11T23:47:16.854775807Z.
        let limit = eol(9_223_372_036, 854_775_807);
        for (older, newer) in [
            // 2300 and 2400.
            (eol(10_413_792_000, 0), eol(13_569_465_600, 0)),
            (limit, eol(9_223_372_036, 854_775_808)),
            (eol(9_223_372_036, 854_775_806), limit),
            (limit, eol(9_223_372_037, 0)),
            // 9999-12-31T23:59:59.999999998Z and .999999999Z.
            (
                eol(253_402_300_799, 999_999_998),
                eol(253_402_300_799, 999_999_999),
            ),
            (eol(253_402_300_798, 999_999_999), eol(253_402_300_799, 0)),
        ] {
            let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
            let (older, newer) = (ipns_record(1, older), ipns_record(1, newer));
            assert!(newer.is_newer_than(&older) && !older.is_newer_than(&newer));
            assert_eq!(store.install_ipns_record("k51a", &newer).unwrap(), newer);
            assert_eq!(store.install_ipns_record("k51a", &older).unwrap(), newer);
            assert_eq!(store.install_ipns_record("k51b", &older).unwrap(), older);
            assert_eq!(store.install_ipns_record("k51b", &newer).unwrap(), newer);
            assert_eq!(store.get_ipns_record("k51a").unwrap(), Some(newer.clone()));
            assert_eq!(store.get_ipns_record("k51b").unwrap(), Some(newer));
        }
    }

    /// A table from before EOLs were exact (an unreleased build's) is
    /// dropped and made again when the store opens.
    #[test]
    fn an_older_ipns_records_table_is_dropped_on_open() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.sqlite");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE ipns_records (name TEXT PRIMARY KEY NOT NULL, value TEXT NOT NULL, sequence BLOB NOT NULL, validity TEXT NOT NULL, ttl BLOB NOT NULL, eol INTEGER NOT NULL, cached_until INTEGER NOT NULL, updated_at INTEGER NOT NULL);
                 INSERT INTO ipns_records VALUES ('k51name', '/ipfs/old', x'0000000000000009', '2126-01-01T00:00:00Z', x'0000000000000000', 9223372036854775807, 0, 0);",
            )
            .unwrap();
        }
        let store = SqliteBlockStore::open(&path, 1024 * 1024).unwrap();
        assert_eq!(store.get_ipns_record("k51name").unwrap(), None);
        let one = ipns_record(1, eol_in(3600));
        assert_eq!(store.install_ipns_record("k51name", &one).unwrap(), one);
        drop(store);
        // Opened again, the exact table stays.
        let store = SqliteBlockStore::open(&path, 1024 * 1024).unwrap();
        assert_eq!(store.get_ipns_record("k51name").unwrap(), Some(one));
    }

    /// Review of #66: two lookups read the kept record (none) before either
    /// installs; the older one installs last, and still loses.
    #[test]
    fn racing_installs_keep_the_newer_record() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let later = eol_in(3600);
        assert_eq!(store.get_ipns_record("k51name").unwrap(), None); // the sequence-3 lookup
        assert_eq!(store.get_ipns_record("k51name").unwrap(), None); // the sequence-9 lookup
        let nine = ipns_record(9, later);
        assert_eq!(store.install_ipns_record("k51name", &nine).unwrap(), nine);
        assert_eq!(
            store
                .install_ipns_record("k51name", &ipns_record(3, later))
                .unwrap(),
            nine
        );
        assert_eq!(
            store.get_ipns_record("k51name").unwrap().unwrap().sequence,
            9
        );
        // Threads racing on one store: the newest always stays.
        let threads = (1..=16u64)
            .map(|sequence| {
                let store = store.clone();
                std::thread::spawn(move || {
                    store
                        .install_ipns_record("k51race", &ipns_record(sequence, later))
                        .unwrap()
                })
            })
            .collect::<Vec<_>>();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(
            store.get_ipns_record("k51race").unwrap().unwrap().sequence,
            16
        );
    }

    #[test]
    fn skips_zero_ttl_name_records() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();

        store
            .put_name_record("example.test", "/ipfs/bafyroot", Duration::ZERO)
            .unwrap();

        assert!(store.get_name_record("example.test").unwrap().is_none());
    }

    #[test]
    fn bounds_name_cache_records() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();

        for index in 0..(MAX_NAME_CACHE_RECORDS + 2) {
            store
                .put_name_record(
                    &format!("name-{index:03}.test"),
                    "/ipfs/bafyroot",
                    Duration::from_secs(60),
                )
                .unwrap();
        }

        let count = store
            .conn
            .lock()
            .query_row("SELECT COUNT(*) FROM name_cache", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap();
        assert_eq!(count, MAX_NAME_CACHE_RECORDS);
    }

    #[test]
    fn exports_cache_as_importable_car() {
        let source = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"car export block";
        let cid = cid_from_data(CODEC_RAW, data);
        source.put_block(&cid, data).unwrap();

        let car = source.export_car().unwrap();
        let target = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let imported = target.import_car(&car).unwrap();

        assert_eq!(imported, vec![cid]);
        assert_eq!(target.get(&cid).unwrap().unwrap().data(), data);
    }

    #[test]
    fn caches_provider_records_until_ttl_expires() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let cid = cid_from_data(CODEC_RAW, b"provider cache key");
        let providers = vec![CachedProviderRecord {
            id: Some("peer".to_string()),
            addrs: vec!["/ip4/127.0.0.1/tcp/4001".to_string()],
        }];

        store
            .put_provider_records(&cid, &providers, Duration::from_secs(60))
            .unwrap();
        assert_eq!(store.get_provider_records(&cid).unwrap(), Some(providers));

        store
            .put_provider_records(
                &cid,
                &[CachedProviderRecord {
                    id: None,
                    addrs: vec![],
                }],
                Duration::ZERO,
            )
            .unwrap();
        assert_eq!(store.get_provider_records(&cid).unwrap(), None);
    }

    #[test]
    fn caches_empty_provider_records_until_ttl_expires() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let cid = cid_from_data(CODEC_RAW, b"empty provider cache key");

        store
            .put_provider_records(&cid, &[], Duration::from_secs(60))
            .unwrap();
        assert_eq!(store.get_provider_records(&cid).unwrap(), Some(Vec::new()));

        store
            .put_provider_records(&cid, &[], Duration::ZERO)
            .unwrap();
        assert_eq!(store.get_provider_records(&cid).unwrap(), None);
    }

    #[test]
    fn provider_cache_key_is_cid_representation_independent() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let cidv1 = cid_from_data(freedom_ipfs_core::CODEC_DAG_PB, b"provider multihash key");
        let cidv0 = Cid::new_v0(*cidv1.hash()).unwrap();
        let providers = vec![CachedProviderRecord {
            id: Some("peer".to_string()),
            addrs: vec!["/ip4/127.0.0.1/tcp/4001".to_string()],
        }];

        store
            .put_provider_records(&cidv1, &providers, Duration::from_secs(60))
            .unwrap();

        assert_eq!(store.get_provider_records(&cidv0).unwrap(), Some(providers));
    }

    #[test]
    fn tracks_bad_providers_until_ttl_expires() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        store
            .mark_bad_provider("peer", "timeout", Duration::from_secs(60))
            .unwrap();
        assert!(store.is_bad_provider("peer").unwrap());

        store
            .mark_bad_provider("peer", "timeout", Duration::ZERO)
            .unwrap();
        assert!(!store.is_bad_provider("peer").unwrap());
    }

    #[test]
    fn clears_provider_metadata_without_removing_blocks() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let cid = cid_from_data(CODEC_RAW, b"provider metadata");
        store.put_block(&cid, b"provider metadata").unwrap();
        store
            .put_provider_records(
                &cid,
                &[CachedProviderRecord {
                    id: Some("peer".to_string()),
                    addrs: vec!["/ip4/127.0.0.1/tcp/4001".to_string()],
                }],
                Duration::from_secs(60),
            )
            .unwrap();
        store
            .mark_bad_provider("peer", "timeout", Duration::from_secs(60))
            .unwrap();

        store.clear_provider_metadata().unwrap();

        assert!(store.get(&cid).unwrap().is_some());
        assert_eq!(store.get_provider_records(&cid).unwrap(), None);
        assert!(!store.is_bad_provider("peer").unwrap());
    }

    /// Counts each thread's live heap bytes, and their peak, so a test can
    /// see what a cache holds on the heap; and can watch one allocation
    /// being freed, to see what was still allocated, and reserved, then.
    mod heap {
        use freedom_ipfs_core::MemoryBudget;
        use std::alloc::{GlobalAlloc, Layout, System};
        use std::cell::Cell;

        thread_local! {
            static LIVE: Cell<isize> = const { Cell::new(0) };
            static PEAK: Cell<isize> = const { Cell::new(0) };
            /// An address inside the allocation watched on this thread.
            static WATCHED: Cell<usize> = const { Cell::new(0) };
            /// The budget to read when it is freed.
            static WATCHED_BUDGET: Cell<*const MemoryBudget> =
                const { Cell::new(std::ptr::null()) };
            /// The live bytes, and the budget's use, just before it was freed.
            static AT_FREE: Cell<Option<(isize, usize)>> = const { Cell::new(None) };
        }

        struct Counting;

        fn add(bytes: isize) {
            let _ = LIVE.try_with(|live| {
                let now = live.get() + bytes;
                live.set(now);
                let _ = PEAK.try_with(|peak| peak.set(peak.get().max(now)));
            });
        }

        /// Before `ptr`'s allocation of `size` bytes is freed: whether it is
        /// the one watched.
        fn freeing(ptr: *mut u8, size: usize) {
            let _ = WATCHED.try_with(|watched| {
                let address = watched.get();
                let start = ptr as usize;
                if address == 0 || address < start || address >= start + size.max(1) {
                    return;
                }
                watched.set(0);
                let budget = WATCHED_BUDGET.with(Cell::get);
                // SAFETY: `watch_free`'s caller keeps the budget alive until
                // it reads the result, which ends the watch.
                let used = (!budget.is_null()).then(|| unsafe { &*budget }.used());
                AT_FREE.with(|at| at.set(Some((LIVE.with(Cell::get), used.unwrap_or(0)))));
            });
        }

        // SAFETY: every call is passed on to the system allocator as is.
        unsafe impl GlobalAlloc for Counting {
            unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
                let ptr = unsafe { System.alloc(layout) };
                if !ptr.is_null() {
                    add(layout.size() as isize);
                }
                ptr
            }

            unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
                let ptr = unsafe { System.alloc_zeroed(layout) };
                if !ptr.is_null() {
                    add(layout.size() as isize);
                }
                ptr
            }

            unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
                freeing(ptr, layout.size());
                unsafe { System.dealloc(ptr, layout) };
                add(-(layout.size() as isize));
            }

            unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
                let new = unsafe { System.realloc(ptr, layout, new_size) };
                if !new.is_null() {
                    add(new_size as isize - layout.size() as isize);
                }
                new
            }
        }

        #[global_allocator]
        static COUNTING: Counting = Counting;

        /// This thread's live heap bytes; the peak starts again from them.
        pub(super) fn live() -> isize {
            let live = LIVE.with(Cell::get);
            PEAK.with(|peak| peak.set(live));
            live
        }

        /// The most this thread held since [`live`] was last read.
        #[allow(dead_code)]
        pub(super) fn peak() -> isize {
            PEAK.with(Cell::get)
        }

        /// Watches, on this thread, the allocation that holds `address`:
        /// when it is freed, what was live and what `budget` had reserved.
        #[allow(dead_code)]
        pub(super) fn watch_free(address: *const u8, budget: &MemoryBudget) {
            AT_FREE.with(|at| at.set(None));
            WATCHED_BUDGET.with(|watched| watched.set(budget));
            WATCHED.with(|watched| watched.set(address as usize));
        }

        /// The live bytes, and the budget's use, just before the watched
        /// allocation was freed: `None` if it wasn't. Ends the watch.
        #[allow(dead_code)]
        pub(super) fn watched_free() -> Option<(isize, usize)> {
            WATCHED.with(|watched| watched.set(0));
            WATCHED_BUDGET.with(|watched| watched.set(std::ptr::null()));
            AT_FREE.with(Cell::take)
        }
    }

    #[test]
    fn hot_index_churn_counts_keys_by_capacity_and_takes_room_first() {
        const CAPACITY: usize = 32 * 1024;
        let inputs: Vec<_> = (0..2_000u64)
            .map(|n| {
                let data = vec![n as u8; 1 + n as usize % 301];
                let cid = cid_from_data(CODEC_RAW, &data);
                // Keys with far more capacity than length.
                let mut key = Vec::with_capacity(700 + n as usize % 23);
                key.extend(cid.to_bytes());
                (key, data)
            })
            .collect();
        let origin = heap::live();
        let mut cache = VerifiedHotCache::new(CAPACITY as u64);
        for (key, data) in &inputs {
            // The incoming key is the caller's until the cache takes it.
            let mut incoming = Vec::with_capacity(key.capacity());
            incoming.extend(key);
            let incoming_bytes = incoming.capacity();
            heap::live();
            cache.put_input(incoming, HotInput::Copy(data), 0);
            let peak = heap::peak() - origin;
            let live = heap::live() - origin;
            assert!(
                live as usize <= cache.pool.used(),
                "live {live}, counted {}",
                cache.pool.used()
            );
            assert!(
                peak as usize <= CAPACITY + incoming_bytes,
                "peaked at {peak}"
            );
            assert!(cache.pool.used() <= CAPACITY);
        }
        drop(cache);
        assert_eq!(heap::live(), origin);
    }

    #[test]
    fn a_closed_store_keeps_no_hot_cache_and_no_lease() {
        let budget = freedom_ipfs_core::MemoryBudget::new(1 << 20);
        let store = SqliteBlockStore::in_memory_with(StoreOptions {
            max_bytes: 1 << 20,
            hot_cache_bytes: Some(64 * 1024),
            ..StoreOptions::default()
        })
        .unwrap();
        let data = vec![5u8; 10_000];
        let cid = cid_from_data(CODEC_RAW, &data);
        store.put_block(&cid, &data).unwrap();
        let lease = Arc::new(
            budget
                .try_reserve(store.hot_cache_capacity() as usize)
                .unwrap(),
        );
        assert!(store.keep_hot_cache_lease(lease.clone()));
        drop(lease);
        let reader = store.get(&cid).unwrap().unwrap();
        assert!(store.close(Duration::from_secs(1)));
        // Nothing of a hot cache is left, and none is counted.
        assert_eq!((store.hot_cache_capacity(), store.hot_cache_used()), (0, 0));
        assert!(store.hot.lock().pool.capacity() == 0 && store.hot.lock().entries.is_empty());
        let late = Arc::new(budget.try_reserve(100).unwrap());
        assert!(
            !store.keep_hot_cache_lease(late),
            "a closed store keeps no lease"
        );
        // The old cache's block a reader holds keeps the old lease.
        assert_eq!(budget.used(), 64 * 1024);
        assert_eq!(reader.data(), &data[..]);
        drop(reader);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn a_hot_cache_lease_stays_until_its_heap_is_freed() {
        let budget = freedom_ipfs_core::MemoryBudget::new(64 * 1024);
        let fetches = freedom_ipfs_core::MemoryBudget::new(1 << 20);
        let origin = heap::live();
        let mut cache = VerifiedHotCache::new(64 * 1024);
        let lease = Arc::new(budget.try_reserve(64 * 1024).unwrap());
        assert!(cache.pool.keep_lease(lease.clone()));
        let lease_address = Arc::as_ptr(&lease) as *const u8;
        drop(lease);
        for n in 0..40u32 {
            let data = n.to_le_bytes().repeat(100);
            let key = block_key(&cid_from_data(CODEC_RAW, &data));
            if n % 2 == 0 {
                cache.put_input(key, HotInput::Copy(&data), 0);
            } else {
                // Still charged, so the charged set keeps a copy of its key.
                let fetched = charged_view(&fetches, &data, data.len());
                cache.put_input(key, HotInput::Shared(fetched), 0);
            }
        }
        assert!(!cache.charged.is_empty());
        heap::watch_free(lease_address, &budget);
        drop(cache);
        let (live, _) = heap::watched_free().expect("the lease was freed");
        // When its reservation goes, all that is left of the cache is its
        // pool's counter, freed in the same drop, and the lease itself.
        let left = (live - origin) as usize;
        let lease_bytes = std::mem::size_of::<Reservation>() + 2 * std::mem::size_of::<usize>();
        assert!(
            left <= FixedPool::HEAP_BYTES + lease_bytes,
            "{left} bytes still allocated when the reservation went"
        );
        assert_eq!((budget.used(), fetches.used()), (0, 0));
        assert_eq!(heap::live(), origin);
    }

    #[test]
    fn disabled_and_tiny_hot_caches_count_their_own_heap() {
        for capacity in [0, 1, 64, 256] {
            let origin = heap::live();
            let cache = Arc::new(Mutex::new(VerifiedHotCache::new(capacity)));
            let live = heap::live() - origin;
            let counted = cache.lock().pool.used();
            // It caches nothing, but counts, and reports as its fixed
            // capacity, the heap it keeps.
            assert!(
                live as usize <= counted,
                "capacity {capacity}: heap {live}, counted {counted}"
            );
            assert_eq!(
                cache.lock().pool.capacity(),
                hot_cache_fixed_bytes(capacity)
            );
            assert!(counted <= cache.lock().pool.capacity());
            let data = b"x";
            cache.lock().put_input(
                block_key(&cid_from_data(CODEC_RAW, data)),
                HotInput::Copy(data),
                0,
            );
            assert!(cache.lock().entries.is_empty(), "caches nothing");
            drop(cache);
            assert_eq!(heap::live(), origin);
        }
        let off = SqliteBlockStore::in_memory_with(StoreOptions {
            hot_cache_bytes: Some(0),
            ..StoreOptions::default()
        })
        .unwrap();
        assert_eq!(off.hot_cache_capacity(), HOT_CACHE_OWN_BYTES as u64);
    }

    #[test]
    fn options_tell_the_hot_caches_fixed_capacity_before_the_store_opens() {
        for options in [
            StoreOptions::default(),
            StoreOptions {
                max_bytes: 1,
                ..StoreOptions::default()
            },
            StoreOptions {
                max_bytes: 3 << 20,
                ..StoreOptions::default()
            },
            StoreOptions {
                max_bytes: 1 << 30,
                ..StoreOptions::default()
            },
            StoreOptions {
                max_bytes: 1,
                hot_cache_bytes: Some(4 << 20),
                ..StoreOptions::default()
            },
            StoreOptions {
                hot_cache_bytes: Some(0),
                ..StoreOptions::default()
            },
            StoreOptions {
                hot_cache_bytes: Some(1),
                ..StoreOptions::default()
            },
        ] {
            let store = SqliteBlockStore::in_memory_with(options).unwrap();
            assert_eq!(
                options.hot_cache_fixed_bytes(),
                store.hot_cache_capacity(),
                "{options:?}"
            );
        }
        // A tiny target still keeps the cache's own structures.
        let tiny = StoreOptions {
            max_bytes: 1,
            ..StoreOptions::default()
        };
        assert_eq!(tiny.hot_cache_fixed_bytes(), HOT_CACHE_OWN_BYTES as u64);
        assert!(tiny.hot_cache_fixed_bytes() > tiny.max_bytes);
    }

    #[test]
    fn thousands_of_tiny_blocks_keep_the_hot_cache_within_its_capacity() {
        const CAPACITY: usize = 512 * 1024;
        let budget = freedom_ipfs_core::MemoryBudget::new(1 << 20);
        let blocks: Vec<Vec<u8>> = (0..6_000u32)
            .map(|index| index.to_le_bytes().repeat(1 + index as usize % 16))
            .collect();
        let cids: Vec<Cid> = blocks
            .iter()
            .map(|data| cid_from_data(CODEC_RAW, data))
            .collect();
        // Fetches still holding the last of their blocks, so some entries
        // stay charged a while.
        let mut fetching = std::collections::VecDeque::with_capacity(64);
        let origin = heap::live();
        let mut cache = VerifiedHotCache::new(CAPACITY as u64);
        let mut most = 0;
        for (index, (data, cid)) in blocks.iter().zip(&cids).enumerate() {
            let key = block_key(cid);
            match index % 3 {
                // Copied in, as a plain put is.
                0 => cache.put_input(key, HotInput::Copy(data), 0),
                // Shared, as a cold read is.
                1 => cache.put_verified(key, ChargedBytes::from_vec(data.clone()), 0),
                // Shared with the fetch that charged it.
                _ => {
                    let fetched = charged_view(&budget, data, data.len());
                    cache.put_input(key, HotInput::Shared(fetched.clone()), 0);
                    if fetching.len() == 50 {
                        fetching.pop_front();
                    }
                    fetching.push_back(fetched);
                }
            }
            let held = heap::live() - origin;
            let peak = heap::peak() - origin;
            let counted = cache.pool.used();
            most = most.max(cache.entries.len());
            // The block just put went in, older ones making way for it.
            assert!(cache.entries.contains_key(&block_key(cid)));
            // What it counts stays within its capacity, and what it really
            // holds on the heap (with the fetches' blocks it still covers)
            // within what it counts, at every step.
            assert!(counted <= CAPACITY, "counts {counted}");
            assert!(held as usize <= counted, "holds {held}, counts {counted}");
            assert!(peak as usize <= CAPACITY, "peaked at {peak}");
        }
        assert!(most > 1_000, "thousands of entries: {most}");
        assert!(cache.entries.len() < blocks.len(), "and evictions");
        assert!(!cache.charged.is_empty(), "some still charged");
        fetching.clear();
        cache.clear();
        assert_eq!(cache.entries.len(), 0);
        drop(cache);
        assert_eq!(heap::live(), origin, "all of it was the cache's");
        assert_eq!(budget.used(), 0);
    }
}
