use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;

/// Get the current time in milliseconds since the UNIX epoch.
/// Returns 0 if the system clock is before the epoch (avoids panics).
///
/// Time: O(1) — single syscall.
#[inline]
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Reference to data stored in the blob store.
/// Supports both single-page and multi-page data.
/// Total size: 32 bytes (still well under 1KB message queue limit)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlobHandle {
    /// Starting page ID
    pub(crate) page_id: u32,

    /// Offset within the starting page (in bytes)
    pub(crate) offset: u32,

    /// Size of the stored data (in bytes) - for single-page compatibility
    pub(crate) size: u32,

    /// Creation timestamp (milliseconds since UNIX epoch)
    pub(crate) timestamp: u64,

    /// Generation counter for ABA problem prevention
    pub(crate) generation: u32,

    /// Ending page ID (for multi-page data, same as page_id for single-page)
    pub(crate) end_page_id: u32,

    /// Total size across all pages (u64 for large files)
    pub(crate) total_size: u64,
}

impl BlobHandle {
    /// Create a new blob handle for single-page data
    pub(crate) fn new(page_id: u32, offset: u32, size: u32, generation: u32) -> Self {
        let timestamp = now_ms();

        Self {
            page_id,
            offset,
            size,
            timestamp,
            generation,
            end_page_id: page_id, // Same page for single-page data
            total_size: size as u64,
        }
    }

    /// Create a new blob handle for multi-page data
    pub(crate) fn new_multi_page(
        start_page_id: u32,
        start_offset: u32,
        end_page_id: u32,
        total_size: u64,
        generation: u32,
    ) -> Self {
        let timestamp = now_ms();

        Self {
            page_id: start_page_id,
            offset: start_offset,
            size: total_size.min(u32::MAX as u64) as u32, // For compatibility
            timestamp,
            generation,
            end_page_id,
            total_size,
        }
    }

    /// Check if this handle spans multiple pages
    pub(crate) fn is_multi_page(&self) -> bool {
        self.end_page_id != self.page_id
    }

    /// Check if this handle has expired based on TTL
    pub(crate) fn is_expired(&self, ttl_ms: Option<u64>) -> bool {
        ttl_ms.is_some_and(|ttl| now_ms().saturating_sub(self.timestamp) > ttl)
    }

    /// Get the age of this handle in milliseconds
    pub fn age_ms(&self) -> u64 {
        now_ms().saturating_sub(self.timestamp)
    }

    // Public getter methods for external access
    /// Get the starting page ID
    pub fn page_id(&self) -> u32 {
        self.page_id
    }

    /// Get the offset within the starting page (in bytes)
    pub fn offset(&self) -> u32 {
        self.offset
    }

    /// Get the size of the stored data (in bytes)
    pub fn size(&self) -> u32 {
        self.size
    }

    /// Get the generation counter
    pub fn generation(&self) -> u32 {
        self.generation
    }

    /// Get the ending page ID
    pub fn end_page_id(&self) -> u32 {
        self.end_page_id
    }

    /// Get the total size across all pages
    pub fn total_size(&self) -> u64 {
        self.total_size
    }

    /// Get the creation timestamp (milliseconds since UNIX epoch)
    pub fn timestamp(&self) -> u64 {
        self.timestamp
    }
}

/// Configuration for the blob store
#[derive(Debug, Clone)]
pub struct Config {
    /// Page size for heap-mode (`SegmentedBackend`) only.
    /// Has no effect when using `new_shared()` / `/dev/shm` — chunk size
    /// is passed directly to `new_shared(config, namespace, chunk_size)`.
    pub page_size: usize,

    /// Fraction of a chunk's capacity at which the next chunk is pre-allocated, by a
    /// background thread. Lower = pre-allocate sooner (less stall risk); higher = less
    /// /dev/shm usage; 1.0 = never. Default: 0.80. Shared mode only.
    pub prefetch_threshold: f32,

    /// How long (ms) to keep a fully-acknowledged chunk before freeing it.
    /// Shorter = faster /dev/shm reclamation. Default: 5000.
    pub decay_timeout_ms: u64,

    /// TTL (ms) after which data can no longer be read and may be freed, even if it was
    /// never acknowledged. `None` = never expire: data stays until it is acknowledged.
    /// Default: `Some(30000)`.
    pub default_ttl_ms: Option<u64>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            page_size: 1024 * 1024,  // heap-mode only
            prefetch_threshold: 0.80,
            decay_timeout_ms: 5_000,
            default_ttl_ms: Some(30_000),
        }
    }
}

impl Config {
    /// Low-latency shared-memory configuration.
    ///
    /// Pre-allocates the next chunk earlier (70% fill) to reduce the chance
    /// of a writer stalling on chunk allocation. Reclaims `/dev/shm` quickly.
    pub fn performance() -> Self {
        Self {
            page_size: 1024 * 1024,   // heap-mode only
            prefetch_threshold: 0.70, // pre-allocate sooner → less stall risk
            decay_timeout_ms: 2_000,  // reclaim /dev/shm faster
            default_ttl_ms: Some(30_000),
        }
    }

    /// Memory-efficient shared-memory configuration.
    ///
    /// Delays chunk pre-allocation until 95% fill (less `/dev/shm` headroom
    /// held in reserve) and cleans up freed chunks aggressively.
    pub fn memory_efficient() -> Self {
        Self {
            page_size: 512 * 1024,    // heap-mode only
            prefetch_threshold: 0.95, // allocate only when nearly full
            decay_timeout_ms: 500,    // aggressive /dev/shm cleanup
            default_ttl_ms: Some(30_000),
        }
    }
}

/// Errors that can occur in the blob store
#[derive(Error, Debug)]
pub enum BlobError {
    #[error("Handle has expired (TTL exceeded)")]
    HandleExpired,

    #[error("Invalid handle (generation mismatch or bad page ID)")]
    InvalidHandle,

    #[error("Out of memory (failed to allocate page)")]
    OutOfMemory,

    #[error("Data too large (size: {size}, max: {max})")]
    DataTooLarge { size: usize, max: usize },

    #[error("Page is full")]
    PageFull,

    #[error("A shared store with this name already exists")]
    AlreadyExists,

    #[error("No shared store with this name exists")]
    NotFound,

    #[error("The shared store is not fully initialised (its creator is still running or died)")]
    NotReady,

    #[error("The shared store has an incompatible layout version")]
    IncompatibleVersion,

    #[error("The shared store has a different store ID than expected")]
    StoreIdMismatch,

    #[error("Shared memory error: {0}")]
    Io(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, BlobError>;
