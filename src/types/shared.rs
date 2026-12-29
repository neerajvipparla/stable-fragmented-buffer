/// Options for creating or opening a shared-memory store.
#[derive(Debug, Clone, Default)]
pub struct SharedOptions {
    /// Most chunks that may exist at once, across all processes. `None` = no limit
    /// (beyond a built-in 16,384).
    ///
    /// The limit is stored in the store when it is created. When opening, a value here
    /// can only make it stricter for this process.
    pub max_chunks: Option<u32>,
    /// Caller-chosen ID. Stored on creation, and checked when opening unless it is 0.
    pub store_id: u64,
    /// Delete the store when this handle is dropped, even if other processes use it.
    pub unlink_on_drop: bool,
}

/// One particular chunk. The pair is never reused while the store exists, and matches
/// `page_id` and `generation` of the [`OverflowHandle`](crate::OverflowHandle)s into it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ChunkRef {
    pub id: u32,
    pub generation: u32,
}

/// Statistics of a shared store, covering every process that uses it.
///
/// Read without stopping anyone, so the numbers may be slightly out of step.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SharedStats {
    /// Bytes of shared memory per chunk.
    pub chunk_size: usize,
    /// The store's limit on `live_chunks`; `None` = no limit.
    pub max_chunks: Option<u32>,
    /// Chunks that exist now, including any being created or freed.
    pub live_chunks: u32,
    /// Of those, how many accept no more data.
    pub sealed_chunks: u32,
    /// Payload bytes that the live chunks can hold in total.
    pub capacity_bytes: u64,
    /// Payload bytes written to the live chunks.
    pub used_bytes: u64,
    /// Entries in the live chunks.
    pub entries: u64,
    /// Of those, how many haven't been acknowledged.
    pub unacked_entries: u64,
    /// Entries written since the store was created.
    pub total_entries: u64,
    /// Payload bytes written since the store was created.
    pub total_bytes: u64,
}
