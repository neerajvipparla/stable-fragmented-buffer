//! Thin, checked wrappers over POSIX shared memory.
//!
//! Everything here is about one named object at a time. Names are passed
//! without the leading `/`.

use crate::types::BlobError;
use std::ffi::CString;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::PathBuf;
use std::ptr::{self, NonNull};
use std::sync::OnceLock;

/// Longest name (including the leading `/`) the platform accepts.
#[cfg(target_os = "macos")]
pub(super) const MAX_NAME: usize = 31;
#[cfg(not(target_os = "macos"))]
pub(super) const MAX_NAME: usize = 255;

#[derive(Debug)]
pub(super) enum ShmError {
    NotFound,
    Exists,
    /// The object is smaller than the caller needs, so mapping it would risk SIGBUS.
    TooSmall,
    Os(io::Error),
}

impl From<ShmError> for BlobError {
    fn from(e: ShmError) -> Self {
        match e {
            ShmError::NotFound => BlobError::NotFound,
            ShmError::Exists => BlobError::AlreadyExists,
            ShmError::TooSmall => BlobError::NotReady,
            ShmError::Os(e) => match e.raw_os_error() {
                Some(libc::ENOSPC) | Some(libc::ENOMEM) | Some(libc::EDQUOT) => {
                    BlobError::OutOfMemory
                }
                _ => BlobError::Io(e),
            },
        }
    }
}

fn last_error() -> ShmError {
    let e = io::Error::last_os_error();
    match e.raw_os_error() {
        Some(libc::ENOENT) => ShmError::NotFound,
        Some(libc::EEXIST) => ShmError::Exists,
        _ => ShmError::Os(e),
    }
}

fn c_name(name: &str) -> Result<CString, ShmError> {
    CString::new(format!("/{name}"))
        .map_err(|_| ShmError::Os(io::Error::from(io::ErrorKind::InvalidInput)))
}

/// Fence name creation against namespace deletion, including across SIGKILL.
/// POSIX shm descriptors are not ordinary files on macOS, so use a separate
/// flock file. Linux peers sharing /dev/shm must see the same lock, too.
pub(super) struct NamespaceLock {
    _file: File,
    path: PathBuf,
}

impl NamespaceLock {
    pub(super) fn acquire(namespace: &str) -> io::Result<Self> {
        #[cfg(target_os = "linux")]
        let dir = PathBuf::from("/dev/shm");
        #[cfg(not(target_os = "linux"))]
        let dir = {
            let dir = std::env::home_dir()
                .ok_or_else(|| io::Error::other("no home directory for shared store locks"))?
                .join("Library/Application Support/stable-fragmented-buffer");
            std::fs::create_dir_all(&dir)?;
            dir
        };
        // FNV-1a keeps even the longest namespace within NAME_MAX. Hash
        // collisions only serialize unrelated stores.
        let key = namespace.bytes().fold(0xcbf29ce484222325u64, |h, b| {
            (h ^ u64::from(b)).wrapping_mul(0x100000001b3)
        });
        let path = dir.join(format!(".sfb-{key:016x}.lock"));
        loop {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .custom_flags(libc::O_NOFOLLOW)
                .mode(0o600)
                .open(&path)?;
            // `File::lock` doesn't retry when a signal handler interrupts the wait.
            while let Err(err) = file.lock() {
                if err.kind() != io::ErrorKind::Interrupted {
                    return Err(err);
                }
            }
            // Cleanup may have removed the name while we waited. Reopen
            // instead of using a different lock from the next creator.
            if file.metadata()?.nlink() != 0 {
                return Ok(Self { _file: file, path });
            }
        }
    }

    /// Only after removing the control name, as the last protected operation.
    pub(super) fn remove(self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Closes the descriptor on every return path. A mapping doesn't need it.
struct Fd(libc::c_int);

impl Drop for Fd {
    fn drop(&mut self) {
        // SAFETY: we own this descriptor and close it exactly once.
        unsafe { libc::close(self.0) };
    }
}

/// A shared, writable mapping of a whole object. Unmapped on drop.
pub(super) struct Mapping {
    ptr: NonNull<u8>,
    len: usize,
}

// SAFETY: the mapping is plain memory, valid from any thread until drop. All
// concurrent access to it goes through atomics or ranges reserved by a CAS.
unsafe impl Send for Mapping {}
// SAFETY: as above.
unsafe impl Sync for Mapping {}

impl Mapping {
    /// Create a new object, reserve its memory and map it. Never touches an
    /// existing object: that is `Exists`.
    pub(super) fn create(name: &str, len: usize) -> Result<Self, ShmError> {
        Self::create_locked(name, len, None)
    }

    pub(super) fn create_locked(
        name: &str,
        len: usize,
        lock: Option<NamespaceLock>,
    ) -> Result<Self, ShmError> {
        let fd = Self::create_fd(name)?;
        // From here on deletion can find and unlink the name. Continue on
        // the descriptor without serializing the expensive reservation.
        let directory_owned = lock.is_some();
        drop(lock);
        let result = Self::size_and_map(&fd, len);
        // A timed-out allocator may have lost its name by now. Only its
        // directory owner can unlink it after checking the generation.
        if result.is_err() && !directory_owned {
            unlink(name);
        }
        result
    }

    fn create_fd(name: &str) -> Result<Fd, ShmError> {
        let c = c_name(name)?;
        // SAFETY: `c` is a valid C string.
        let fd = unsafe {
            libc::shm_open(
                c.as_ptr(),
                libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
                0o600 as libc::c_uint,
            )
        };
        if fd < 0 {
            return Err(last_error());
        }
        Ok(Fd(fd))
    }

    fn size_and_map(fd: &Fd, len: usize) -> Result<Self, ShmError> {
        // A nonzero size is the only thing recovery can verify before the
        // first header load. Even a killed creator must leave that safe.
        #[cfg(target_os = "linux")]
        reserve(fd, len)?;
        // SAFETY: `fd` is open; the call takes no pointers.
        if unsafe { libc::ftruncate(fd.0, len as libc::off_t) } != 0 {
            return Err(last_error());
        }
        let map = Self::map(fd, len)?;
        #[cfg(target_os = "linux")]
        if huge_pages_enabled() {
            // SAFETY: the range is our own fresh mapping. Failure only loses the optimisation.
            unsafe { libc::madvise(map.ptr.as_ptr().cast(), len, libc::MADV_HUGEPAGE) };
            map.populate_write();
        }
        Ok(map)
    }

    /// Map an existing object of at least `min_len` bytes.
    pub(super) fn open(name: &str, min_len: usize) -> Result<Self, ShmError> {
        let c = c_name(name)?;
        // SAFETY: `c` is a valid C string.
        let fd = unsafe { libc::shm_open(c.as_ptr(), libc::O_RDWR, 0o600 as libc::c_uint) };
        if fd < 0 {
            return Err(last_error());
        }
        let fd = Fd(fd);
        let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
        // SAFETY: `st` is a valid out-pointer for the call.
        if unsafe { libc::fstat(fd.0, st.as_mut_ptr()) } != 0 {
            return Err(last_error());
        }
        // SAFETY: fstat succeeded, so it filled `st`.
        let size = unsafe { st.assume_init() }.st_size;
        // Touching a mapping beyond the end of the object raises SIGBUS.
        let size = usize::try_from(size).unwrap_or(0);
        if size == 0 || size < min_len {
            return Err(ShmError::TooSmall);
        }
        Self::map(&fd, size)
    }

    fn map(fd: &Fd, len: usize) -> Result<Self, ShmError> {
        // SAFETY: a new mapping at an address the kernel picks; it can't overlap ours.
        let p = unsafe {
            libc::mmap(
                ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                fd.0,
                0,
            )
        };
        if p == libc::MAP_FAILED {
            return Err(last_error());
        }
        match NonNull::new(p.cast()) {
            Some(ptr) => Ok(Self { ptr, len }),
            None => Err(ShmError::Os(io::Error::from(io::ErrorKind::Other))),
        }
    }

    pub(super) fn as_ptr(&self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    pub(super) fn len(&self) -> usize {
        self.len
    }

    /// Fault in every page of a new object. May write zeros, so nothing can have been
    /// stored in it yet.
    pub(super) fn prefault_exclusive(&self) {
        if self.populate_write() {
            return;
        }
        for offset in (0..self.len).step_by(page_size()) {
            // SAFETY: in bounds. The memory is still all zeros and in nobody else's use
            // (caller), so writing zero changes nothing.
            unsafe { self.as_ptr().add(offset).write_volatile(0) };
        }
    }

    /// Once published, only the kernel can safely prefault these pages. Even
    /// volatile reads would race with producers copying into their reservations.
    pub(super) fn prefault_shared(&self) {
        if !self.populate_write() {
            // SAFETY: this is a live, page-aligned mapping. WILLNEED is a hint,
            // so the worst case is that producers still fault pages on demand.
            unsafe { libc::madvise(self.as_ptr().cast(), self.len, libc::MADV_WILLNEED) };
        }
    }

    /// `MADV_POPULATE_WRITE` (Linux 5.14+) maps pages writable without changing
    /// their contents. Returns false where unsupported.
    fn populate_write(&self) -> bool {
        #[cfg(target_os = "linux")]
        {
            const MADV_POPULATE_WRITE: libc::c_int = 23;
            // SAFETY: the range is our own live mapping.
            unsafe { libc::madvise(self.as_ptr().cast(), self.len, MADV_POPULATE_WRITE) == 0 }
        }
        #[cfg(not(target_os = "linux"))]
        false
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: we own the mapping, and nothing borrowed from it outlives `self`.
        unsafe { libc::munmap(self.as_ptr().cast(), self.len) };
    }
}

/// Make the kernel commit the memory now, so that a full `/dev/shm` is an error
/// here instead of a SIGBUS in some later write.
#[cfg(target_os = "linux")]
fn reserve(fd: &Fd, len: usize) -> Result<(), ShmError> {
    // A signal can interrupt the call, which then starts over; don't retry forever.
    for _ in 0..100 {
        // KEEP_SIZE leaves st_size zero throughout reservation. Fail closed
        // on filesystems that cannot provide the guarantee.
        // SAFETY: `fd` is open; the call takes no pointers.
        if unsafe { libc::fallocate(fd.0, libc::FALLOC_FL_KEEP_SIZE, 0, len as libc::off_t) } == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(ShmError::Os(error));
        }
    }
    Err(ShmError::Os(io::Error::from_raw_os_error(libc::EINTR)))
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn reservation_keeps_object_inaccessible_until_sized() {
    let name = format!("sfb-reserve-{}", std::process::id());
    let fd = Mapping::create_fd(&name).unwrap();
    let result = reserve(&fd, page_size());
    let early = Mapping::open(&name, 1);
    unlink(&name);
    result.unwrap();
    assert!(matches!(early, Err(ShmError::TooSmall)));
}

/// Remove an object's name. Existing mappings stay valid. Missing names are fine.
pub(super) fn unlink(name: &str) {
    if let Ok(c) = c_name(name) {
        // SAFETY: `c` is a valid C string.
        unsafe { libc::shm_unlink(c.as_ptr()) };
    }
}

/// The real page size: 16 KB on Apple silicon, not 4 KB.
pub(super) fn page_size() -> usize {
    static SIZE: OnceLock<usize> = OnceLock::new();
    *SIZE.get_or_init(|| {
        // SAFETY: no preconditions.
        let n = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        usize::try_from(n).ok().filter(|&n| n > 0).unwrap_or(4096)
    })
}

/// Opt-in with `SFB_HUGEPAGES=1`; also needs
/// `/sys/kernel/mm/transparent_hugepage/shmem_enabled` set to `advise` or `always`.
#[cfg(target_os = "linux")]
fn huge_pages_enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("SFB_HUGEPAGES").is_some_and(|v| v == "1"))
}
