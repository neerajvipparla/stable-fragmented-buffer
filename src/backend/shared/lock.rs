//! The lock that fences changes to a store's object names, including across SIGKILL.
//!
//! POSIX shm descriptors are not ordinary files on macOS, so this is a separate file
//! with an `flock`. The kernel releases that when its last descriptor is closed.
//!
//! A forked child shares its parent's locks, so its copies could keep a lock held long
//! after the parent let go or died. Hence every lock descriptor is recorded here, and a
//! `pthread_atfork` handler closes the copies in the child. That doesn't unlock anything
//! for the parent.
//!
//! DMXP has handlers of the same kind. They can't deadlock with these: neither library
//! calls the other, or waits for anything but the kernel, while it holds its own table.

use std::ffi::CString;
use std::io;
use std::os::fd::RawFd;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

/// Holders need the lock for well under a millisecond, or a few for a store with many
/// chunks. Running out of time means that one is frozen.
const TIMEOUT: Duration = Duration::from_secs(5);

/// For work that can just as well be done later, and that callers do once per chunk.
const BRIEF_TIMEOUT: Duration = Duration::from_millis(100);

/// Fence name creation against namespace deletion. Linux peers sharing /dev/shm must see
/// the same lock, too.
pub(super) struct NamespaceLock {
    _file: LockFd,
    path: CString,
}

impl NamespaceLock {
    /// Wait for the lock. `TimedOut` if its holder seems to be frozen.
    pub(super) fn acquire(namespace: &str) -> io::Result<Self> {
        Self::acquire_within(namespace, TIMEOUT)
    }

    /// Like `acquire`, but give up soon.
    pub(super) fn acquire_briefly(namespace: &str) -> io::Result<Self> {
        Self::acquire_within(namespace, BRIEF_TIMEOUT)
    }

    fn acquire_within(namespace: &str, timeout: Duration) -> io::Result<Self> {
        let dir = lock_dir()?;
        // FNV-1a keeps even the longest namespace within NAME_MAX. Hash
        // collisions only serialize unrelated stores.
        let key = namespace.bytes().fold(0xcbf29ce484222325u64, |h, b| {
            (h ^ u64::from(b)).wrapping_mul(0x100000001b3)
        });
        let path = dir.join(format!(".sfb-{key:016x}.lock"));
        let path = CString::new(path.as_os_str().as_bytes())?;

        let mut file = open_in(&dir, &path)?;
        let deadline = Instant::now() + timeout;
        let mut pause = Duration::from_micros(20);
        loop {
            if file.try_lock()? {
                if file.has_name()? {
                    return Ok(Self { _file: file, path });
                }
                // Cleanup removed the name while we waited. Reopen instead of
                // using a different lock from the next creator.
                file = open_in(&dir, &path)?;
                continue;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("waited {timeout:?} for the lock of store {namespace:?}"),
                ));
            }
            // `flock` can't wait with a limit, so poll.
            std::thread::sleep(pause.min(left));
            pause = (pause * 2).min(Duration::from_millis(1));
        }
    }

    /// Only after removing the control name, as the last protected operation.
    pub(super) fn remove(self) {
        // SAFETY: `path` is a valid C string. The lock is released afterwards, on drop.
        unsafe { libc::unlink(self.path.as_ptr()) };
    }
}

/// It must be the same for every process that can open the store, so it doesn't depend
/// on `$HOME`, which `sudo` and service managers change.
fn lock_dir() -> io::Result<PathBuf> {
    #[cfg(target_os = "linux")]
    return Ok(PathBuf::from("/dev/shm"));
    #[cfg(not(target_os = "linux"))]
    {
        // The user database can be slow to ask.
        static DIR: OnceLock<PathBuf> = OnceLock::new();
        if let Some(dir) = DIR.get() {
            return Ok(dir.clone());
        }
        let dir = home_dir()?.join("Library/Application Support/stable-fragmented-buffer");
        Ok(DIR.get_or_init(|| dir).clone())
    }
}

/// The user's home directory from the user database.
#[cfg(not(target_os = "linux"))]
fn home_dir() -> io::Result<PathBuf> {
    let mut buf = vec![0 as libc::c_char; 4096];
    // SAFETY: an all-zero `passwd` is valid; it is only read if the call fills it in.
    let mut entry: libc::passwd = unsafe { std::mem::zeroed() };
    let mut found = std::ptr::null_mut();
    // SAFETY: all pointers are valid, and `buf.len()` is the real length.
    let code = unsafe {
        let user = libc::geteuid();
        libc::getpwuid_r(user, &mut entry, buf.as_mut_ptr(), buf.len(), &mut found)
    };
    if code != 0 {
        return Err(io::Error::from_raw_os_error(code));
    }
    if found.is_null() || entry.pw_dir.is_null() {
        return Err(io::Error::other("no home directory for shared store locks"));
    }
    // SAFETY: on success `pw_dir` is a C string inside `buf`, which is still alive.
    let dir = unsafe { std::ffi::CStr::from_ptr(entry.pw_dir) };
    Ok(PathBuf::from(std::ffi::OsStr::from_bytes(dir.to_bytes())))
}

#[cfg(all(test, not(target_os = "linux")))]
#[test]
fn the_lock_directory_does_not_depend_on_the_environment() {
    let before = home_dir().unwrap();
    let home = std::env::var_os("HOME");
    std::env::set_var("HOME", "/nonexistent");
    let during = home_dir().unwrap();
    match home {
        Some(home) => std::env::set_var("HOME", home),
        None => std::env::remove_var("HOME"),
    }
    assert_eq!(before, during);
    assert!(lock_dir().unwrap().starts_with(before));
}

/// Open a lock file, creating the directory if this is the first one.
fn open_in(dir: &Path, path: &CString) -> io::Result<LockFd> {
    match LockFd::open(path) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            std::fs::create_dir_all(dir)?;
            LockFd::open(path)
        }
        result => result,
    }
}

// ── Descriptors that a forked child closes ────────────────────────────────

/// Most locks that the threads of one process can hold or wait for at once.
const MAX_FDS: usize = 512;

static FDS: [AtomicI32; MAX_FDS] = [const { AtomicI32::new(-1) }; MAX_FDS];

/// Counts forks, so that a child can tell that a descriptor was its parent's.
static FORKS: AtomicU32 = AtomicU32::new(0);

/// Held while a descriptor is opened and recorded, or erased and closed, and across
/// `fork()`. Otherwise a child could inherit one that isn't recorded yet. A plain flag,
/// because the child must be able to release it.
static FDS_BUSY: AtomicBool = AtomicBool::new(false);

struct FdTable;

impl FdTable {
    fn lock() -> Self {
        lock_table();
        FdTable
    }
}

impl Drop for FdTable {
    fn drop(&mut self) {
        unlock_table();
    }
}

extern "C" fn lock_table() {
    // Acquire and Release: each holder sees the table as the last one left it.
    while FDS_BUSY.swap(true, Ordering::Acquire) {
        // SAFETY: no preconditions.
        unsafe { libc::sched_yield() };
    }
}

extern "C" fn unlock_table() {
    FDS_BUSY.store(false, Ordering::Release);
}

/// Only async-signal-safe calls are allowed here.
extern "C" fn after_fork_in_child() {
    // Relaxed, here and for every other use: the child has only this thread so far.
    FORKS.fetch_add(1, Ordering::Relaxed);
    for cell in &FDS {
        let fd = cell.swap(-1, Ordering::Relaxed);
        if fd >= 0 {
            // SAFETY: the table only holds descriptors that nothing else closes.
            unsafe { libc::close(fd) };
        }
    }
    unlock_table();
}

fn install_fork_handlers() -> io::Result<()> {
    static RESULT: OnceLock<libc::c_int> = OnceLock::new();
    let code = *RESULT.get_or_init(|| {
        // SAFETY: the handlers are functions that live as long as this library.
        unsafe { libc::pthread_atfork(Some(lock_table), Some(unlock_table), Some(after_fork_in_child)) }
    });
    match code {
        0 => Ok(()),
        code => Err(io::Error::from_raw_os_error(code)),
    }
}

struct LockFd {
    fd: RawFd,
    cell: usize,
    forks: u32,
}

impl LockFd {
    fn open(path: &CString) -> io::Result<Self> {
        install_fork_handlers()?;
        let flags = libc::O_RDWR | libc::O_CREAT | libc::O_CLOEXEC | libc::O_NOFOLLOW;
        let _table = FdTable::lock();
        let cell = FDS
            .iter()
            .position(|cell| cell.load(Ordering::Relaxed) < 0)
            .ok_or_else(|| io::Error::other("too many threads are using shared store locks"))?;
        let fd = loop {
            // SAFETY: `path` is a valid C string and the mode matches `O_CREAT`.
            let fd = unsafe { libc::open(path.as_ptr(), flags, 0o600 as libc::c_int) };
            if fd >= 0 {
                break fd;
            }
            let err = io::Error::last_os_error();
            if err.kind() != io::ErrorKind::Interrupted {
                return Err(err);
            }
        };
        FDS[cell].store(fd, Ordering::Relaxed);
        Ok(Self {
            fd,
            cell,
            forks: FORKS.load(Ordering::Relaxed),
        })
    }

    fn try_lock(&self) -> io::Result<bool> {
        loop {
            // SAFETY: `fd` is open.
            if unsafe { libc::flock(self.fd, libc::LOCK_EX | libc::LOCK_NB) } == 0 {
                return Ok(true);
            }
            match io::Error::last_os_error() {
                err if err.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                err if err.kind() == io::ErrorKind::Interrupted => continue,
                err => return Err(err),
            }
        }
    }

    /// Whether the file still has a name, so that others can find this lock.
    fn has_name(&self) -> io::Result<bool> {
        let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
        // SAFETY: `fd` is open and `stat` is a valid out-pointer.
        if unsafe { libc::fstat(self.fd, stat.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: fstat succeeded, so it filled `stat`.
        Ok(unsafe { stat.assume_init() }.st_nlink != 0)
    }
}

impl Drop for LockFd {
    fn drop(&mut self) {
        let _table = FdTable::lock();
        if self.forks != FORKS.load(Ordering::Relaxed) {
            return; // We are in a child, and the fork handler closed it.
        }
        FDS[self.cell].store(-1, Ordering::Relaxed);
        // SAFETY: we own `fd`. Unlock explicitly: a child that is about to `exec` can have
        // a copy without having run our handler, and closing ours wouldn't release that.
        unsafe {
            libc::flock(self.fd, libc::LOCK_UN);
            libc::close(self.fd);
        }
    }
}
