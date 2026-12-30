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

use parking_lot::{Mutex, MutexGuard};
use std::ffi::CString;
use std::io;
use std::os::fd::RawFd;
#[cfg(not(target_os = "linux"))]
use std::os::unix::ffi::OsStrExt;
use std::path::PathBuf;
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
pub(super) struct NamespaceLock<'a>(Held<'a>);

enum Held<'a> {
    Once(LockFd),
    /// The mutex keeps out our own threads: `flock` doesn't, as they share a descriptor.
    Kept(MutexGuard<'a, Option<LockFd>>),
}

impl NamespaceLock<'static> {
    /// Wait for the lock. `TimedOut` if its holder seems to be frozen.
    pub(super) fn acquire(namespace: &str) -> io::Result<Self> {
        Self::acquire_within(namespace, TIMEOUT)
    }

    fn acquire_within(namespace: &str, timeout: Duration) -> io::Result<Self> {
        let deadline = Instant::now() + timeout;
        let mut file = LockFd::open(lock_path(namespace)?)?;
        file.lock_current(deadline)?;
        Ok(Self(Held::Once(file)))
    }
}

impl NamespaceLock<'_> {
    fn file(&self) -> Option<&LockFd> {
        match &self.0 {
            Held::Once(file) => Some(file),
            Held::Kept(file) => file.as_ref(),
        }
    }

    /// Only after removing the control name, as the last protected operation.
    pub(super) fn remove(self) {
        if let Some(file) = self.file() {
            // SAFETY: `path` is a valid C string. The lock is released afterwards, on drop.
            unsafe { libc::unlink(file.path.as_ptr()) };
        }
    }
}

impl Drop for NamespaceLock<'_> {
    fn drop(&mut self) {
        if let Some(file) = self.file() {
            file.unlock();
        }
    }
}

/// A store's lock file. It stays open after the first use: opening it costs 10-20 us on
/// macOS, which every new chunk would pay.
pub(super) struct LockFile {
    namespace: String,
    kept: Mutex<Option<LockFd>>,
    /// See [`FORKS`]. A forked child can't use `kept`: the mutex may have been locked.
    forks: u32,
}

impl LockFile {
    pub(super) fn new(namespace: &str) -> Self {
        // Before `kept` can be locked: a child forked while it is must know that it is a child.
        // An error comes back when the first lock file is opened.
        let _ = install_fork_handlers();
        Self {
            namespace: namespace.to_string(),
            kept: Mutex::new(None),
            forks: FORKS.load(Ordering::Relaxed),
        }
    }

    /// Wait for the lock. `TimedOut` if its holder seems to be frozen.
    pub(super) fn lock(&self) -> io::Result<NamespaceLock<'_>> {
        self.lock_within(TIMEOUT)
    }

    /// Like `lock`, but give up soon.
    pub(super) fn lock_briefly(&self) -> io::Result<NamespaceLock<'_>> {
        self.lock_within(BRIEF_TIMEOUT)
    }

    fn lock_within(&self, timeout: Duration) -> io::Result<NamespaceLock<'_>> {
        if self.forks != FORKS.load(Ordering::Relaxed) {
            return NamespaceLock::acquire_within(&self.namespace, timeout);
        }
        let deadline = Instant::now() + timeout;
        let mut kept = self.kept.try_lock_until(deadline).ok_or_else(timed_out)?;
        match &mut *kept {
            Some(file) => file.lock_current(deadline)?,
            None => {
                // Not kept unless it was locked, so there is never an unlocked guard.
                let mut file = LockFd::open(lock_path(&self.namespace)?)?;
                file.lock_current(deadline)?;
                if file.cell >= MAX_KEPT {
                    return Ok(NamespaceLock(Held::Once(file)));
                }
                *kept = Some(file);
            }
        }
        Ok(NamespaceLock(Held::Kept(kept)))
    }
}

fn timed_out() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "the holder of a shared store's lock seems frozen")
}

fn lock_path(namespace: &str) -> io::Result<CString> {
    // FNV-1a keeps even the longest namespace within NAME_MAX. Hash
    // collisions only serialize unrelated stores.
    let key = namespace.bytes().fold(0xcbf29ce484222325u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x100000001b3)
    });
    let path = lock_dir()?.join(format!(".sfb-{key:016x}.lock"));
    Ok(CString::new(path.into_os_string().into_encoded_bytes())?)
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

// ── Descriptors that a forked child closes ────────────────────────────────

/// Most lock files that one process can have open: those that stores keep, plus one per
/// thread that uses another.
const MAX_FDS: usize = 512;

/// Stores beyond this many open their lock file each time. macOS allows a process only
/// 256 open files by default.
const MAX_KEPT: usize = 128;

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
    path: CString,
    /// Device and inode, to notice when `path` names another file.
    id: (libc::dev_t, libc::ino_t),
    cell: usize,
    forks: u32,
}

impl LockFd {
    fn open(path: CString) -> io::Result<Self> {
        install_fork_handlers()?;
        match Self::open_once(&path) {
            // The first lock ever, so there is no directory yet.
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                std::fs::create_dir_all(lock_dir()?)?;
                Self::open_once(&path)
            }
            result => result,
        }
    }

    fn open_once(path: &CString) -> io::Result<Self> {
        let flags = libc::O_RDWR | libc::O_CREAT | libc::O_CLOEXEC | libc::O_NOFOLLOW;
        let table = FdTable::lock();
        let cell = FDS
            .iter()
            .position(|cell| cell.load(Ordering::Relaxed) < 0)
            .ok_or_else(|| io::Error::other("too many shared stores are open in this process"))?;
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
        let forks = FORKS.load(Ordering::Relaxed);
        drop(table);
        // From here on, dropping it closes `fd`.
        let mut file = Self { fd, path: path.clone(), id: (0, 0), cell, forks };
        // SAFETY: `fd` is open and `stat` is a valid out-pointer.
        file.id = file_id(|stat| unsafe { libc::fstat(fd, stat) })?;
        Ok(file)
    }

    /// Wait until `deadline` for an exclusive lock on the file that `path` names. If that
    /// changed, because a cleanup removed the file, reopen it instead of using a different
    /// lock from the next creator.
    fn lock_current(&mut self, deadline: Instant) -> io::Result<()> {
        let mut pause = Duration::from_micros(20);
        loop {
            if self.try_lock()? {
                // SAFETY: `path` is a valid C string and `stat` is a valid out-pointer.
                match file_id(|stat| unsafe { libc::lstat(self.path.as_ptr(), stat) }) {
                    Ok(id) if id == self.id => return Ok(()),
                    Err(err) if err.kind() != io::ErrorKind::NotFound => {
                        self.unlock();
                        return Err(err);
                    }
                    _ => {}
                }
                // Release first: this may be the kept descriptor, and opening can fail.
                self.unlock();
                *self = Self::open(self.path.clone())?;
                if Instant::now() < deadline {
                    continue;
                }
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(timed_out());
            }
            // `flock` can't wait with a limit, so poll.
            std::thread::sleep(pause.min(left));
            pause = (pause * 2).min(Duration::from_millis(1));
        }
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

    /// Whether we are in a child forked since. The fork handler closed `fd` there, and the
    /// number may belong to another file by now.
    fn is_inherited(&self) -> bool {
        self.forks != FORKS.load(Ordering::Relaxed)
    }

    fn unlock(&self) {
        if !self.is_inherited() {
            // SAFETY: `fd` is open.
            unsafe { libc::flock(self.fd, libc::LOCK_UN) };
        }
    }
}

impl Drop for LockFd {
    fn drop(&mut self) {
        let _table = FdTable::lock();
        if self.is_inherited() {
            return;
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

/// Device and inode, from a function that calls some form of `stat`.
fn file_id(
    stat: impl FnOnce(*mut libc::stat) -> libc::c_int,
) -> io::Result<(libc::dev_t, libc::ino_t)> {
    let mut out = std::mem::MaybeUninit::<libc::stat>::uninit();
    if stat(out.as_mut_ptr()) != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the call succeeded, so it filled `out`.
    let stat = unsafe { out.assume_init() };
    Ok((stat.st_dev, stat.st_ino))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_lock_file_stays_open_until_it_is_replaced() {
        let ns = format!("lk{}", std::process::id());
        let ours = LockFile::new(&ns);
        drop(ours.lock().unwrap());
        let kept_id = || ours.kept.lock().as_ref().map(|file| file.id);
        let first = kept_id();
        assert!(first.is_some());

        // Someone cleans up, and the next creator makes and locks a new file.
        NamespaceLock::acquire(&ns).unwrap().remove();
        let theirs = NamespaceLock::acquire(&ns).unwrap();
        assert!(ours.lock_briefly().is_err(), "locked a file that nobody else uses");
        drop(theirs);
        let lock = ours.lock().unwrap();
        assert!(LockFile::new(&ns).lock_briefly().is_err());
        lock.remove();
        assert_ne!(kept_id(), first);
    }

    #[cfg(not(target_os = "linux"))]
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
}
