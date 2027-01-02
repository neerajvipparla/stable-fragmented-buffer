//! Background threads that leave signals to the program.

use std::io;
use std::thread::{Builder, JoinHandle};

/// Start a thread that takes no signals such as Ctrl-C. Otherwise Linux may give it one that is
/// meant for the program's main thread, which then goes on with what it is doing.
///
/// Signals that a thread causes itself, such as SIGSEGV, still reach the program's handler.
pub(crate) fn spawn(name: &str, run: impl FnOnce() + Send + 'static) -> io::Result<JoinHandle<()>> {
    let builder = Builder::new().name(name.into());
    // A new thread inherits the signals that its creator blocks, so it never has any.
    #[cfg(unix)]
    let _blocked = Blocked::new();
    builder.spawn(run)
}

/// Blocks signals for the current thread until it is dropped.
#[cfg(unix)]
struct Blocked {
    before: Option<libc::sigset_t>,
}

#[cfg(unix)]
impl Blocked {
    fn new() -> Self {
        // Blocked, these would end the program without calling its handler.
        const OWN: [libc::c_int; 7] = [
            libc::SIGSEGV,
            libc::SIGBUS,
            libc::SIGFPE,
            libc::SIGILL,
            libc::SIGTRAP,
            libc::SIGABRT,
            libc::SIGSYS,
        ];
        // SAFETY: a zeroed `sigset_t` is valid memory for these calls, and both outlive them.
        unsafe {
            let mut signals: libc::sigset_t = std::mem::zeroed();
            let mut before: libc::sigset_t = std::mem::zeroed();
            libc::sigfillset(&mut signals);
            for signal in OWN {
                libc::sigdelset(&mut signals, signal);
            }
            let changed = libc::pthread_sigmask(libc::SIG_BLOCK, &signals, &mut before) == 0;
            Self {
                before: changed.then_some(before),
            }
        }
    }
}

#[cfg(unix)]
impl Drop for Blocked {
    fn drop(&mut self) {
        if let Some(before) = &self.before {
            // SAFETY: `before` is what the same call gave us.
            unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, before, std::ptr::null_mut()) };
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn blocked() -> [bool; 3] {
        // SAFETY: with no new mask the call only fills in `mask`.
        unsafe {
            let mut mask: libc::sigset_t = std::mem::zeroed();
            assert_eq!(
                libc::pthread_sigmask(libc::SIG_BLOCK, std::ptr::null(), &mut mask),
                0
            );
            [libc::SIGINT, libc::SIGTERM, libc::SIGSEGV].map(|s| libc::sigismember(&mask, s) == 1)
        }
    }

    #[test]
    fn only_the_new_thread_leaves_signals_to_others() {
        let before = blocked();
        let (send, receive) = std::sync::mpsc::channel();
        let thread = spawn("test", move || send.send(blocked()).unwrap()).unwrap();
        assert_eq!(receive.recv().unwrap(), [true, true, false]);
        assert_eq!(blocked(), before);
        thread.join().unwrap();
    }
}
