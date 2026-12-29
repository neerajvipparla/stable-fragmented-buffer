//! Tests with real processes, some of which are killed with SIGKILL.
//!
//! Each test starts this same binary again, running only `child`, with the role to
//! play in an environment variable.

#![cfg(unix)]

use stable_fragmented_buffer::{
    BlobError, Config, OverflowHandle, PinnedBlobStore, SharedBackend, SharedOptions,
};
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const DEADLINE: Duration = Duration::from_secs(40);

fn config() -> Config {
    Config {
        decay_timeout_ms: 0,
        default_ttl_ms: None,
        ..Config::default()
    }
}

fn open(ns: &str) -> PinnedBlobStore {
    PinnedBlobStore::open_shared(config(), ns, SharedOptions::default()).unwrap()
}

/// Deletes the store when the test ends, however it ends.
struct Store(&'static str, PinnedBlobStore);

impl Store {
    fn create(ns: &'static str, chunk_size: usize, max_chunks: u32) -> Self {
        SharedBackend::cleanup_namespace(ns).unwrap();
        let options = SharedOptions {
            max_chunks: Some(max_chunks),
            ..SharedOptions::default()
        };
        let store = PinnedBlobStore::create_shared(config(), ns, chunk_size, options).unwrap();
        Store(ns, store)
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        SharedBackend::cleanup_namespace(self.0).unwrap();
    }
}

/// Killed on drop, so a failing test leaves nothing running.
struct Process(Child);

impl Process {
    fn start(role: &str, ns: &str) -> Self {
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "child", "--nocapture", "--test-threads=1"])
            .env("SFB_ROLE", role)
            .env("SFB_NS", ns)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        Process(child)
    }

    /// Lines the child wrote with `say`. A line cut short by a kill is left out.
    fn lines(&mut self) -> impl Iterator<Item = String> {
        let mut out = BufReader::new(self.0.stdout.take().unwrap());
        std::iter::from_fn(move || loop {
            let mut line = String::new();
            out.read_line(&mut line).ok()?;
            let line = line.strip_suffix('\n')?;
            if let Some((_, said)) = line.split_once("@@") {
                return Some(said.to_string());
            }
        })
    }

    fn sigkill(&mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn say(text: &str) {
    let mut out = std::io::stdout().lock();
    out.write_all(format!("@@{text}\n").as_bytes()).unwrap();
    out.flush().unwrap();
}

fn encode(h: &OverflowHandle) -> String {
    format!(
        "{} {} {} {} {}",
        h.page_id, h.offset, h.size, h.generation, h.timestamp
    )
}

fn decode(line: &str) -> OverflowHandle {
    let n: Vec<u64> = line.split(' ').map(|n| n.parse().unwrap()).collect();
    OverflowHandle {
        page_id: n[0] as u32,
        offset: n[1] as u32,
        size: n[2] as u32,
        generation: n[3] as u32,
        timestamp: n[4],
    }
}

/// The content depends on the number, so a misplaced message is noticed too.
fn message(n: u32) -> Vec<u8> {
    let len = 16 + (n as usize * 101) % 3000;
    let mut data = n.to_le_bytes().repeat(len / 4);
    data.push(len as u8);
    data
}

fn check(data: &[u8]) {
    let n = u32::from_le_bytes(data[..4].try_into().unwrap());
    assert!(data == message(n), "message {n} is corrupt");
}

/// Append, waiting while the store is full.
fn append(store: &PinnedBlobStore, data: &[u8]) -> OverflowHandle {
    let start = Instant::now();
    loop {
        match store.append_shared(data) {
            Ok(handle) => return handle,
            Err(BlobError::OutOfMemory) if start.elapsed() < DEADLINE => {
                std::thread::sleep(Duration::from_micros(100));
            }
            Err(e) => panic!("append: {e}, {:?}", store.shared_stats()),
        }
    }
}

// ── Child roles ───────────────────────────────────────────────────────────

#[test]
fn child() {
    let Ok(role) = std::env::var("SFB_ROLE") else {
        return; // running as an ordinary test
    };
    let ns = std::env::var("SFB_NS").unwrap();
    // Never outlive a parent that failed to clean up.
    std::thread::spawn(|| {
        std::thread::sleep(DEADLINE);
        std::process::exit(9);
    });
    match role.as_str() {
        "produce" => {
            let store = open(&ns);
            for n in 0.. {
                say(&encode(&append(&store, &message(n))));
            }
        }
        "consume" => {
            let store = open(&ns);
            say("ready");
            for line in std::io::stdin().lock().lines() {
                let handle = decode(&line.unwrap());
                check(&store.resolve(&handle).expect("message lost"));
                assert!(store.acknowledge_shared(&handle));
                store.cleanup_shared();
                say("ok");
            }
        }
        "churn" => {
            let store = open(&ns);
            say("ready");
            for n in 0.. {
                let handle = append(&store, &message(n));
                check(&store.resolve(&handle).expect("message lost"));
                store.acknowledge_shared(&handle);
                store.cleanup_shared();
            }
        }
        "race" => race_child(&ns),
        "many" => many_child(&ns),
        other => panic!("unknown role {other}"),
    }
}

const RACES: u32 = 30;

fn race_child(ns: &str) {
    for round in 0..RACES {
        let ns = format!("{ns}{round}");
        let start = Instant::now();
        let created =
            PinnedBlobStore::create_shared(config(), &ns, 64 * 1024, SharedOptions::default());
        let store = match created {
            Ok(store) => {
                say(&format!("created {round}"));
                store
            }
            Err(BlobError::AlreadyExists) => loop {
                match PinnedBlobStore::open_shared(config(), &ns, SharedOptions::default()) {
                    Ok(store) => break store,
                    Err(BlobError::NotReady) if start.elapsed() < DEADLINE => {
                        std::thread::yield_now();
                    }
                    Err(e) => panic!("open: {e}"),
                }
            },
            Err(e) => panic!("create: {e}"),
        };
        let handle = store.append_shared(&message(round)).unwrap();
        check(&store.resolve(&handle).unwrap());
    }
    say("done");
}

const MANY: u32 = 200;

/// Keep more stores open than this process may have files, each with a second chunk.
fn many_child(ns: &str) {
    let limit = libc::rlimit { rlim_cur: 160, rlim_max: 160 };
    // SAFETY: `limit` is valid, and this process runs nothing but this function.
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) }, 0);
    let mut stores = Vec::new();
    for n in 0..MANY {
        let store = SharedBackend::create(&format!("{ns}{n}"), 16 * 1024, None).unwrap();
        for _ in 0..2 {
            store.append(&[n as u8; 15_000]).unwrap();
        }
        stores.push(store);
    }
    say("done");
}

// ── Tests ─────────────────────────────────────────────────────────────────

/// One process appends, another resolves. The producer is killed mid-run, several
/// times over. Everything it handed over still arrives, and the store keeps working.
#[test]
fn producer_killed_mid_run() {
    let store = Store::create("sfbmp1", 64 * 1024, 4);
    let mut consumer = Process::start("consume", store.0);
    let mut to_consumer = consumer.0.stdin.take().unwrap();
    let mut from_consumer = consumer.lines();
    assert_eq!(from_consumer.next().unwrap(), "ready");

    let mut relayed = 0;
    for round in 0..5 {
        let mut producer = Process::start("produce", store.0);
        let mut handles = producer.lines();
        // Stop relaying at a different point each time, while the producer keeps going.
        for _ in 0..200 + round * 37 {
            let line = handles.next().expect("producer died early");
            writeln!(to_consumer, "{line}").unwrap();
            assert_eq!(from_consumer.next().unwrap(), "ok");
            relayed += 1;
        }
        producer.sigkill();
        // What it finished before dying is still delivered.
        for line in handles {
            writeln!(to_consumer, "{line}").unwrap();
            assert_eq!(from_consumer.next().unwrap(), "ok");
            relayed += 1;
        }
    }
    assert!(relayed >= 1000);

    // At most the entry it was writing when killed is left over from each producer,
    // plus one whose line was cut off.
    let stats = store.1.shared_stats();
    assert!(stats.unacked_entries <= 10, "{stats:?}");

    // Those can be reclaimed, and the store goes on.
    for n in 0..500 {
        let handle = append(&store.1, &message(n));
        writeln!(to_consumer, "{}", encode(&handle)).unwrap();
        assert_eq!(from_consumer.next().unwrap(), "ok");
        store.1.stale_chunks(0).into_iter().for_each(|c| {
            store.1.free_chunk(c);
        });
    }
    drop(to_consumer);
    assert!(consumer.0.wait().unwrap().success());
}

/// Processes that constantly allocate and free chunks are killed at random moments.
/// The limit must not leak: afterwards the whole store is usable again.
#[test]
fn processes_killed_while_allocating_and_freeing() {
    const LIMIT: u32 = 4;
    let store = Store::create("sfbmp2", 8 * 1024, LIMIT);
    let free_leftovers = || {
        store.1.cleanup_shared();
        store.1.stale_chunks(0).into_iter().for_each(|c| {
            store.1.free_chunk(c);
        });
    };
    let mut survivor = Process::start("churn", store.0);
    assert_eq!(survivor.lines().next().unwrap(), "ready");

    for round in 0..40u64 {
        let mut victims: Vec<Process> = (0..2).map(|_| Process::start("churn", store.0)).collect();
        for (i, victim) in victims.iter_mut().enumerate() {
            assert_eq!(victim.lines().next().unwrap(), "ready");
            std::thread::sleep(Duration::from_micros((round * 733 + i as u64 * 311) % 5000));
            victim.sigkill();
        }
        // Entries that died with their owner. The survivor's one live entry might be in
        // such a chunk, so only free chunks that have been stale for a while.
        for chunk in store.1.stale_chunks(1000) {
            store.1.free_chunk(chunk);
        }
        assert!(store.1.shared_stats().live_chunks <= LIMIT);
        assert!(survivor.0.try_wait().unwrap().is_none(), "survivor failed");
    }
    survivor.sigkill();

    // Fill every chunk the limit allows. A slot whose owner died while allocating
    // comes back after a timeout of about 5 seconds.
    let start = Instant::now();
    let full = vec![1; store.1.max_payload()];
    loop {
        free_leftovers();
        let handles: Vec<_> = (0..LIMIT)
            .map_while(|_| store.1.append_shared(&full).ok())
            .collect();
        let count = handles.len();
        for handle in &handles {
            assert_eq!(store.1.resolve(handle).unwrap(), full);
            store.1.acknowledge_shared(handle);
        }
        if count == LIMIT as usize {
            break;
        }
        assert!(start.elapsed() < DEADLINE, "{:?}", store.1.shared_stats());
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Many processes create the same store at once: one succeeds, the rest open it.
#[test]
fn processes_race_to_create() {
    let ns = "sfbmp3x";
    let clean = || {
        for round in 0..RACES {
            SharedBackend::cleanup_namespace(&format!("{ns}{round}")).unwrap();
        }
    };
    clean();
    let mut processes: Vec<Process> = (0..8).map(|_| Process::start("race", ns)).collect();
    let mut creators = vec![0; RACES as usize];
    let mut finished = 0;
    for process in &mut processes {
        for line in process.lines() {
            match line.strip_prefix("created ") {
                Some(round) => creators[round.parse::<usize>().unwrap()] += 1,
                None => finished += 1,
            }
        }
    }
    clean();
    assert_eq!(finished, 8, "a process failed");
    assert_eq!(creators, vec![1; RACES as usize]);
}

#[test]
fn a_process_can_have_more_stores_than_files() {
    let ns = "sfbmp4x";
    let clean = || {
        for n in 0..MANY {
            SharedBackend::cleanup_namespace(&format!("{ns}{n}")).unwrap();
        }
    };
    clean();
    let last = Process::start("many", ns).lines().last();
    clean();
    assert_eq!(last.as_deref(), Some("done"));
}
