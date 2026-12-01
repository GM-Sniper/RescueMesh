//! One answer per message_id (Contract rule 1).
//!
//! The first call with a message_id starts the handler in its own task and stores the reply;
//! every later call with the same ID, including one that arrives while the first is still
//! running, waits for and returns that same reply. The work runs in its own task so that a
//! caller hanging up halfway (its 1 s contact timeout) cannot leave a half-done action that a
//! retry would then do a second time. Same idea as Phase 1's `start_or_join` in the node.
//!
//! If the work panics (a bug in a handler), there is no reply to store: the entry is removed,
//! everyone waiting gets [`WorkFailed`], and a retry with the same ID runs the work again.
//! A bug therefore fails one call, not every retry of that ID for the whole memory time.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::watch;

/// The work ended without a reply (it panicked). Its message_id was forgotten, so a retry
/// with the same ID runs the work again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkFailed;

/// Replies by message_id, kept for `ttl`.
pub struct ReplyCache<T> {
    ttl: Duration,
    inner: Arc<Mutex<Inner<T>>>,
}

type Slot<T> = Arc<watch::Sender<Option<T>>>;

struct Inner<T> {
    /// message_id -> (first seen, the reply once it exists)
    entries: HashMap<String, (Instant, Slot<T>)>,
    last_prune: Instant,
}

impl<T: Clone + Send + Sync + 'static> ReplyCache<T> {
    pub fn new(ttl: Duration) -> Self {
        ReplyCache {
            ttl,
            inner: Arc::new(Mutex::new(Inner {
                entries: HashMap::new(),
                last_prune: Instant::now(),
            })),
        }
    }

    /// Returns the reply for `message_id` and whether it was a repeat. `make` is called only
    /// for the first copy; its future runs to the end even if every caller stops waiting.
    pub async fn run_once<Fut>(&self, message_id: &str, make: impl FnOnce() -> Fut) -> Result<(T, bool), WorkFailed>
    where
        Fut: Future<Output = T> + Send + 'static,
    {
        let (mut rx, repeat) = {
            let mut inner = self.inner.lock().unwrap();
            let now = Instant::now();
            inner.prune(now, self.ttl);
            match inner.entries.get(message_id) {
                Some((_, slot)) => (slot.subscribe(), true),
                None => {
                    let (tx, rx) = watch::channel(None);
                    let slot: Slot<T> = Arc::new(tx);
                    inner.entries.insert(message_id.to_string(), (now, slot.clone()));
                    let work = make();
                    let table = self.inner.clone();
                    let key = message_id.to_string();
                    tokio::spawn(async move {
                        // The work gets a task of its own, so a panic ends up here as an
                        // error instead of taking the reply slot down with it.
                        match tokio::spawn(work).await {
                            Ok(reply) => {
                                slot.send_replace(Some(reply));
                            }
                            Err(_panicked) => {
                                // Forget this ID (only if the entry is still ours), then drop
                                // the last sender: every waiter sees the slot close.
                                let mut t = table.lock().unwrap();
                                if t.entries.get(&key).is_some_and(|(_, s)| Arc::ptr_eq(s, &slot)) {
                                    t.entries.remove(&key);
                                }
                            }
                        }
                    });
                    (rx, false)
                }
            }
        };
        match rx.wait_for(Option::is_some).await {
            Ok(reply) => Ok((reply.clone().expect("waited for Some"), repeat)),
            Err(_closed) => Err(WorkFailed),
        }
    }

    /// Number of message_ids remembered (for tests and the activity line).
    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<T> Inner<T> {
    /// Forget replies older than `ttl`. At most once a second, so a busy client pays little.
    fn prune(&mut self, now: Instant, ttl: Duration) {
        if now.duration_since(self.last_prune) < Duration::from_secs(1) {
            return;
        }
        self.last_prune = now;
        self.entries.retain(|_, (seen, _)| now.duration_since(*seen) < ttl);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    fn counter() -> Arc<AtomicU32> {
        Arc::new(AtomicU32::new(0))
    }

    /// A unit of work that counts how often it ran and returns `value`.
    fn work(runs: &Arc<AtomicU32>, value: u32, wait: Duration) -> impl Future<Output = u32> + Send + 'static {
        let runs = runs.clone();
        async move {
            runs.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(wait).await;
            value
        }
    }

    /// A unit of work with a bug: it panics after `wait`.
    fn crash(runs: &Arc<AtomicU32>, wait: Duration) -> impl Future<Output = u32> + Send + 'static {
        let runs = runs.clone();
        async move {
            runs.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(wait).await;
            panic!("handler bug (expected in this test)");
        }
    }

    #[tokio::test]
    async fn a_repeat_gets_the_stored_reply_and_the_work_runs_once() {
        let cache = ReplyCache::new(Duration::from_secs(120));
        let runs = counter();
        let first = cache.run_once("m1", || work(&runs, 7, Duration::ZERO)).await.unwrap();
        let second = cache.run_once("m1", || work(&runs, 99, Duration::ZERO)).await.unwrap();
        assert_eq!(first, (7, false));
        assert_eq!(second, (7, true)); // not 99: the second closure never ran
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn different_message_ids_are_independent() {
        let cache = ReplyCache::new(Duration::from_secs(120));
        let runs = counter();
        assert_eq!(cache.run_once("a", || work(&runs, 1, Duration::ZERO)).await.unwrap().0, 1);
        assert_eq!(cache.run_once("b", || work(&runs, 2, Duration::ZERO)).await.unwrap().0, 2);
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        assert_eq!(cache.len(), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn repeats_arriving_while_the_first_runs_wait_for_it() {
        let cache = Arc::new(ReplyCache::new(Duration::from_secs(120)));
        let runs = counter();
        let mut tasks = tokio::task::JoinSet::new();
        for i in 0..10 {
            let (cache, runs) = (cache.clone(), runs.clone());
            tasks.spawn(async move { cache.run_once("same", || work(&runs, i, Duration::from_millis(100))).await });
        }
        let mut replies = Vec::new();
        while let Some(r) = tasks.join_next().await {
            replies.push(r.unwrap().unwrap());
        }
        assert_eq!(runs.load(Ordering::SeqCst), 1, "the work must run once");
        assert!(replies.iter().all(|(v, _)| *v == replies[0].0), "everyone gets the same reply");
        assert_eq!(replies.iter().filter(|(_, repeat)| !repeat).count(), 1, "exactly one first copy");
    }

    #[tokio::test]
    async fn work_finishes_even_if_the_caller_stops_waiting() {
        let cache = ReplyCache::new(Duration::from_secs(120));
        let runs = counter();
        // The caller gives up after 20 ms; the work takes 100 ms.
        let gave_up = tokio::time::timeout(
            Duration::from_millis(20),
            cache.run_once("m", || work(&runs, 5, Duration::from_millis(100))),
        )
        .await;
        assert!(gave_up.is_err());
        // The retry with the same ID gets the finished reply, without running the work again.
        let again = cache.run_once("m", || work(&runs, 6, Duration::ZERO)).await.unwrap();
        assert_eq!(again, (5, true));
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn replies_are_forgotten_after_the_memory_time() {
        let cache = ReplyCache::new(Duration::from_millis(50));
        let runs = counter();
        cache.run_once("m", || work(&runs, 1, Duration::ZERO)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(1_100)).await; // past the TTL and the 1 s prune spacing
        let again = cache.run_once("m", || work(&runs, 2, Duration::ZERO)).await.unwrap();
        assert_eq!(again, (2, false), "after the memory time the ID counts as new");
        assert_eq!(runs.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_crash_fails_every_waiter_once_and_a_retry_runs_again() {
        let cache = Arc::new(ReplyCache::new(Duration::from_secs(120)));
        let runs = counter();
        // The first copy crashes after 50 ms; a repeat arrives while it is still running.
        let first = {
            let (cache, runs) = (cache.clone(), runs.clone());
            tokio::spawn(async move { cache.run_once("m", || crash(&runs, Duration::from_millis(50))).await })
        };
        tokio::time::sleep(Duration::from_millis(10)).await;
        let waiting = cache.run_once("m", || work(&runs, 1, Duration::ZERO)).await;
        assert_eq!(waiting, Err(WorkFailed), "a waiter gets an error, not a panic");
        assert_eq!(first.await.unwrap(), Err(WorkFailed));
        assert!(cache.is_empty(), "the crashed ID is forgotten");

        // The retry with the same ID runs the work again and is not a repeat.
        let retry = cache.run_once("m", || work(&runs, 2, Duration::ZERO)).await;
        assert_eq!(retry, Ok((2, false)));
        assert_eq!(runs.load(Ordering::SeqCst), 2, "the crashed run and the retry");
    }
}
