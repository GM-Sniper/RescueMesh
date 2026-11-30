//! Client fault injection switch (P5, Phase 2): the client-side cousin of the node's
//! `MuteSwitch` (Phase 1). While disconnected, a client behaves like one whose cable was
//! pulled: incoming calls hang (the caller sees silence) and outgoing calls are not sent.
//! A delay slows every message this client sends or handles, so the demo can make a renewal
//! arrive after the lease ended and create a conflicting claim.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::Notify;

#[derive(Default)]
pub struct FaultSwitch {
    /// None = connected. Some(None) = disconnected until `reconnect`. Some(Some(t)) = until t.
    disconnected: Mutex<Option<Option<Instant>>>,
    delay_ms: AtomicU64,
    changed: Notify,
}

impl FaultSwitch {
    pub fn new() -> Self {
        Self::default()
    }

    /// Disconnect for `d`, then reconnect on its own. Never shortens a longer disconnect.
    pub fn disconnect_for(&self, d: Duration) {
        let until = Instant::now() + d;
        let mut state = self.disconnected.lock().unwrap();
        *state = match *state {
            Some(None) => Some(None), // already disconnected until told otherwise
            Some(Some(t)) if t > until => Some(Some(t)),
            _ => Some(Some(until)),
        };
        drop(state);
        self.changed.notify_waiters();
    }

    /// Disconnect until `reconnect`.
    pub fn disconnect(&self) {
        *self.disconnected.lock().unwrap() = Some(None);
        self.changed.notify_waiters();
    }

    pub fn reconnect(&self) {
        *self.disconnected.lock().unwrap() = None;
        self.changed.notify_waiters();
    }

    pub fn is_disconnected(&self) -> bool {
        self.remaining().is_some()
    }

    /// None = connected; Some(None) = until reconnect; Some(Some(d)) = for `d` more.
    fn remaining(&self) -> Option<Option<Duration>> {
        let mut state = self.disconnected.lock().unwrap();
        match *state {
            None => None,
            Some(None) => Some(None),
            Some(Some(t)) => {
                let now = Instant::now();
                if now >= t {
                    *state = None; // the timed disconnect is over
                    None
                } else {
                    Some(Some(t - now))
                }
            }
        }
    }

    /// Returns once connected (at once if already connected).
    pub async fn wait_while_disconnected(&self) {
        loop {
            let notified = self.changed.notified();
            match self.remaining() {
                None => return,
                Some(None) => notified.await,
                Some(Some(left)) => {
                    tokio::select! {
                        _ = notified => {}
                        _ = tokio::time::sleep(left) => {}
                    }
                }
            }
        }
    }

    /// Extra time added to every message this client sends or handles. 0 = none.
    pub fn set_delay(&self, d: Duration) {
        self.delay_ms.store(d.as_millis() as u64, Ordering::Relaxed);
    }

    pub fn delay(&self) -> Duration {
        Duration::from_millis(self.delay_ms.load(Ordering::Relaxed))
    }

    /// Sleeps for the configured delay, if any.
    pub async fn apply_delay(&self) {
        let d = self.delay();
        if !d.is_zero() {
            tokio::time::sleep(d).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn starts_connected_with_no_delay() {
        let f = FaultSwitch::new();
        assert!(!f.is_disconnected());
        assert_eq!(f.delay(), Duration::ZERO);
    }

    #[test]
    fn timed_disconnect_ends_on_its_own() {
        let f = FaultSwitch::new();
        f.disconnect_for(Duration::from_millis(50));
        assert!(f.is_disconnected());
        std::thread::sleep(Duration::from_millis(80));
        assert!(!f.is_disconnected());
    }

    #[test]
    fn a_shorter_disconnect_never_cuts_a_longer_one() {
        let f = FaultSwitch::new();
        f.disconnect_for(Duration::from_millis(300));
        f.disconnect_for(Duration::from_millis(10));
        std::thread::sleep(Duration::from_millis(50));
        assert!(f.is_disconnected());
        f.disconnect();
        f.disconnect_for(Duration::from_millis(10));
        std::thread::sleep(Duration::from_millis(50));
        assert!(f.is_disconnected(), "an open-ended disconnect waits for reconnect");
        f.reconnect();
        assert!(!f.is_disconnected());
    }

    #[tokio::test]
    async fn waiters_wake_up_on_reconnect_and_on_timeout() {
        let f = Arc::new(FaultSwitch::new());
        f.disconnect();
        let waiter = {
            let f = f.clone();
            tokio::spawn(async move { f.wait_while_disconnected().await })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!waiter.is_finished());
        f.reconnect();
        tokio::time::timeout(Duration::from_millis(200), waiter).await.unwrap().unwrap();

        f.disconnect_for(Duration::from_millis(60));
        let started = std::time::Instant::now();
        f.wait_while_disconnected().await;
        assert!(started.elapsed() >= Duration::from_millis(50));
    }

    #[tokio::test]
    async fn delay_is_applied_and_can_be_removed() {
        let f = FaultSwitch::new();
        f.set_delay(Duration::from_millis(80));
        let started = std::time::Instant::now();
        f.apply_delay().await;
        assert!(started.elapsed() >= Duration::from_millis(75));
        f.set_delay(Duration::ZERO);
        let started = std::time::Instant::now();
        f.apply_delay().await;
        assert!(started.elapsed() < Duration::from_millis(20));
    }
}
