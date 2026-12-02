//! A point at which a test can stop Discovery while it announces a new local
//! endpoint: right before it sends the notifications that match the endpoint
//! with the others on its topic. These sends can wait for the event loop.
//!
//! Only test builds call it. A pause is registered per endpoint kind and topic
//! name, so tests that run in parallel do not see each other's pauses.

use std::{
  collections::HashMap,
  sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock},
  time::{Duration, Instant},
};

/// The kind of the new local endpoint that Discovery announces.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Announcing {
  Reader,
  Writer,
}

#[derive(Default)]
struct PauseState {
  paused: bool,
  released: bool,
}

#[derive(Default)]
struct Pause {
  state: Mutex<PauseState>,
  changed: Condvar,
}

type Key = (Announcing, String);

fn pauses() -> MutexGuard<'static, HashMap<Key, Arc<Pause>>> {
  static PAUSES: OnceLock<Mutex<HashMap<Key, Arc<Pause>>>> = OnceLock::new();
  PAUSES
    .get_or_init(Default::default)
    .lock()
    .unwrap_or_else(|e| e.into_inner())
}

/// Stops Discovery when it is about to send the matching notifications for a
/// new local endpoint of `kind` on `topic`, until released or dropped.
pub(crate) struct AnnouncementPause {
  key: Key,
  pause: Arc<Pause>,
}

impl AnnouncementPause {
  pub(crate) fn new(kind: Announcing, topic: &str) -> Self {
    let key = (kind, topic.to_string());
    let pause = Arc::new(Pause::default());
    pauses().insert(key.clone(), Arc::clone(&pause));
    AnnouncementPause { key, pause }
  }

  /// Waits until Discovery has stopped at the pause.
  pub(crate) fn wait_until_paused(&self, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    let mut state = self.pause.state.lock().unwrap();
    while !state.paused {
      let now = Instant::now();
      if now >= deadline {
        return false;
      }
      state = self
        .pause
        .changed
        .wait_timeout(state, deadline - now)
        .unwrap()
        .0;
    }
    true
  }

  /// Lets Discovery go on, now and for later endpoints of the kind and topic.
  pub(crate) fn release(&self) {
    pauses().remove(&self.key);
    self.pause.state.lock().unwrap().released = true;
    self.pause.changed.notify_all();
  }
}

impl Drop for AnnouncementPause {
  fn drop(&mut self) {
    self.release();
  }
}

/// Called by Discovery right before it sends the matching notifications for a
/// new local endpoint.
pub(crate) fn before_announcing(kind: Announcing, topic: &str) {
  let Some(pause) = pauses().get(&(kind, topic.to_string())).cloned() else {
    return;
  };
  let mut state = pause.state.lock().unwrap();
  state.paused = true;
  pause.changed.notify_all();
  while !state.released {
    state = pause.changed.wait(state).unwrap();
  }
}
