// PollEventSource and PollEventSender are an event communication channel that
// carries no data. The receiver is always a mio 1.2 `Source`, and also a mio
// 0.8 `Source` when that optional compatibility feature is enabled.
//
// Each bridge is a socketpair, made when its `Source` is first registered with
// a poll. Until then a send only sets a flag, which a drain clears: a channel
// that nobody polls, e.g. one read through the async API, costs no file
// descriptors and no system call per event. The poll sees what it saw when the
// socketpair existed from the start: if anything was sent and not drained
// before the first registration, that registration puts one byte in the new
// socketpair; and the sending end closes when the last `Sender` is dropped, so
// the poll sees the channel closed, also if that happened before the
// registration.
//
// The internal reactors do not use this channel.

// How long the Windows bridge waits for its loopback connection. It is made in
// register(), on the polling thread, so it must not wait without bound.
#[cfg(target_os = "windows")]
const ACCEPT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

// Calls `attempt` until it succeeds. Retries WouldBlock (after 10 ms) and
// Interrupted (at once) until `timeout` has passed, then returns TimedOut;
// returns any other error at once, so that a persistent one such as descriptor
// exhaustion fails the registration, which the caller can retry, instead of
// stalling the polling thread.
#[cfg(any(target_os = "windows", test))]
fn retry_would_block<T>(
  mut attempt: impl FnMut() -> std::io::Result<T>,
  timeout: std::time::Duration,
) -> std::io::Result<T> {
  use std::{io::ErrorKind, time::Instant};
  let give_up = Instant::now() + timeout;
  loop {
    let would_block = match attempt() {
      Ok(value) => return Ok(value),
      Err(e) if e.kind() == ErrorKind::WouldBlock => true,
      Err(e) if e.kind() == ErrorKind::Interrupted => false,
      Err(e) => return Err(e),
    };
    if Instant::now() >= give_up {
      return Err(std::io::Error::new(
        ErrorKind::TimedOut,
        "the poll bridge's loopback connection did not arrive",
      ));
    }
    if would_block {
      std::thread::sleep(std::time::Duration::from_millis(10));
    }
  }
}

macro_rules! socketpair_bridge {
  ($modname:ident, $mio:ident) => {
    mod $modname {
      use std::{
        io,
        io::{Read, Write},
        sync::{Arc, Mutex, Weak},
      };
      #[cfg(not(target_os = "windows"))]
      use std::os::fd::OwnedFd;

      #[allow(unused_imports)]
      use log::{debug, error, info};
      #[cfg(not(target_os = "windows"))]
      use socketpair::{socketpair_stream, SocketpairStream};

      // The sending end of the socketpair, owned by the Senders: it closes
      // when the last one is dropped. `socket` is None until the Source is
      // first registered; `missed` says whether anything was sent, and not
      // drained, before that.
      #[derive(Default)]
      struct SendState {
        socket: Option<$mio::net::TcpStream>,
        missed: bool,
      }

      pub struct Source {
        // The receiving end. None until the first registration.
        rec: Mutex<Option<$mio::net::TcpStream>>,
        // The Senders' state while any Sender is left.
        send: Weak<Mutex<SendState>>,
      }

      #[derive(Clone)]
      pub struct Sender {
        send: Arc<Mutex<SendState>>,
      }

      #[cfg(not(target_os = "windows"))]
      fn set_non_blocking(s: SocketpairStream) -> io::Result<SocketpairStream> {
        let owned_fd = OwnedFd::from(s);
        let std_socket = std::net::TcpStream::from(owned_fd);
        std_socket.set_nonblocking(true)?;
        Ok(SocketpairStream::from(OwnedFd::from(std_socket)))
      }

      // The (receiving, sending) ends of a new socketpair.
      #[cfg(not(target_os = "windows"))]
      fn make_pair() -> io::Result<($mio::net::TcpStream, $mio::net::TcpStream)> {
        let (rec_sps, send_sps) = socketpair_stream()?;
        let rec_sps = set_non_blocking(rec_sps)?;
        let send_sps = set_non_blocking(send_sps)?;
        let rec = $mio::net::TcpStream::from_std(std::net::TcpStream::from(OwnedFd::from(rec_sps)));
        let send =
          $mio::net::TcpStream::from_std(std::net::TcpStream::from(OwnedFd::from(send_sps)));
        Ok((rec, send))
      }

      #[cfg(target_os = "windows")]
      fn make_pair() -> io::Result<($mio::net::TcpStream, $mio::net::TcpStream)> {
        let listener = $mio::net::TcpListener::bind("127.0.0.1:0".parse().unwrap())?;
        let addr = listener.local_addr()?;
        let rec = $mio::net::TcpStream::connect(addr)?;
        let (send, _addr_send) =
          super::retry_would_block(|| listener.accept(), super::ACCEPT_TIMEOUT)?;
        debug!("IPC socket: {addr:#?} <-> {_addr_send:#?}");
        Ok((rec, send))
      }

      pub fn make() -> io::Result<(Source, Sender)> {
        let send = Arc::new(Mutex::new(SendState::default()));
        Ok((
          Source {
            rec: Mutex::new(None),
            send: Arc::downgrade(&send),
          },
          Sender { send },
        ))
      }

      impl Sender {
        pub fn send(&self) {
          let mut send = self.send.lock().unwrap();
          match send.socket.as_mut() {
            Some(socket) => match socket.write(&[0xcc]) {
              Ok(_b) => {}
              Err(e) => info!("PollEventSender.send: {e}"),
            },
            None => send.missed = true,
          }
        }
      }

      impl Source {
        pub fn drain(&self) {
          let mut rec = self.rec.lock().unwrap();
          let Some(rec) = rec.as_mut() else {
            // Not registered yet: forget what was sent, as reading the bytes
            // from the socketpair would.
            if let Some(send) = self.send.upgrade() {
              send.lock().unwrap().missed = false;
            }
            return;
          };
          let mut buf = Vec::with_capacity(16);
          match rec.read_to_end(&mut buf) {
            Ok(_) => (),
            Err(err) => match err.kind() {
              io::ErrorKind::WouldBlock => {}
              other_kind => info!("PollEventSource.drain(): {other_kind}"),
            },
          }
        }

        // Whether the socketpair exists, i.e. the Source has been registered.
        // The tests use the mio 1.2 bridge only.
        #[cfg(test)]
        #[allow(dead_code)]
        pub(super) fn has_socketpair(&self) -> bool {
          self.rec.lock().unwrap().is_some()
        }

        // The first registration: makes the socketpair and registers its
        // receiving end. If Senders are left, they get the sending end, and if
        // anything was sent and not drained before, one byte goes into the
        // socketpair first to wake the poll. If none are left, the sending end
        // is closed at once, so the poll sees the channel closed. Nothing is
        // kept unless all of that succeeds, so a failed registration can be
        // retried.
        fn register_new(
          &self,
          rec: &mut Option<$mio::net::TcpStream>,
          registry: &$mio::Registry,
          token: $mio::Token,
          interests: $mio::Interest,
        ) -> io::Result<()> {
          let (mut new_rec, mut new_send) = make_pair()?;
          match self.send.upgrade() {
            Some(send) => {
              let mut send = send.lock().unwrap();
              if send.missed {
                new_send.write_all(&[0xcc])?;
              }
              $mio::event::Source::register(&mut new_rec, registry, token, interests)?;
              send.missed = false;
              send.socket = Some(new_send);
            }
            None => {
              drop(new_send);
              $mio::event::Source::register(&mut new_rec, registry, token, interests)?;
            }
          }
          *rec = Some(new_rec);
          Ok(())
        }
      }

      impl $mio::event::Source for Source {
        fn register(
          &mut self,
          registry: &$mio::Registry,
          token: $mio::Token,
          interests: $mio::Interest,
        ) -> io::Result<()> {
          let mut rec = self.rec.lock().unwrap();
          match rec.as_mut() {
            Some(rec) => rec.register(registry, token, interests),
            None => self.register_new(&mut rec, registry, token, interests),
          }
        }

        fn reregister(
          &mut self,
          registry: &$mio::Registry,
          token: $mio::Token,
          interests: $mio::Interest,
        ) -> io::Result<()> {
          let mut rec = self.rec.lock().unwrap();
          match rec.as_mut() {
            Some(rec) => rec.reregister(registry, token, interests),
            None => self.register_new(&mut rec, registry, token, interests),
          }
        }

        fn deregister(&mut self, registry: &$mio::Registry) -> io::Result<()> {
          match self.rec.lock().unwrap().as_mut() {
            Some(rec) => rec.deregister(registry),
            None => Ok(()), // Never registered.
          }
        }
      }
    }
  };
}

#[cfg(feature = "mio_08")]
socketpair_bridge!(bridge_08, mio_08);
socketpair_bridge!(bridge_1, mio1);

pub struct PollEventSource {
  #[cfg(feature = "mio_08")]
  mio08: bridge_08::Source,
  mio1: bridge_1::Source,
}

#[derive(Clone)]
pub struct PollEventSender {
  #[cfg(feature = "mio_08")]
  mio08: bridge_08::Sender,
  mio1: bridge_1::Sender,
}

pub fn make_poll_channel() -> std::io::Result<(PollEventSource, PollEventSender)> {
  #[cfg(feature = "mio_08")]
  let (mio08_source, mio08_sender) = bridge_08::make()?;
  let (mio1_source, mio1_sender) = bridge_1::make()?;
  Ok((
    PollEventSource {
      #[cfg(feature = "mio_08")]
      mio08: mio08_source,
      mio1: mio1_source,
    },
    PollEventSender {
      #[cfg(feature = "mio_08")]
      mio08: mio08_sender,
      mio1: mio1_sender,
    },
  ))
}

impl PollEventSender {
  pub fn send(&self) {
    #[cfg(feature = "mio_08")]
    self.mio08.send();
    self.mio1.send();
  }
}

impl PollEventSource {
  /// Drain sent bytes so the socketpair can trigger again. Call before acting
  /// on the event.
  pub fn drain(&self) {
    #[cfg(feature = "mio_08")]
    self.mio08.drain();
    self.mio1.drain();
  }
}

#[cfg(feature = "mio_08")]
impl mio_08::event::Source for PollEventSource {
  fn register(
    &mut self,
    registry: &mio_08::Registry,
    token: mio_08::Token,
    interests: mio_08::Interest,
  ) -> std::io::Result<()> {
    self.mio08.register(registry, token, interests)
  }

  fn reregister(
    &mut self,
    registry: &mio_08::Registry,
    token: mio_08::Token,
    interests: mio_08::Interest,
  ) -> std::io::Result<()> {
    self.mio08.reregister(registry, token, interests)
  }

  fn deregister(&mut self, registry: &mio_08::Registry) -> std::io::Result<()> {
    self.mio08.deregister(registry)
  }
}

impl mio1::event::Source for PollEventSource {
  fn register(
    &mut self,
    registry: &mio1::Registry,
    token: mio1::Token,
    interests: mio1::Interest,
  ) -> std::io::Result<()> {
    self.mio1.register(registry, token, interests)
  }

  fn reregister(
    &mut self,
    registry: &mio1::Registry,
    token: mio1::Token,
    interests: mio1::Interest,
  ) -> std::io::Result<()> {
    self.mio1.reregister(registry, token, interests)
  }

  fn deregister(&mut self, registry: &mio1::Registry) -> std::io::Result<()> {
    self.mio1.deregister(registry)
  }
}

/// Bounded reader-notification queue with optional mio 0.6 readiness.
#[derive(Clone)]
pub(crate) struct NotificationSender {
  sender: std::sync::mpsc::SyncSender<()>,
  #[cfg(feature = "mio_06")]
  legacy_sender: mio_extras::channel::SyncSender<()>,
}

pub(crate) struct NotificationReceiver {
  receiver: std::sync::mpsc::Receiver<()>,
  #[cfg(feature = "mio_06")]
  legacy_receiver: mio_extras::channel::Receiver<()>,
}

pub(crate) fn notification_channel(capacity: usize) -> (NotificationSender, NotificationReceiver) {
  let (sender, receiver) = std::sync::mpsc::sync_channel(capacity);
  #[cfg(feature = "mio_06")]
  let (legacy_sender, legacy_receiver) = mio_extras::channel::sync_channel(capacity);
  (
    NotificationSender {
      sender,
      #[cfg(feature = "mio_06")]
      legacy_sender,
    },
    NotificationReceiver {
      receiver,
      #[cfg(feature = "mio_06")]
      legacy_receiver,
    },
  )
}

impl NotificationSender {
  pub(crate) fn try_send(&self, value: ()) -> Result<(), std::sync::mpsc::TrySendError<()>> {
    self.sender.try_send(value)?;
    #[cfg(feature = "mio_06")]
    let _ = self.legacy_sender.try_send(());
    Ok(())
  }
}

impl NotificationReceiver {
  pub(crate) fn try_recv(&self) -> Result<(), std::sync::mpsc::TryRecvError> {
    self.receiver.try_recv()
  }
}

#[cfg(feature = "mio_06")]
impl mio_06::Evented for NotificationReceiver {
  fn register(
    &self,
    poll: &mio_06::Poll,
    token: mio_06::Token,
    interest: mio_06::Ready,
    opts: mio_06::PollOpt,
  ) -> std::io::Result<()> {
    self.legacy_receiver.register(poll, token, interest, opts)
  }

  fn reregister(
    &self,
    poll: &mio_06::Poll,
    token: mio_06::Token,
    interest: mio_06::Ready,
    opts: mio_06::PollOpt,
  ) -> std::io::Result<()> {
    self.legacy_receiver.reregister(poll, token, interest, opts)
  }

  fn deregister(&self, poll: &mio_06::Poll) -> std::io::Result<()> {
    self.legacy_receiver.deregister(poll)
  }
}

#[cfg(test)]
mod tests {
  use std::time::Duration;

  use mio1::{event::Source, Events, Interest, Poll, Token};

  use super::*;

  const TOKEN: Token = Token(7);

  // Whether the poll reports TOKEN within `timeout`.
  fn woken(poll: &mut Poll, timeout: Duration) -> bool {
    let mut events = Events::with_capacity(4);
    poll.poll(&mut events, Some(timeout)).unwrap();
    events.iter().any(|event| event.token() == TOKEN)
  }

  // A channel that is never registered makes no socketpair, and sending to it
  // or draining it does nothing.
  #[test]
  fn no_socketpair_until_registered() {
    let (mut source, sender) = make_poll_channel().unwrap();
    sender.send();
    source.drain();
    assert!(!source.mio1.has_socketpair());

    let poll = Poll::new().unwrap();
    source
      .register(poll.registry(), TOKEN, Interest::READABLE)
      .unwrap();
    assert!(source.mio1.has_socketpair());
  }

  // Events sent before the first registration wake the first poll; after a
  // drain only new events do.
  #[test]
  fn events_sent_before_registration_wake_the_first_poll() {
    let (mut source, sender) = make_poll_channel().unwrap();
    let mut poll = Poll::new().unwrap();
    for _ in 0..3 {
      sender.send();
    }
    source
      .register(poll.registry(), TOKEN, Interest::READABLE)
      .unwrap();
    assert!(woken(&mut poll, Duration::from_secs(1)));

    source.drain();
    assert!(!woken(&mut poll, Duration::from_millis(100)));

    sender.clone().send();
    assert!(woken(&mut poll, Duration::from_secs(1)));
  }

  // Registering a channel nothing was sent to does not wake the poll, as when
  // the socketpair existed from the start; the first send after it does.
  #[test]
  fn registration_alone_does_not_wake_the_poll() {
    let (mut source, sender) = make_poll_channel().unwrap();
    let mut poll = Poll::new().unwrap();
    source
      .register(poll.registry(), TOKEN, Interest::READABLE)
      .unwrap();
    assert!(!woken(&mut poll, Duration::from_millis(100)));

    sender.send();
    assert!(woken(&mut poll, Duration::from_secs(1)));
  }

  // Draining a channel that is not registered yet discards what was sent, as
  // reading the bytes from the socketpair did: the first poll stays quiet.
  #[test]
  fn draining_before_registration_discards_the_pending_wakeup() {
    let (mut source, sender) = make_poll_channel().unwrap();
    let mut poll = Poll::new().unwrap();
    sender.send();
    source.drain();
    source
      .register(poll.registry(), TOKEN, Interest::READABLE)
      .unwrap();
    assert!(!woken(&mut poll, Duration::from_millis(100)));

    sender.send();
    assert!(woken(&mut poll, Duration::from_secs(1)));
  }

  // When the last Sender is gone before the first registration, the poll sees
  // the channel closed, as it saw the socketpair's sending end close.
  #[test]
  fn dropping_every_sender_before_registration_wakes_the_poll() {
    let (mut source, sender) = make_poll_channel().unwrap();
    let mut poll = Poll::new().unwrap();
    drop(sender.clone());
    drop(sender);
    source
      .register(poll.registry(), TOKEN, Interest::READABLE)
      .unwrap();
    assert!(woken(&mut poll, Duration::from_secs(1)));
  }

  // When the last Sender is dropped after the registration, the poll wakes.
  #[test]
  fn dropping_every_sender_after_registration_wakes_the_poll() {
    let (mut source, sender) = make_poll_channel().unwrap();
    let mut poll = Poll::new().unwrap();
    source
      .register(poll.registry(), TOKEN, Interest::READABLE)
      .unwrap();
    assert!(!woken(&mut poll, Duration::from_millis(100)));

    let second = sender.clone();
    drop(sender);
    assert!(!woken(&mut poll, Duration::from_millis(100)));
    drop(second);
    assert!(woken(&mut poll, Duration::from_secs(1)));
  }

  // The Windows bridge's accept wait: WouldBlock and Interrupted are retried,
  // any other error returns at once, and WouldBlock gives up after the timeout.
  #[test]
  fn retry_would_block_returns_other_errors_at_once_and_bounds_the_wait() {
    use std::{
      io::{Error, ErrorKind},
      time::Instant,
    };

    let mut calls = 0;
    let got = retry_would_block(
      || {
        calls += 1;
        match calls {
          1 => Err(Error::from(ErrorKind::WouldBlock)),
          2 => Err(Error::from(ErrorKind::Interrupted)),
          _ => Ok(calls),
        }
      },
      Duration::from_secs(1),
    );
    assert_eq!(got.unwrap(), 3);

    // A persistent error, e.g. WSAEMFILE: one attempt.
    let mut calls = 0;
    let got: std::io::Result<()> = retry_would_block(
      || {
        calls += 1;
        Err(Error::other("too many open sockets"))
      },
      Duration::from_secs(1),
    );
    assert_eq!(got.unwrap_err().kind(), ErrorKind::Other);
    assert_eq!(calls, 1);

    let start = Instant::now();
    let got: std::io::Result<()> = retry_would_block(
      || Err(Error::from(ErrorKind::WouldBlock)),
      Duration::from_millis(50),
    );
    assert_eq!(got.unwrap_err().kind(), ErrorKind::TimedOut);
    assert!(start.elapsed() >= Duration::from_millis(50));

    // Interrupted is retried within the same deadline: an attempt that only
    // succeeds after ten million calls, far more than fit in 10 ms, is given
    // up first. (A loop that ignored the deadline would return Ok instead of
    // spinning forever.)
    let mut calls: u64 = 0;
    let got = retry_would_block(
      || {
        calls += 1;
        if calls < 10_000_000 {
          Err(Error::from(ErrorKind::Interrupted))
        } else {
          Ok(())
        }
      },
      Duration::from_millis(10),
    );
    assert_eq!(got.unwrap_err().kind(), ErrorKind::TimedOut);
  }

  // A first reregister registers; deregistering a channel that was never
  // registered is not an error.
  #[test]
  fn reregister_and_deregister_before_register() {
    let mut poll = Poll::new().unwrap();
    let (mut never, _sender) = make_poll_channel().unwrap();
    never.deregister(poll.registry()).unwrap();

    let (mut source, sender) = make_poll_channel().unwrap();
    source
      .reregister(poll.registry(), TOKEN, Interest::READABLE)
      .unwrap();
    assert!(source.mio1.has_socketpair());
    source.drain();
    sender.send();
    assert!(woken(&mut poll, Duration::from_secs(1)));
    source.deregister(poll.registry()).unwrap();
  }
}
