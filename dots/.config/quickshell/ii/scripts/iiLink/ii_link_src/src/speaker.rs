//! The PC's sound on the phone, by itself (PROTOCOL.md, "Speaker"): the phone as a speaker,
//! without a second-screen session.
//!
//! The same shape as the microphone (mic.rs) the other way round: the shell arms a session
//! (`speaker` op, `a: "arm"`) once the phone asked over the link, the phone opens a second
//! WebSocket on the link's own port and path [`WS_PATH`] and sends the session's token. The
//! sound is the second screen's capture (screen.rs `Audio`: Opus, 10 ms), in the same binary
//! frames, so the phone plays both with one player.
//!
//! A phone whose socket drops gets [`RECONNECT_GRACE`] to come back with the same token, as
//! with the microphone; a `bye` ends the session at once.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio::time::{sleep_until, timeout, Duration, Instant};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

use crate::screen::Audio;
use crate::State;

pub const WS_PATH: &str = "/iilink/1/speaker";
pub type Ws = WebSocketStream<tokio_rustls::server::TlsStream<TcpStream>>;

/// The phone has this long to connect after the shell armed the session.
const ARM_TIMEOUT: Duration = Duration::from_secs(30);
/// The phone pings every 10 s: this long without a frame from it is a socket gone.
const IDLE_TIMEOUT: Duration = Duration::from_secs(15);
/// A packet goes out every 10 ms: a send stuck this long is a socket gone too.
const SEND_TIMEOUT: Duration = Duration::from_secs(5);
/// How long the session waits for a dropped phone to come back.
const RECONNECT_GRACE: Duration = Duration::from_secs(20);

/// The armed or running session (one at a time).
pub struct Slot {
    sid: u64,
    token: String,
    conns: mpsc::UnboundedSender<Ws>,
    /// The PulseAudio source to capture; changes when the PC's default output does.
    source: watch::Sender<String>,
    task: tokio::task::AbortHandle,
    end: Arc<End>,
}

/// `speakerEnd`, exactly once per session, whoever ends it first.
struct End {
    dev: String,
    sid: u64,
    done: AtomicBool,
}

impl End {
    fn emit(&self, reason: &str) {
        if !self.done.swap(true, Ordering::SeqCst) {
            crate::emit(json!({"ev": "speakerEnd", "dev": self.dev, "sid": self.sid, "reason": reason}));
        }
    }
}

/// The shell's `speaker` ops: `arm`, `source` and `stop`.
pub fn op(state: &State, op: &Value) {
    let mut s = state.lock().unwrap();
    let source = op["source"].as_str().unwrap_or("@DEFAULT_MONITOR@").to_string();
    if op["a"] == "source" {
        if let Some(slot) = s.speaker.as_ref() {
            slot.source.send_if_modified(|cur| {
                let changed = *cur != source;
                *cur = source;
                changed
            });
        }
        return;
    }
    if let Some(old) = s.speaker.take() {
        old.task.abort();
        old.end.emit("stopped");
    }
    if op["a"] != "arm" {
        return;
    }
    let dev = op["dev"].as_str().unwrap_or("").to_string();
    let sid = op["sid"].as_u64().unwrap_or(0);
    let end = Arc::new(End { dev: dev.clone(), sid, done: AtomicBool::new(false) });
    let (conn_tx, conn_rx) = mpsc::unbounded_channel();
    let (source_tx, source_rx) = watch::channel(source);
    let token = crate::random_hex(16);
    let guard = Guard { state: state.clone(), sid, end: end.clone(), reason: "stopped" };
    let task = tokio::spawn(session(conn_rx, source_rx, guard)).abort_handle();
    s.speaker = Some(Slot { sid, token: token.clone(), conns: conn_tx, source: source_tx, task, end });
    crate::emit(json!({"ev": "speaker", "dev": dev, "sid": sid, "token": token}));
}

/// The PC unpaired or disconnected `dev`: it must not come back with its token.
pub fn drop_device(speaker: &mut Option<Slot>, dev: &str) {
    if speaker.as_ref().is_some_and(|slot| slot.end.dev == dev) {
        if let Some(old) = speaker.take() {
            old.task.abort();
            old.end.emit("stopped");
        }
    }
}

/// The phone's speaker socket, from the link's listener: the token, then on to the session.
pub async fn serve(mut ws: Ws, state: State) {
    let token = match timeout(Duration::from_secs(5), ws.next()).await {
        Ok(Some(Ok(Message::Text(t)))) => serde_json::from_str::<Value>(t.as_str())
            .ok()
            .filter(|v| v["t"] == "hello")
            .and_then(|v| v["token"].as_str().map(str::to_owned)),
        _ => None,
    };
    let Some(token) = token else { return };
    let s = state.lock().unwrap();
    if let Some(slot) = s.speaker.as_ref().filter(|slot| crate::same(&token, &slot.token)) {
        let _ = slot.conns.send(ws);
    }
}

struct Guard {
    state: State,
    sid: u64,
    end: Arc<End>,
    reason: &'static str,
}

impl Drop for Guard {
    fn drop(&mut self) {
        // The shell's stop already took the slot while holding the lock.
        if let Ok(mut s) = self.state.try_lock() {
            if s.speaker.as_ref().is_some_and(|c| c.sid == self.sid) {
                s.speaker = None;
            }
        }
        self.end.emit(self.reason);
    }
}

async fn session(mut conns: mpsc::UnboundedReceiver<Ws>, source: watch::Receiver<String>, mut guard: Guard) {
    let end = guard.end.clone();
    guard.reason = run(&mut conns, source, &end).await;
}

async fn run(conns: &mut mpsc::UnboundedReceiver<Ws>, mut source: watch::Receiver<String>, end: &End) -> &'static str {
    let Ok(Some(mut ws)) = timeout(ARM_TIMEOUT, conns.recv()).await else { return "timeout" };
    let mut gen = 0u8;
    let mut live = false;

    loop {
        let (mut tx, mut rx) = ws.split();
        // Captured only while a phone is there to hear it; each socket gets its own OpusHead.
        let first = source.borrow_and_update().clone();
        gen = gen.wrapping_add(1);
        let Some(mut audio) = Audio::start(&first, gen) else { return "device" };
        let mut heard = Instant::now();
        // `Some`: the phone came back before this socket was seen to be gone.
        let next = loop {
            tokio::select! {
                msg = rx.next() => match msg {
                    Some(Ok(Message::Text(t))) => {
                        if serde_json::from_str::<Value>(t.as_str()).is_ok_and(|v| v["t"] == "bye") {
                            return "closed";
                        }
                        heard = Instant::now();
                    }
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break None,
                    Some(Ok(_)) => heard = Instant::now(),
                },
                _ = sleep_until(heard + IDLE_TIMEOUT) => break None,
                conn = conns.recv() => match conn {
                    Some(conn) => break Some(conn),
                    None => return "stopped",
                },
                changed = source.changed() => {
                    if changed.is_err() {
                        return "stopped";
                    }
                    let source = source.borrow_and_update().clone();
                    gen = gen.wrapping_add(1);
                    let Some(a) = Audio::start(&source, gen) else { return "device" };
                    audio = a;
                },
                pkt = audio.rx.recv() => {
                    let Some(pkt) = pkt else { return "device" };
                    if !matches!(timeout(SEND_TIMEOUT, tx.send(Message::binary(pkt))).await, Ok(Ok(()))) {
                        break None;
                    }
                    if !live {
                        live = true;
                        crate::emit(json!({"ev": "speakerLive", "dev": end.dev, "sid": end.sid}));
                    }
                },
            }
        };
        drop(audio);
        let _ = timeout(Duration::from_secs(1), tx.close()).await;
        ws = match next {
            Some(next) => next,
            None => match timeout(RECONNECT_GRACE, conns.recv()).await {
                Ok(Some(next)) => next,
                _ => return "closed",
            },
        };
    }
}
