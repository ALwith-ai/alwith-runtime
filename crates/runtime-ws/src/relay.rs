//! A relay: where a machine that serves ACP and one that wants it meet when neither reaches the other.
//!
//! It is the relay ALwith's devices already meet at. Each side dials out to it under a name of its own,
//! `?device=<name>`, and what one sends as `{"to": <name>, …}` the relay hands to whoever is there under that
//! name, as it was sent. The serving machine is there under its fingerprint; one that wants it is there under
//! a name made up for the one connection, and the two send each other
//! `{"to", "from", "type": "acp", "data": <base64>}`, a chunk of bytes a message, and `"end": true` in place
//! of the data when there are no more.
//!
//! The relay keeps what one side sends until the other takes it, and tells nobody how much it keeps. So the two
//! keep count themselves: a side says `"taken": <bytes>` as it hands on what arrived, and the other sends no
//! more than a window ahead of what was taken.
//!
//! The bytes are the TLS the machines speak when they reach each other directly: the serving machine presents
//! its own certificate, the other trusts it by its fingerprint and says its token inside. The relay reads none
//! of it. It does not ask who a name belongs to either, and need not: whoever takes a machine's name without
//! its key is met by nobody, since the certificate is what the other side checks.

use std::collections::HashMap;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite;

/// How many bytes one message carries at most.
const CHUNK: usize = 32 * 1024;

/// How many bytes are sent ahead of what the other side said it has taken.
const WINDOW: usize = 32 * CHUNK;

/// What arrives for one connection.
enum Arrived {
    Bytes(Vec<u8>),
    /// The other side has handed on this many more of the bytes it was sent.
    Taken(usize),
}

/// The relay's address with the name this side is there under.
fn named(relay: &str, device: &str) -> String {
    format!("{relay}{}device={device}", if relay.contains('?') { '&' } else { '?' })
}

fn message(to: &str, from: &str, what: (&str, Value)) -> tungstenite::Message {
    tungstenite::Message::Text(json!({"to": to, "from": from, "type": "acp", what.0: what.1}).to_string().into())
}

/// One connection's bytes, between the stream handed out for it and the relay: what is written to the stream
/// goes to `peer` as messages through `out`, and what `peer` sent comes in through what is returned. It ends
/// when either side does, and tells `peer` so unless `peer` was the one to end it.
fn carried(
    me: String, peer: String, out: mpsc::UnboundedSender<tungstenite::Message>,
) -> (DuplexStream, mpsc::UnboundedSender<Arrived>, tokio::task::JoinHandle<()>) {
    let (near, far) = tokio::io::duplex(4 * CHUNK);
    let (arrived, mut arriving) = mpsc::unbounded_channel::<Arrived>();
    let carrying = tokio::spawn(async move {
        let (mut reader, mut writer) = tokio::io::split(far);
        let mut chunk = vec![0; CHUNK];
        // What was sent and not yet said to be taken, and what was handed on and not yet said so.
        let (mut ahead, mut handed) = (0, 0);
        loop {
            tokio::select! {
                read = reader.read(&mut chunk), if ahead < WINDOW => match read {
                    Ok(read) if read > 0 => {
                        ahead += read;
                        if out.send(message(&peer, &me, ("data", STANDARD.encode(&chunk[..read]).into()))).is_err() {
                            return;
                        }
                    }
                    _ => break,
                },
                arrived = arriving.recv() => match arrived {
                    Some(Arrived::Bytes(bytes)) => {
                        if writer.write_all(&bytes).await.is_err() {
                            break;
                        }
                        handed += bytes.len();
                        if handed >= WINDOW / 4 {
                            if out.send(message(&peer, &me, ("taken", handed.into()))).is_err() {
                                return;
                            }
                            handed = 0;
                        }
                    }
                    Some(Arrived::Taken(taken)) => ahead = ahead.saturating_sub(taken),
                    // The other side ended it, or the relay is gone: there is nobody to tell.
                    None => return,
                },
            }
        }
        let _ = out.send(message(&peer, &me, ("end", true.into())));
    });
    (near, arrived, carrying)
}

/// What a message of the relay's says about a connection.
enum Told {
    Arrived(String, Arrived),
    /// The one under this name sends no more, or is not there.
    Gone(String),
    Other,
}

fn told(text: &str) -> Told {
    let Ok(told) = serde_json::from_str::<Value>(text) else { return Told::Other };
    let word = |key: &str| told.get(key).and_then(Value::as_str);
    match word("type") {
        Some("acp") => {
            let Some(from) = word("from") else { return Told::Other };
            let taken = told.get("taken").and_then(Value::as_u64).and_then(|taken| usize::try_from(taken).ok());
            match (word("data").map(|data| STANDARD.decode(data)), taken) {
                (Some(Ok(bytes)), _) => Told::Arrived(from.to_string(), Arrived::Bytes(bytes)),
                (None, Some(taken)) => Told::Arrived(from.to_string(), Arrived::Taken(taken)),
                _ => Told::Gone(from.to_string()),
            }
        }
        Some("relay-peer-offline") => word("peer").map_or(Told::Other, |peer| Told::Gone(peer.to_string())),
        Some("relay-error") => word("to").map_or(Told::Other, |to| Told::Gone(to.to_string())),
        _ => Told::Other,
    }
}

/// Comes to `relay` for the machine with this fingerprint. The stream is the one that machine would have been
/// reached over directly: TLS is still to be spoken on it. It ends when the machine is not there, and aborting
/// what comes with it leaves the relay.
pub(crate) async fn join_relay(
    relay: &str, machine: &str,
) -> std::io::Result<(DuplexStream, tokio::task::AbortHandle)> {
    let me = format!("acp-{}", uuid::Uuid::new_v4().simple());
    let (socket, _) = tokio_tungstenite::connect_async(named(relay, &me)).await.map_err(std::io::Error::other)?;
    let (out, mut outgoing) = mpsc::unbounded_channel();
    let (stream, arrived, carrying) = carried(me, machine.to_string(), out);
    let machine = machine.to_string();
    let joined = tokio::spawn(async move {
        let (mut sink, mut messages) = socket.split();
        loop {
            tokio::select! {
                message = outgoing.recv() => match message {
                    Some(message) => {
                        if sink.send(message).await.is_err() {
                            break;
                        }
                    }
                    None => break,
                },
                message = messages.next() => match message {
                    Some(Ok(tungstenite::Message::Text(text))) => match told(&text) {
                        Told::Arrived(from, what) if from == machine => {
                            if arrived.send(what).is_err() {
                                break;
                            }
                        }
                        Told::Gone(from) if from == machine => break,
                        _ => {}
                    },
                    Some(Ok(tungstenite::Message::Close(_)) | Err(_)) | None => break,
                    Some(Ok(_)) => {}
                },
            }
        }
        // Without the relay nothing arrives any more: the stream ends rather than wait for it.
        carrying.abort();
        let _ = sink.close().await;
    });
    Ok((stream, joined.abort_handle()))
}

/// Stands at `relay` as the machine with this fingerprint, for as long as the future is polled, and gives
/// `arrived` each connection that comes for it. It says it is there every `keepalive`, and comes again after
/// `retry` when the relay is not reached or goes silent.
pub(crate) async fn stand(
    relay: String, machine: String, keepalive: Duration, retry: Duration,
    arrived: impl Fn(DuplexStream) + Send + 'static,
) {
    loop {
        match tokio_tungstenite::connect_async(named(&relay, &machine)).await {
            Ok((socket, _)) => {
                log::info!("standing at the relay {relay}");
                let (mut sink, mut messages) = socket.split();
                let (out, mut outgoing) = mpsc::unbounded_channel();
                // The connections that are open, each by the name the other side is at the relay under.
                let mut open = HashMap::<String, (mpsc::UnboundedSender<Arrived>, tokio::task::JoinHandle<()>)>::new();
                let mut beat = tokio::time::interval(keepalive);
                let mut heard = Instant::now();
                loop {
                    tokio::select! {
                        _ = beat.tick() => {
                            if heard.elapsed() > keepalive * 3 || sink.send(tungstenite::Message::Ping(Vec::new().into())).await.is_err() {
                                break;
                            }
                            open.retain(|_, (_, carrying)| !carrying.is_finished());
                        }
                        message = outgoing.recv() => {
                            let Some(message) = message else { break };
                            if sink.send(message).await.is_err() {
                                break;
                            }
                        }
                        message = messages.next() => match message {
                            Some(Ok(tungstenite::Message::Text(text))) => {
                                heard = Instant::now();
                                match told(&text) {
                                    // Only bytes open a connection: a count for one that is gone opens nothing.
                                    Told::Arrived(from, Arrived::Taken(taken)) => {
                                        if let Some((connection, _)) = open.get(&from) {
                                            let _ = connection.send(Arrived::Taken(taken));
                                        }
                                    }
                                    Told::Arrived(from, bytes) => {
                                        let (connection, _) = open.entry(from.clone()).or_insert_with(|| {
                                            let (stream, connection, carrying) = carried(machine.clone(), from, out.clone());
                                            arrived(stream);
                                            (connection, carrying)
                                        });
                                        let _ = connection.send(bytes);
                                    }
                                    Told::Gone(from) => drop(open.remove(&from)),
                                    Told::Other => {}
                                }
                            }
                            Some(Ok(tungstenite::Message::Close(_)) | Err(_)) | None => break,
                            Some(Ok(_)) => heard = Instant::now(),
                        },
                    }
                }
                // Without the relay nothing arrives any more: every connection through it ends.
                for (_, (_, carrying)) in open {
                    carrying.abort();
                }
                log::warn!("no longer at the relay {relay}");
            }
            Err(error) => log::debug!("relay {relay}: {error}"),
        }
        tokio::time::sleep(retry).await;
    }
}
