//! A relay: where a machine that serves ACP and one that wants it meet when neither reaches the other.
//!
//! Both dial out. The serving machine stands at `/v1/host?machine=<fingerprint>` for as long as it serves; one
//! that wants it comes to `/v1/join?machine=<fingerprint>`, the relay tells the first, and that one comes again
//! at `/v1/accept?connection=<id>`. From then on the relay carries bytes between the two, a binary message a
//! chunk, and what they carry is the same TLS the machines speak when they reach each other directly: the
//! serving machine presents its own certificate, the other trusts it by its fingerprint and says its token
//! inside. The relay reads none of it, keeps nothing, and lets nobody in.
//!
//! A machine stands under a fingerprint once it has shown the relay the certificate with that fingerprint and
//! signed, with the key of that certificate, a word the relay made up for the occasion. So nobody stands in
//! the place of a machine whose key it does not hold.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use futures_util::{Sink, SinkExt, Stream, StreamExt};
use rustls::pki_types::CertificateDer;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite;

/// How long the serving machine has to come for a connection it was told of.
const MEET: Duration = Duration::from_secs(10);

/// The most bytes one message carries.
const CHUNK: usize = 64 * 1024;

/// A machine that stands here: the turn it came in, and where it is told of the connections that come for it.
type Standing = (u64, mpsc::UnboundedSender<String>);

#[derive(Clone, Default)]
struct Relay {
    /// The machines that stand here, by fingerprint, each with the turn it came in: one that comes again
    /// takes the place of its earlier connection, which must not take the place back when it ends.
    hosts: Arc<Mutex<HashMap<String, Standing>>>,
    /// The connections that wait for their serving machine.
    waiting: Arc<Mutex<HashMap<String, oneshot::Sender<WebSocket>>>>,
    turns: Arc<AtomicU64>,
    silent: Duration,
}

#[derive(Deserialize)]
struct Machine {
    machine: String,
}

#[derive(Deserialize)]
struct Connection {
    connection: String,
}

/// What a machine signs to stand here: the relay's word, under a name nothing else signs under.
pub(crate) fn challenge(word: &str) -> Vec<u8> {
    format!("alwith-relay-v1 stand {word}").into_bytes()
}

/// The schemes a machine's key signs with, as they are named between a machine and the relay.
pub(crate) const SCHEMES: [(rustls::SignatureScheme, &str); 3] = [
    (rustls::SignatureScheme::ECDSA_NISTP256_SHA256, "ecdsa-p256-sha256"),
    (rustls::SignatureScheme::ECDSA_NISTP384_SHA384, "ecdsa-p384-sha384"),
    (rustls::SignatureScheme::ED25519, "ed25519"),
];

/// What a machine answers the relay's word with, all of it in hex but the scheme.
#[derive(Deserialize)]
struct Proof {
    certificate: String,
    scheme: String,
    signature: String,
}

/// Whether `answer` shows the certificate with the fingerprint `machine` and the relay's word signed by its key.
fn proven(machine: &str, word: &str, answer: &str) -> bool {
    let Ok(proof) = serde_json::from_str::<Proof>(answer) else { return false };
    let (Ok(certificate), Ok(signature)) = (hex::decode(&proof.certificate), hex::decode(&proof.signature)) else {
        return false;
    };
    if hex::encode(Sha256::digest(&certificate)) != machine {
        return false;
    }
    let algorithm = match proof.scheme.as_str() {
        "ecdsa-p256-sha256" => webpki::aws_lc_rs::ECDSA_P256_SHA256,
        "ecdsa-p384-sha384" => webpki::aws_lc_rs::ECDSA_P384_SHA384,
        "ed25519" => webpki::aws_lc_rs::ED25519,
        _ => return false,
    };
    let certificate = CertificateDer::from(certificate);
    webpki::EndEntityCert::try_from(&certificate)
        .is_ok_and(|certificate| certificate.verify_signature(algorithm, &challenge(word), &signature).is_ok())
}

/// The relay's routes. A machine that stands here and says nothing for `silent` is taken to be gone.
pub fn relay_router(silent: Duration) -> Router {
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/v1/host", get(host))
        .route("/v1/join", get(join))
        .route("/v1/accept", get(accept))
        .with_state(Relay { silent, ..Relay::default() })
}

async fn host(
    ws: WebSocketUpgrade, Query(Machine { machine }): Query<Machine>, State(relay): State<Relay>,
) -> Response {
    ws.on_upgrade(move |socket| async move {
        let (mut sink, mut stream) = socket.split();
        let word = uuid::Uuid::new_v4().simple().to_string();
        if sink.send(Message::Text(json!({ "prove": word }).to_string().into())).await.is_err() {
            return;
        }
        let answered = tokio::time::timeout(MEET, async {
            loop {
                match stream.next().await {
                    Some(Ok(Message::Text(answer))) => break proven(&machine, &word, &answer),
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                    _ => break false,
                }
            }
        });
        if !matches!(answered.await, Ok(true)) {
            log::warn!("relay: {machine} was not proven");
            return;
        }
        let (tell, mut told) = mpsc::unbounded_channel::<String>();
        let turn = relay.turns.fetch_add(1, Ordering::Relaxed);
        relay.hosts.lock().unwrap().insert(machine.clone(), (turn, tell));
        log::info!("relay: {machine} stands");
        let mut heard = Instant::now();
        loop {
            tokio::select! {
                connection = told.recv() => {
                    // The sender is in the table until this loop ends, or was replaced by a later turn.
                    let Some(connection) = connection else { break };
                    if sink.send(Message::Text(json!({ "connection": connection }).to_string().into())).await.is_err() {
                        break;
                    }
                }
                message = stream.next() => match message {
                    Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                    Some(Ok(_)) => heard = Instant::now(),
                },
                () = tokio::time::sleep_until(heard + relay.silent) => break,
            }
        }
        let mut hosts = relay.hosts.lock().unwrap();
        if hosts.get(&machine).is_some_and(|(standing, _)| *standing == turn) {
            hosts.remove(&machine);
        }
        log::info!("relay: {machine} left");
    })
}

async fn join(
    ws: WebSocketUpgrade, Query(Machine { machine }): Query<Machine>, State(relay): State<Relay>,
) -> Response {
    let Some(host) = relay.hosts.lock().unwrap().get(&machine).map(|(_, tell)| tell.clone()) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    ws.on_upgrade(move |client| async move {
        let connection = uuid::Uuid::new_v4().simple().to_string();
        let (arrive, arrived) = oneshot::channel();
        relay.waiting.lock().unwrap().insert(connection.clone(), arrive);
        let met = match host.send(connection.clone()) {
            Ok(()) => tokio::time::timeout(MEET, arrived).await,
            Err(_) => return drop(relay.waiting.lock().unwrap().remove(&connection)),
        };
        relay.waiting.lock().unwrap().remove(&connection);
        if let Ok(Ok(host)) = met {
            carry(client, host).await;
        }
    })
}

async fn accept(
    ws: WebSocketUpgrade, Query(Connection { connection }): Query<Connection>, State(relay): State<Relay>,
) -> Response {
    let Some(arrive) = relay.waiting.lock().unwrap().remove(&connection) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    // The one that waited may have given up meanwhile: then there is nobody to carry to.
    ws.on_upgrade(move |socket| async move { drop(arrive.send(socket)) })
}

/// Carries the binary messages of each to the other until either ends, and then ends both.
async fn carry(one: WebSocket, other: WebSocket) {
    async fn forward(
        mut from: impl Stream<Item = Result<Message, axum::Error>> + Unpin, mut to: impl Sink<Message> + Unpin,
    ) {
        while let Some(Ok(message)) = from.next().await {
            match message {
                Message::Binary(_) => {
                    if to.send(message).await.is_err() {
                        break;
                    }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
        // Whoever is on the far side is told, so it does not wait out its own silence.
        let _ = to.close().await;
    }
    let (one_sink, one_stream) = one.split();
    let (other_sink, other_stream) = other.split();
    tokio::select! {
        () = forward(one_stream, other_sink) => {}
        () = forward(other_stream, one_sink) => {}
    }
}

/// A connection to the relay as one stream of bytes, a binary message a chunk. The connection is given up when
/// the stream is dropped or ends, or what is returned beside it is aborted, and the stream ends when the
/// connection does.
async fn meet(url: String) -> std::io::Result<(DuplexStream, tokio::task::AbortHandle)> {
    let (socket, _) = tokio_tungstenite::connect_async(url).await.map_err(std::io::Error::other)?;
    let (near, far) = tokio::io::duplex(4 * CHUNK);
    let carrying = tokio::spawn(async move {
        let (mut sink, mut stream) = socket.split();
        let (mut reader, mut writer) = tokio::io::split(far);
        let mut chunk = vec![0; CHUNK];
        loop {
            tokio::select! {
                read = reader.read(&mut chunk) => match read {
                    Ok(read) if read > 0 => {
                        if sink.send(tungstenite::Message::Binary(chunk[..read].to_vec().into())).await.is_err() {
                            break;
                        }
                    }
                    _ => break,
                },
                message = stream.next() => match message {
                    Some(Ok(tungstenite::Message::Binary(bytes))) => {
                        if writer.write_all(&bytes).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(tungstenite::Message::Close(_)) | Err(_)) | None => break,
                    Some(Ok(_)) => {}
                },
            }
        }
        let _ = sink.close().await;
    });
    Ok((near, carrying.abort_handle()))
}

/// Comes to `relay` for the machine with this fingerprint. The stream is the one that machine would have been
/// reached over directly: TLS is still to be spoken on it. Aborting what comes with it leaves the relay.
pub(crate) async fn join_relay(
    relay: &str, machine: &str,
) -> std::io::Result<(DuplexStream, tokio::task::AbortHandle)> {
    meet(format!("{relay}/v1/join?machine={machine}")).await
}

/// Stands at `relay` as the machine with this fingerprint, for as long as the future is polled, and gives
/// `arrived` each connection that comes for it. `prove` answers the relay's word with the machine's certificate
/// and signature. It says it is there every `keepalive`, and comes again after `retry` when the relay is not
/// reached or goes silent.
pub(crate) async fn stand(
    relay: String, machine: String, keepalive: Duration, retry: Duration,
    prove: impl Fn(&str) -> Result<Value, String> + Send + 'static,
    arrived: impl Fn(DuplexStream) + Clone + Send + 'static,
) {
    loop {
        match tokio_tungstenite::connect_async(format!("{relay}/v1/host?machine={machine}")).await {
            Ok((socket, _)) => {
                log::info!("standing at the relay {relay}");
                let (mut sink, mut stream) = socket.split();
                let mut beat = tokio::time::interval(keepalive);
                let mut heard = Instant::now();
                loop {
                    tokio::select! {
                        _ = beat.tick() => {
                            if heard.elapsed() > keepalive * 3 || sink.send(tungstenite::Message::Ping(Vec::new().into())).await.is_err() {
                                break;
                            }
                        }
                        message = stream.next() => match message {
                            Some(Ok(tungstenite::Message::Text(told))) => {
                                heard = Instant::now();
                                let Ok(told) = serde_json::from_str::<Value>(&told) else { continue };
                                if let Some(word) = told.get("prove").and_then(Value::as_str) {
                                    let proof = match prove(word) {
                                        Ok(proof) => proof,
                                        Err(error) => return log::error!("relay {relay}: {error}"),
                                    };
                                    if sink.send(tungstenite::Message::Text(proof.to_string().into())).await.is_err() {
                                        break;
                                    }
                                    continue;
                                }
                                let Some(connection) = told.get("connection").and_then(Value::as_str) else { continue };
                                let (url, arrived) = (format!("{relay}/v1/accept?connection={connection}"), arrived.clone());
                                tokio::spawn(async move {
                                    match meet(url).await {
                                        Ok((stream, _)) => arrived(stream),
                                        Err(error) => log::debug!("relay: accept: {error}"),
                                    }
                                });
                            }
                            Some(Ok(tungstenite::Message::Close(_)) | Err(_)) | None => break,
                            Some(Ok(_)) => heard = Instant::now(),
                        },
                    }
                }
                log::warn!("no longer at the relay {relay}");
            }
            Err(error) => log::debug!("relay {relay}: {error}"),
        }
        tokio::time::sleep(retry).await;
    }
}
