//! ACP for other machines, over WebSocket: the accepting side mounted at `/acp`, and the dialing
//! side as something the Runtime can hold like an agent of its own.
//!
//! A connection carries one link line a text message (`alwith_runtime_core::LinkHost`), so a link
//! outlives the connections it runs over. The handshake names the protocol and the token the same
//! way the Runtime's own protocol does: `Sec-WebSocket-Protocol: alwith-acp-link-v1,
//! alwith-auth.<token>`. Whatever follows `?` in the URL goes to [`AcpAccess::grant`] as it is.
//!
//! Behind a gateway the route is served as it is and the gateway's certificate is the public kind.
//! A machine reached directly presents a certificate of its own ([`AcpIdentity`]), and the other
//! side is told its fingerprint with the token ([`pinned`]). When the two do not reach each other they meet at
//! a relay ([`crate::relay`]) and speak that same TLS through it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use alwith_runtime_core::{
    AcpGrant, AgentMetadata, AgentStream, LINK_OUTBOX_BYTES, LINK_RETRY, LinkDial, LinkHost, LinkReader, LinkWriter,
    MAX_MESSAGE_BYTES, RunState, Runtime, RuntimeEvent, RuntimeEventSink, dial_link,
};
use async_trait::async_trait;
use axum::Router;
use axum::extract::ws::{Message, WebSocketUpgrade};
use axum::extract::{RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::get;
use futures_util::{Sink, SinkExt, Stream, StreamExt};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::service::TowerToHyperService;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncWriteExt, DuplexStream};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_util::codec::{FramedRead, LinesCodec};

use crate::AUTH_PREFIX;

pub const ACP_PROTOCOL: &str = "alwith-acp-link-v1";
/// How often each side of a connection says it is still there. A side that hears nothing for three
/// of these gives the connection up; the link goes on over the next one.
pub const ACP_KEEPALIVE: Duration = Duration::from_secs(15);

/// How long a connection may take to finish its TLS handshake.
const HANDSHAKE: Duration = Duration::from_secs(10);

/// How long a machine that is also met at a relay is tried directly first.
const DIRECT: Duration = Duration::from_secs(3);

/// A link line plus what WebSocket puts around it.
const MAX_FRAME_BYTES: usize = MAX_MESSAGE_BYTES + 64;

/// Who may reach what from another machine. The host decides; the protocol layer only asks.
#[async_trait]
pub trait AcpAccess: Send + Sync {
    /// The peer this token stands for, if it stands for one. Links belong to the peer.
    fn peer(&self, token: &str) -> Option<String>;
    /// What a new link of this peer reaches, asked once a link. `request` is what followed `?` in
    /// the URL the peer dialed. The agent named in the grant must be running when this returns.
    async fn grant(&self, peer: &str, link: u64, request: &str) -> Result<AcpGrant, String>;
    /// A session of this peer needs it, or finished, while its link had no connection. The notice is for the
    /// peer's own devices and says nothing of the session: it is safe to hand to a push service. Called from
    /// where the Runtime publishes; it must not wait.
    fn unattended(&self, _peer: &str, _notice: AcpNotice) {}
}

/// What can be said outside a connection about a session that wants its holder.
#[derive(Clone, Debug, PartialEq)]
pub struct AcpNotice {
    /// Trades for the session inside the connection (`ATTENTION_SESSION_METHOD`), once. Random; names nothing.
    pub token: String,
    /// `requires_action` or `done`.
    pub state: RunState,
}

/// Watches one link's sessions for the moments they want a holder who is not connected.
struct Unattended {
    peer: String,
    holder: String,
    connected: tokio::sync::watch::Receiver<bool>,
    access: Arc<dyn AcpAccess>,
    tokens: Arc<Mutex<HashMap<String, String>>>,
    /// The version of each session's state a notice already went out for.
    noticed: Mutex<HashMap<String, u64>>,
}

impl RuntimeEventSink for Unattended {
    fn publish(&self, event: RuntimeEvent) {
        let RuntimeEvent::RunStates { sessions } = event else { return };
        if *self.connected.borrow() {
            return;
        }
        for state in sessions {
            if state.owner_id != self.holder || !matches!(state.state, RunState::RequiresAction | RunState::Done) {
                continue;
            }
            let mut noticed = self.noticed.lock().expect("noticed lock poisoned");
            if noticed.insert(state.session_id.clone(), state.version) == Some(state.version) {
                continue;
            }
            let token = uuid::Uuid::new_v4().to_string();
            self.tokens.lock().expect("tokens lock poisoned").insert(token.clone(), state.session_id);
            self.access.unattended(&self.peer, AcpNotice { token, state: state.state });
        }
    }
}

#[derive(Clone)]
pub struct AcpEntry {
    runtime: Arc<Runtime>,
    access: Arc<dyn AcpAccess>,
    links: Arc<LinkHost>,
    keepalive: Duration,
}

impl AcpEntry {
    pub fn new(
        runtime: Arc<Runtime>, access: Arc<dyn AcpAccess>, outbox_limit: usize, abandon_after: Duration,
        keepalive: Duration,
    ) -> Self {
        Self { runtime, access, links: LinkHost::new(outbox_limit, abandon_after), keepalive }
    }

    /// The links other machines have here: which there are, and whether each is connected.
    pub fn links(&self) -> &Arc<LinkHost> {
        &self.links
    }

    /// The route to merge into the host's router.
    pub fn router(self) -> Router {
        Router::new().route("/acp", get(upgrade)).with_state(self)
    }

    /// Ends every link here: the other sides see their agents end.
    pub fn end_links(&self) {
        self.links.end_all();
    }

    /// The route over TLS on `listener`, presenting `identity`, until `stopped` completes. Connections that
    /// are open then go on; their links end with [`AcpEntry::end_links`].
    pub fn serve_tls(
        self, listener: TcpListener, identity: &AcpIdentity, stopped: impl Future<Output = ()> + Send + 'static,
    ) -> Result<impl Future<Output = ()> + Send + 'static, String> {
        let acceptor = identity.acceptor()?;
        let router = self.router();
        Ok(async move {
            tokio::pin!(stopped);
            loop {
                let socket = tokio::select! {
                    accepted = listener.accept() => match accepted {
                        Ok((socket, _)) => socket,
                        Err(error) => {
                            // Out of descriptors, mostly: the next accept would fail the same way at once.
                            log::warn!("Runtime ACP: accept: {error}");
                            tokio::time::sleep(Duration::from_secs(1)).await;
                            continue;
                        }
                    },
                    _ = &mut stopped => break,
                };
                tokio::spawn(secured(acceptor.clone(), router.clone(), socket));
            }
        })
    }

    /// The route for the machines that do not reach this one: it stands at `relay` under the fingerprint of
    /// `identity` for as long as the future is polled, and serves each connection that comes there as it
    /// serves one that came to its own address, presenting the same certificate.
    pub fn serve_relayed(
        self, relay: String, identity: &AcpIdentity,
    ) -> Result<impl Future<Output = ()> + Send + 'static, String> {
        let (acceptor, fingerprint) = (identity.acceptor()?, identity.fingerprint()?);
        let router = self.router();
        Ok(crate::relay::stand(relay, fingerprint, ACP_KEEPALIVE, LINK_RETRY, move |stream| {
            drop(tokio::spawn(secured(acceptor.clone(), router.clone(), stream)))
        }))
    }
}

/// Serves the route to one connection, once it has spoken TLS.
async fn secured<S>(acceptor: tokio_rustls::TlsAcceptor, router: Router, socket: S)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let Ok(Ok(secured)) = tokio::time::timeout(HANDSHAKE, acceptor.accept(socket)).await else {
        return;
    };
    let served = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
        .serve_connection_with_upgrades(TokioIo::new(secured), TowerToHyperService::new(router))
        .await;
    if let Err(error) = served {
        log::debug!("Runtime ACP: connection: {error}");
    }
}

/// The certificate an address of this machine's own presents. No authority vouches for it: whoever lets the
/// other side in tells it the fingerprint, along with the token.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AcpIdentity {
    /// PEM.
    pub certificate: String,
    /// PEM. As secret as the token.
    pub key: String,
}

impl AcpIdentity {
    pub fn generate() -> Result<Self, String> {
        let certified = rcgen::generate_simple_self_signed(vec!["alwith-runtime".to_string()])
            .map_err(|error| format!("certificate: {error}"))?;
        Ok(Self { certificate: certified.cert.pem(), key: certified.signing_key.serialize_pem() })
    }

    fn certificate(&self) -> Result<CertificateDer<'static>, String> {
        CertificateDer::from_pem_slice(self.certificate.as_bytes()).map_err(|error| format!("certificate: {error}"))
    }

    /// What the other side checks the certificate against: its SHA-256, in hex.
    pub fn fingerprint(&self) -> Result<String, String> {
        Ok(hex::encode(Sha256::digest(self.certificate()?)))
    }

    fn acceptor(&self) -> Result<tokio_rustls::TlsAcceptor, String> {
        let key = PrivateKeyDer::from_pem_slice(self.key.as_bytes()).map_err(|error| format!("key: {error}"))?;
        let config =
            rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
                .with_safe_default_protocol_versions()
                .map_err(|error| error.to_string())?
                .with_no_client_auth()
                .with_single_cert(vec![self.certificate()?], key)
                .map_err(|error| error.to_string())?;
        Ok(tokio_rustls::TlsAcceptor::from(Arc::new(config)))
    }
}

/// Accepts the one certificate it was told of, and that the other side holds its key.
#[derive(Debug)]
struct Pinned {
    fingerprint: Vec<u8>,
    algorithms: rustls::crypto::WebPkiSupportedAlgorithms,
}

impl rustls::client::danger::ServerCertVerifier for Pinned {
    fn verify_server_cert(
        &self, end_entity: &CertificateDer<'_>, _intermediates: &[CertificateDer<'_>], _server_name: &ServerName<'_>,
        _ocsp_response: &[u8], _now: UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        if Sha256::digest(end_entity).as_slice() == self.fingerprint {
            Ok(rustls::client::danger::ServerCertVerified::assertion())
        } else {
            Err(rustls::Error::InvalidCertificate(rustls::CertificateError::ApplicationVerificationFailure))
        }
    }

    fn verify_tls12_signature(
        &self, message: &[u8], certificate: &CertificateDer<'_>, signature: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, certificate, signature, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self, message: &[u8], certificate: &CertificateDer<'_>, signature: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, certificate, signature, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

/// For [`dial_ws`]: trusts the certificate with this fingerprint ([`AcpIdentity::fingerprint`]) and no other,
/// whatever name it carries.
pub fn pinned(fingerprint: &str) -> Result<Arc<rustls::ClientConfig>, String> {
    let fingerprint = hex::decode(fingerprint).map_err(|error| format!("fingerprint: {error}"))?;
    if fingerprint.len() != 32 {
        return Err("fingerprint: not a SHA-256".into());
    }
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let algorithms = provider.signature_verification_algorithms;
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|error| error.to_string())?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(Pinned { fingerprint, algorithms }))
        .with_no_client_auth();
    Ok(Arc::new(config))
}

async fn upgrade(
    websocket: WebSocketUpgrade, headers: HeaderMap, RawQuery(request): RawQuery, State(entry): State<AcpEntry>,
) -> Result<Response, StatusCode> {
    let protocols = headers
        .get("sec-websocket-protocol")
        .and_then(|header| header.to_str().ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let mut protocols = protocols.split(',').map(str::trim);
    if !protocols.clone().any(|protocol| protocol == ACP_PROTOCOL) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let peer = protocols
        .find_map(|protocol| protocol.strip_prefix(AUTH_PREFIX))
        .and_then(|token| entry.access.peer(token))
        .ok_or(StatusCode::UNAUTHORIZED)?;
    Ok(websocket
        .max_message_size(MAX_FRAME_BYTES)
        .max_frame_size(MAX_FRAME_BYTES)
        .protocols([ACP_PROTOCOL])
        .on_upgrade(move |socket| async move {
            let (reader, writer) = carry(
                socket,
                entry.keepalive,
                Message::from,
                || Message::Ping(Vec::new().into()),
                |message| match message {
                    Message::Text(text) => Heard::Line(text.to_string()),
                    Message::Close(_) => Heard::Close,
                    _ => Heard::Alive,
                },
            );
            let opening = entry.clone();
            let owner = peer.clone();
            let accepted = entry
                .links
                .accept(&peer, reader, writer, move |link, stream, connected| {
                    tokio::spawn(async move {
                        let mut grant = match opening.access.grant(&owner, link, &request.unwrap_or_default()).await {
                            Ok(grant) => grant,
                            // Dropping the stream ends the link, which is how the other side hears of it.
                            Err(error) => return log::error!("Runtime ACP: link {link} of {owner} refused: {error}"),
                        };
                        let tokens = Arc::new(Mutex::new(HashMap::new()));
                        let traded = Arc::clone(&tokens);
                        grant.attention =
                            Some(Arc::new(move |token| traded.lock().expect("tokens lock poisoned").remove(token)));
                        let unattended: Arc<dyn RuntimeEventSink> = Arc::new(Unattended {
                            peer: owner.clone(),
                            holder: grant.holder.clone(),
                            connected,
                            access: Arc::clone(&opening.access),
                            tokens,
                            noticed: Mutex::new(HashMap::new()),
                        });
                        let sink_id = opening.runtime.add_sink(&unattended);
                        let (input, output) = tokio::io::split(stream);
                        let served = opening.runtime.serve_acp(grant, input, output).await;
                        opening.runtime.remove_sink(sink_id);
                        if let Err(error) = served {
                            log::warn!("Runtime ACP: link {link} of {owner}: {error}");
                        }
                    });
                })
                .await;
            if let Err(error) = accepted {
                log::warn!("Runtime ACP: connection of {peer}: {error}");
            }
        }))
}

enum Heard {
    Line(String),
    Close,
    /// Anything else the other side sent: it is there.
    Alive,
}

/// A WebSocket as the two byte streams a link runs over, one text message a line. The socket is
/// given up when either stream is dropped, when the other side closes it, or when it stays silent.
fn carry<S, M, E>(
    socket: S, keepalive: Duration, line: fn(String) -> M, ping: fn() -> M, heard: fn(M) -> Heard,
) -> (LinkReader, LinkWriter)
where
    S: Stream<Item = Result<M, E>> + Sink<M> + Send + 'static,
    M: Send + 'static,
    E: Send + 'static,
{
    let (near, far): (DuplexStream, DuplexStream) = tokio::io::duplex(256 * 1024);
    tokio::spawn(async move {
        let (mut sink, mut stream) = socket.split();
        let (far_read, mut far_write) = tokio::io::split(far);
        let mut lines = FramedRead::new(far_read, LinesCodec::new_with_max_length(MAX_FRAME_BYTES));
        let silence = keepalive * 3;
        let mut tick = tokio::time::interval(keepalive);
        let mut last_heard = tokio::time::Instant::now();
        loop {
            // A send the other side never takes must not keep this side from noticing the silence.
            let outgoing = tokio::select! {
                next = lines.next() => match next {
                    Some(Ok(next)) => line(next),
                    _ => break,
                },
                message = stream.next() => {
                    let Some(Ok(message)) = message else { break };
                    last_heard = tokio::time::Instant::now();
                    match heard(message) {
                        Heard::Line(text) => {
                            if far_write.write_all(text.as_bytes()).await.is_err() || far_write.write_all(b"\n").await.is_err() {
                                break;
                            }
                        }
                        Heard::Close => break,
                        Heard::Alive => {}
                    }
                    continue;
                }
                _ = tick.tick() => {
                    if last_heard.elapsed() > silence {
                        break;
                    }
                    ping()
                }
            };
            if !matches!(tokio::time::timeout(silence, sink.send(outgoing)).await, Ok(Ok(()))) {
                break;
            }
        }
        let _ = tokio::time::timeout(keepalive, sink.close()).await;
    });
    let (reader, writer) = tokio::io::split(near);
    (Box::new(reader), Box::new(writer))
}

/// A relay a machine is also met at, and the fingerprint it stands there under.
#[derive(Clone, Debug)]
pub struct Relayed {
    pub relay: String,
    pub machine: String,
}

/// How to reach a Runtime that serves ACP at `url` (`ws://` or `wss://`, with `/acp` and whatever
/// the other side's grant reads after `?`). `tls` replaces the public certificate roots, for an
/// address that presents a certificate of its own. A machine that is also met at a relay is tried at its
/// address first, each time, and met at the relay when the address is not reached: it presents its
/// certificate there as it does at its address, so `tls` trusts it either way. A connection through the
/// relay is given up once the machine answers at the address again, which is asked every two `keepalive`s,
/// so the link goes on over the address.
pub fn dial_ws(
    url: String, token: String, tls: Option<Arc<rustls::ClientConfig>>, relayed: Option<Relayed>, keepalive: Duration,
) -> LinkDial {
    Arc::new(move || {
        let (url, token, tls, relayed) = (url.clone(), token.clone(), tls.clone(), relayed.clone());
        Box::pin(async move {
            let mut request = url.into_client_request().map_err(std::io::Error::other)?;
            let protocols = format!("{ACP_PROTOCOL}, {AUTH_PREFIX}{token}").parse().map_err(std::io::Error::other)?;
            request.headers_mut().insert("sec-websocket-protocol", protocols);
            let limits = tungstenite::protocol::WebSocketConfig::default()
                .max_message_size(Some(MAX_FRAME_BYTES))
                .max_frame_size(Some(MAX_FRAME_BYTES));
            let connector = tls.clone().map(tokio_tungstenite::Connector::Rustls);
            let direct =
                tokio_tungstenite::connect_async_tls_with_config(request.clone(), Some(limits), false, connector);
            let Some(Relayed { relay, machine }) = relayed else {
                let (socket, _) = direct.await.map_err(std::io::Error::other)?;
                return Ok(carried(socket, keepalive));
            };
            if let Ok(Ok((socket, _))) = tokio::time::timeout(DIRECT, direct).await {
                return Ok(carried(socket, keepalive));
            }
            let tls =
                tls.ok_or_else(|| std::io::Error::other("a machine met at a relay is trusted by its fingerprint"))?;
            // An IPv6 address is written between brackets in a URL, and without them as a name.
            let host = request.uri().host().unwrap_or_default().to_string();
            let address = format!("{host}:{}", request.uri().port_u16().unwrap_or(443));
            let name = host.trim_start_matches('[').trim_end_matches(']').to_string();
            let name = ServerName::try_from(name).map_err(std::io::Error::other)?;
            let (stream, met) = crate::relay::join_relay(&relay, &machine).await?;
            // The address answers when it is the machine that does: something else may listen there, on
            // another network, and would be left for the relay again at once.
            let (connector, named) = (tokio_rustls::TlsConnector::from(tls.clone()), name.clone());
            tokio::spawn(async move {
                while !met.is_finished() {
                    tokio::time::sleep(keepalive * 2).await;
                    let answers = async {
                        let socket = tokio::net::TcpStream::connect(&address).await.ok()?;
                        connector.connect(named.clone(), socket).await.ok()
                    };
                    if let Ok(Some(_)) = tokio::time::timeout(DIRECT, answers).await {
                        met.abort();
                    }
                }
            });
            let secured = tokio::time::timeout(HANDSHAKE, tokio_rustls::TlsConnector::from(tls).connect(name, stream))
                .await
                .map_err(std::io::Error::other)??;
            let (socket, _) = tokio_tungstenite::client_async_with_config(request, secured, Some(limits))
                .await
                .map_err(std::io::Error::other)?;
            Ok(carried(socket, keepalive))
        })
    })
}

/// A dialed WebSocket as the two byte streams of a link.
fn carried<S>(socket: tokio_tungstenite::WebSocketStream<S>, keepalive: Duration) -> (LinkReader, LinkWriter)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    carry(
        socket,
        keepalive,
        |line| tungstenite::Message::Text(line.into()),
        || tungstenite::Message::Ping(Vec::new().into()),
        |message| match message {
            tungstenite::Message::Text(text) => Heard::Line(text.to_string()),
            tungstenite::Message::Close(_) => Heard::Close,
            _ => Heard::Alive,
        },
    )
}

/// The `launch` of an agent on another machine. The labels are for the run state, as they are for a process.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RemoteParams {
    remote: RemoteAddress,
    #[serde(default)]
    engine: String,
    #[serde(default)]
    provider: String,
    provider_revision: Option<u64>,
    #[serde(default)]
    model: String,
    #[serde(default)]
    connection: String,
}

#[derive(Debug, Deserialize)]
struct RemoteAddress {
    url: String,
    token: String,
    /// The certificate the address presents, when it is a machine's own and no authority's.
    fingerprint: Option<String>,
    /// A relay the machine is also met at, under that fingerprint.
    relay: Option<String>,
}

/// The agent a `launch` with `remote` names: one on another machine, held over a link that is restored when it
/// breaks. `None` for a `launch` without `remote`. Every host answers its launcher's `connect` with this, so a
/// desktop and a phone reach another machine the same way.
pub fn remote_agent(owner_id: &str, launch: &Value) -> Result<Option<(AgentStream, AgentMetadata)>, String> {
    if launch.get("remote").is_none() {
        return Ok(None);
    }
    let params: RemoteParams =
        serde_json::from_value(launch.clone()).map_err(|error| format!("start params: {error}"))?;
    let trusted = params.remote.fingerprint.as_deref().map(pinned).transpose()?;
    let relayed = match (params.remote.relay, &params.remote.fingerprint) {
        (Some(relay), Some(machine)) => Some(Relayed { relay, machine: machine.clone() }),
        (Some(_), None) => return Err("start params: a machine met at a relay is named by its fingerprint".into()),
        (None, _) => None,
    };
    let dial = dial_ws(params.remote.url, params.remote.token, trusted, relayed, ACP_KEEPALIVE);
    let (stream, _) = dial_link(dial, LINK_RETRY, LINK_OUTBOX_BYTES);
    Ok(Some((
        stream,
        AgentMetadata {
            owner_id: owner_id.to_string(),
            engine: params.engine,
            provider: params.provider,
            provider_revision: params.provider_revision,
            model: params.model,
            connection: params.connection,
        },
    )))
}

#[cfg(test)]
mod tests {
    use alwith_runtime_core::{
        ATTENTION_SESSION_METHOD, AgentMetadata, AttentionStore, Journal, LINK_ABANDONED_AFTER, LINK_OUTBOX_BYTES,
        dial_link,
    };
    use serde_json::json;
    use tokio::net::TcpListener;
    use tokio::process::Command;

    use super::*;

    fn runtime() -> Arc<Runtime> {
        let root = tempfile::tempdir().unwrap().keep();
        Arc::new(Runtime::with_storage(
            Journal::open(root.join("sessions")).unwrap(),
            AttentionStore::open(root).unwrap(),
        ))
    }

    fn metadata(owner_id: &str) -> AgentMetadata {
        AgentMetadata {
            owner_id: owner_id.into(),
            engine: "codex".into(),
            provider: "test".into(),
            provider_revision: None,
            model: "test".into(),
            connection: "test".into(),
        }
    }

    /// Lets in whoever knows the word, and writes down what each new link asked for.
    struct OneWord {
        asked: Mutex<Vec<(String, u64, String)>>,
        notices: tokio::sync::mpsc::UnboundedSender<(String, AcpNotice)>,
    }

    #[async_trait]
    impl AcpAccess for OneWord {
        fn peer(&self, token: &str) -> Option<String> {
            (token == "word").then(|| "friend".to_string())
        }

        async fn grant(&self, peer: &str, link: u64, request: &str) -> Result<AcpGrant, String> {
            self.asked.lock().unwrap().push((peer.into(), link, request.into()));
            Ok(AcpGrant::new("agent", format!("{peer}:{link}")))
        }

        fn unattended(&self, peer: &str, notice: AcpNotice) {
            self.notices.send((peer.into(), notice)).unwrap();
        }
    }

    /// A Runtime with one agent, serving ACP on a port of this machine. Returns the port.
    async fn serving(keepalive: Duration) -> (Arc<Runtime>, Arc<OneWord>, u16) {
        let (host, access, port, _, _) = serving_with_notices(keepalive).await;
        (host, access, port)
    }

    type Notices = tokio::sync::mpsc::UnboundedReceiver<(String, AcpNotice)>;

    async fn serving_with_notices(keepalive: Duration) -> (Arc<Runtime>, Arc<OneWord>, u16, AcpEntry, Notices) {
        let host = runtime();
        let mut command = Command::new(alwith_runtime_fixture::agent());
        command.arg("link");
        host.start("agent".into(), metadata("window"), &mut command).await.unwrap();
        let (notices, noticed) = tokio::sync::mpsc::unbounded_channel();
        let access = Arc::new(OneWord { asked: Mutex::new(Vec::new()), notices });
        let entry =
            AcpEntry::new(Arc::clone(&host), access.clone(), LINK_OUTBOX_BYTES, LINK_ABANDONED_AFTER, keepalive);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let router = entry.clone().router();
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        (host, access, port, entry, noticed)
    }

    async fn drive(client: &Arc<Runtime>, dial: LinkDial) -> serde_json::Value {
        let (stream, _) = dial_link(dial, Duration::from_millis(20), LINK_OUTBOX_BYTES);
        client.start_stream("far".into(), metadata("app"), stream).await.unwrap();
        let opened = client.acp_request("far", "session/new", json!({"cwd":"/"}), None, "app").await.unwrap();
        let session_id = opened["sessionId"].as_str().unwrap().to_string();
        client
            .acp_request("far", "session/prompt", json!({"sessionId": session_id, "text": "hello"}), None, "app")
            .await
            .unwrap()
    }

    // A Runtime on one machine holds an agent of a Runtime on another, over a real socket.
    #[tokio::test]
    async fn a_runtime_reaches_another_over_websocket() {
        let (host, access, port) = serving(ACP_KEEPALIVE).await;
        let url = format!("ws://127.0.0.1:{port}/acp?project=demo");
        let answer = drive(&runtime(), dial_ws(url.clone(), "word".into(), None, None, ACP_KEEPALIVE)).await;
        assert_eq!(answer, json!({"heard":{"sessionId":"s1","text":"hello"}}));
        assert_eq!(*access.asked.lock().unwrap(), vec![("friend".to_string(), 1, "project=demo".to_string())]);
        let holder = host.run_states().into_iter().find(|state| state.session_id == "s1").unwrap().owner_id;
        assert_eq!(holder, "friend:1");

        // Without the word there is no connection at all.
        assert!(dial_ws(url, "guess".into(), None, None, ACP_KEEPALIVE)().await.is_err());
    }

    // Nothing here is a process: the agent lives inside the Runtime that hosts it, as it does on a phone. The other
    // Runtime reaches it over a socket all the same. This is the test a device without child processes can run.
    #[tokio::test]
    async fn an_agent_inside_its_host_is_reached_from_another_runtime() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let host = runtime();
        let (to_agent, agent_reads) = tokio::io::duplex(64 * 1024);
        let (mut agent_writes, from_agent) = tokio::io::duplex(64 * 1024);
        tokio::spawn(async move {
            let mut lines = BufReader::new(agent_reads).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let frame: serde_json::Value = serde_json::from_str(&line).unwrap();
                let result = match frame["method"].as_str() {
                    Some("session/new") => json!({"sessionId":"s1"}),
                    Some(_) if !frame["id"].is_null() => json!({"heard": frame["params"]}),
                    _ => continue,
                };
                let answer = json!({"jsonrpc":"2.0","id":frame["id"],"result":result});
                agent_writes.write_all(format!("{answer}\n").as_bytes()).await.unwrap();
            }
        });
        let stream = alwith_runtime_core::AgentStream {
            input: Box::new(to_agent),
            output: Box::new(from_agent),
            stop: Box::new(|| Ok(())),
            connected: None,
        };
        host.start_stream("agent".into(), metadata("window"), stream).await.unwrap();
        let (notices, _noticed) = tokio::sync::mpsc::unbounded_channel();
        let access = Arc::new(OneWord { asked: Mutex::new(Vec::new()), notices });
        let entry = AcpEntry::new(Arc::clone(&host), access, LINK_OUTBOX_BYTES, LINK_ABANDONED_AFTER, ACP_KEEPALIVE);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://127.0.0.1:{}/acp", listener.local_addr().unwrap().port());
        tokio::spawn(async move { axum::serve(listener, entry.router()).await.unwrap() });

        let answer = drive(&runtime(), dial_ws(url, "word".into(), None, None, ACP_KEEPALIVE)).await;
        assert_eq!(answer, json!({"heard":{"sessionId":"s1","text":"hello"}}));
        let holder = host.run_states().into_iter().find(|state| state.session_id == "s1").unwrap().owner_id;
        assert_eq!(holder, "friend:1");
    }

    // A session asks for its holder while the holder has no connection: a notice goes out that names nothing. Back
    // on the connection the request is there, and the notice's token says which session it was, once.
    #[tokio::test]
    async fn a_session_that_wants_an_absent_holder_sends_a_notice_that_names_nothing() {
        let (host, _access, port, entry, mut notices) = serving_with_notices(ACP_KEEPALIVE).await;
        // A network the test can take away: every connection goes through a relay that can be stopped.
        let through = dial_ws(format!("ws://127.0.0.1:{port}/acp"), "word".into(), None, None, ACP_KEEPALIVE);
        let down = Arc::new(tokio::sync::watch::channel(false).0);
        let relays = Arc::new(Mutex::new(Vec::new()));
        let dial: LinkDial = {
            let (down, relays) = (Arc::clone(&down), Arc::clone(&relays));
            Arc::new(move || {
                let (through, down, relays) = (Arc::clone(&through), Arc::clone(&down), Arc::clone(&relays));
                Box::pin(async move {
                    if *down.borrow() {
                        return Err(std::io::ErrorKind::ConnectionRefused.into());
                    }
                    let (reader, writer) = through().await?;
                    let (near, relay) = tokio::io::duplex(64 * 1024);
                    relays.lock().unwrap().push(tokio::spawn(async move {
                        let mut far = tokio::io::join(reader, writer);
                        let mut relay = relay;
                        let _ = tokio::io::copy_bidirectional(&mut relay, &mut far).await;
                    }));
                    let (reader, writer) = tokio::io::split(near);
                    Ok((Box::new(reader) as LinkReader, Box::new(writer) as LinkWriter))
                })
            })
        };
        let client = runtime();
        let (stream, mut connected) = dial_link(dial, Duration::from_millis(20), LINK_OUTBOX_BYTES);
        client.start_stream("far".into(), metadata("app"), stream).await.unwrap();
        client.acp_request("far", "session/new", json!({"cwd":"/"}), None, "app").await.unwrap();
        // Asked while connected, the holder hears it on the connection and no notice is due.
        host.acp_notify("agent", "_test/ask", json!({"sessionId":"s1"})).await.unwrap();
        while client.pending_agent_requests("s1").is_empty() {
            tokio::task::yield_now().await;
        }
        client.acp_respond("far", json!("ask-s1"), Some(json!({})), None).await.unwrap();
        while !host.pending_agent_requests("s1").is_empty() {
            tokio::task::yield_now().await;
        }
        assert!(notices.try_recv().is_err());

        down.send_replace(true);
        for relay in relays.lock().unwrap().drain(..) {
            relay.abort();
        }
        connected.wait_for(|connected| !connected).await.unwrap();
        while entry.links().is_connected("friend", 1) != Some(false) {
            tokio::task::yield_now().await;
        }
        host.acp_notify("agent", "_test/ask", json!({"sessionId":"s1"})).await.unwrap();
        let (peer, notice) = tokio::time::timeout(Duration::from_secs(10), notices.recv()).await.unwrap().unwrap();
        assert_eq!((peer.as_str(), notice.state), ("friend", RunState::RequiresAction));
        assert!(!notice.token.contains("s1"));

        down.send_replace(false);
        while client.pending_agent_requests("s1").is_empty() {
            tokio::task::yield_now().await;
        }
        let about =
            client.acp_request("far", ATTENTION_SESSION_METHOD, json!({"token": notice.token}), None, "app").await;
        assert_eq!(about.unwrap(), json!({"sessionId":"s1"}));
        let again =
            client.acp_request("far", ATTENTION_SESSION_METHOD, json!({"token": notice.token}), None, "app").await;
        assert!(again.is_err());
        assert!(notices.try_recv().is_err());
    }

    // The same over TLS, to an address that presents a certificate the dialing side was told to trust.
    #[tokio::test]
    async fn a_runtime_reaches_another_over_tls() {
        let (_host, _access, port) = serving(ACP_KEEPALIVE).await;
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let certificate = certified.cert.der().clone();
        let key = rustls::pki_types::PrivateKeyDer::try_from(certified.signing_key.serialize_der()).unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let server = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![certificate.clone()], key)
            .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tls_port = listener.local_addr().unwrap().port();
        // TLS ends in front of the Runtime, as it does behind any gateway.
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let Ok(mut secured) = acceptor.accept(socket).await else { return };
                    let mut plain = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                    let _ = tokio::io::copy_bidirectional(&mut secured, &mut plain).await;
                });
            }
        });
        let mut roots = rustls::RootCertStore::empty();
        roots.add(certificate).unwrap();
        let trusting = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let trusting = Arc::new(trusting);
        let url = format!("wss://localhost:{tls_port}/acp");
        let answer = drive(&runtime(), dial_ws(url.clone(), "word".into(), Some(trusting), None, ACP_KEEPALIVE)).await;
        assert_eq!(answer, json!({"heard":{"sessionId":"s1","text":"hello"}}));

        // A certificate nobody vouched for is refused.
        assert!(dial_ws(url, "word".into(), None, None, ACP_KEEPALIVE)().await.is_err());
    }

    // A machine reached directly: the entry serves TLS itself with a certificate of its own, and the other side
    // trusts that one certificate by its fingerprint. Ending the links ends the agent the other side holds.
    #[tokio::test]
    async fn a_machine_serves_tls_itself_and_is_trusted_by_fingerprint() {
        let (_host, _access, _port, entry, _notices) = serving_with_notices(ACP_KEEPALIVE).await;
        let identity = AcpIdentity::generate().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("wss://127.0.0.1:{}/acp", listener.local_addr().unwrap().port());
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let serving = entry.clone().serve_tls(listener, &identity, async { drop(stopped.await) }).unwrap();
        let serving = tokio::spawn(serving);

        let trusting = pinned(&identity.fingerprint().unwrap()).unwrap();
        let client = runtime();
        let answer =
            drive(&client, dial_ws(url.clone(), "word".into(), Some(trusting.clone()), None, ACP_KEEPALIVE)).await;
        assert_eq!(answer, json!({"heard":{"sessionId":"s1","text":"hello"}}));

        // Another certificate at the same address, or no word about any, is refused.
        let other = pinned(&AcpIdentity::generate().unwrap().fingerprint().unwrap()).unwrap();
        assert!(dial_ws(url.clone(), "word".into(), Some(other), None, ACP_KEEPALIVE)().await.is_err());
        assert!(dial_ws(url.clone(), "word".into(), None, None, ACP_KEEPALIVE)().await.is_err());
        assert!(pinned("abcd").is_err());

        stop.send(()).unwrap();
        serving.await.unwrap();
        entry.end_links();
        while !client.agent_snapshots().is_empty() {
            tokio::task::yield_now().await;
        }
        assert!(dial_ws(url, "word".into(), Some(trusting), None, ACP_KEEPALIVE)().await.is_err());
    }

    /// The relay ALwith's devices meet at, as far as these tests need it: each side is there under the name
    /// it came with, what it sends is handed as it was sent to whoever is there under the name it is `to`,
    /// and it is told when nobody is.
    fn mailbox() -> Router {
        type There = Arc<Mutex<HashMap<String, tokio::sync::mpsc::UnboundedSender<String>>>>;
        async fn device(
            upgrade: WebSocketUpgrade, axum::extract::Query(query): axum::extract::Query<HashMap<String, String>>,
            State(there): State<There>,
        ) -> axum::response::Response {
            let name = query["device"].clone();
            upgrade.on_upgrade(async move |socket| {
                let (mut sink, mut stream) = socket.split();
                let (mine, mut handed) = tokio::sync::mpsc::unbounded_channel::<String>();
                there.lock().unwrap().insert(name.clone(), mine.clone());
                loop {
                    tokio::select! {
                        text = handed.recv() => {
                            if sink.send(Message::Text(text.unwrap().into())).await.is_err() {
                                break;
                            }
                        }
                        message = stream.next() => {
                            let Some(Ok(message)) = message else { break };
                            let Message::Text(text) = message else { continue };
                            let to = serde_json::from_str::<Value>(&text).unwrap()["to"].as_str().unwrap().to_string();
                            let peer = there.lock().unwrap().get(&to).cloned();
                            if peer.is_none_or(|peer| peer.send(text.to_string()).is_err()) {
                                let _ = mine.send(json!({"type": "relay-error", "code": "peer-offline", "to": to}).to_string());
                            }
                        }
                    }
                }
                there.lock().unwrap().retain(|_, other| !other.same_channel(&mine));
            })
        }
        Router::new().route("/v1/ws", get(device)).with_state(There::default())
    }

    // A machine nobody reaches at its address is met at a relay: it is there under its fingerprint, and the
    // other side speaks to it the TLS it would have spoken directly, trusting the same certificate. Neither
    // another certificate nor a machine that is not there is let through.
    #[tokio::test]
    async fn a_machine_that_is_not_reached_is_met_at_a_relay() {
        let (_host, _access, _port, entry, _notices) = serving_with_notices(ACP_KEEPALIVE).await;
        let identity = AcpIdentity::generate().unwrap();
        let fingerprint = identity.fingerprint().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay = format!("ws://127.0.0.1:{}/v1/ws", listener.local_addr().unwrap().port());
        tokio::spawn(async move { axum::serve(listener, mailbox()).await.unwrap() });
        // An address nothing listens at: the listener that had it is gone.
        let nowhere = TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap().port();
        let url = format!("wss://127.0.0.1:{nowhere}/acp");
        let met = |machine: &str| Some(Relayed { relay: relay.clone(), machine: machine.to_string() });
        let trusting = pinned(&fingerprint).unwrap();

        // Before it stands there, nobody is at the relay under its name.
        assert!(
            dial_ws(url.clone(), "word".into(), Some(trusting.clone()), met(&fingerprint), ACP_KEEPALIVE)()
                .await
                .is_err()
        );

        let standing = tokio::spawn(entry.clone().serve_relayed(relay.clone(), &identity).unwrap());
        let client = runtime();
        let dial = dial_ws(url.clone(), "word".into(), Some(trusting.clone()), met(&fingerprint), ACP_KEEPALIVE);
        // It is there once the relay has it, which is after the first connection that finds it.
        while dial().await.is_err() {
            tokio::task::yield_now().await;
        }
        let answer = drive(&client, dial).await;
        assert_eq!(answer, json!({"heard":{"sessionId":"s1","text":"hello"}}));

        // The token is asked for through the relay as it is directly, and so is the certificate.
        assert!(
            dial_ws(url.clone(), "guess".into(), Some(trusting), met(&fingerprint), ACP_KEEPALIVE)().await.is_err()
        );
        let other = AcpIdentity::generate().unwrap().fingerprint().unwrap();
        assert!(
            dial_ws(url.clone(), "word".into(), Some(pinned(&other).unwrap()), met(&fingerprint), ACP_KEEPALIVE)()
                .await
                .is_err()
        );
        assert!(
            dial_ws(url.clone(), "word".into(), Some(pinned(&other).unwrap()), met(&other), ACP_KEEPALIVE)()
                .await
                .is_err()
        );
        standing.abort();

        // Whoever takes this machine's name at the relay without its key is not taken for it.
        let taken =
            tokio::spawn(entry.clone().serve_relayed(relay.clone(), &AcpIdentity::generate().unwrap()).unwrap());
        let (_named, _) = tokio_tungstenite::connect_async(format!("{relay}?device={fingerprint}")).await.unwrap();
        assert!(
            dial_ws(url, "word".into(), Some(pinned(&fingerprint).unwrap()), met(&fingerprint), ACP_KEEPALIVE)()
                .await
                .is_err()
        );
        taken.abort();
    }

    // Far more than a window passes through the relay each way, whole and in order, though the side that
    // takes it is slow: the side that sends waits for what was taken.
    #[tokio::test]
    async fn what_passes_through_the_relay_waits_for_the_side_that_takes_it() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay = format!("ws://127.0.0.1:{}/v1/ws", listener.local_addr().unwrap().port());
        tokio::spawn(async move { axum::serve(listener, mailbox()).await.unwrap() });
        let (came, mut coming) = tokio::sync::mpsc::unbounded_channel();
        let standing = tokio::spawn(crate::relay::stand(
            relay.clone(),
            "machine".into(),
            ACP_KEEPALIVE,
            Duration::from_millis(10),
            move |stream| drop(came.send(stream)),
        ));
        let sent: Vec<u8> = (0..6_000_000u32).map(|at| (at % 251) as u8).collect();
        let (mut near, mut far) = loop {
            let (mut near, _) = crate::relay::join_relay(&relay, "machine").await.unwrap();
            near.write_all(&sent[..1]).await.unwrap();
            // The machine is there once the relay has it.
            if let Ok(Some(far)) = tokio::time::timeout(Duration::from_millis(200), coming.recv()).await {
                break (near, far);
            }
        };
        let writing = {
            let sent = sent.clone();
            tokio::spawn(async move {
                near.write_all(&sent[1..]).await.unwrap();
                let mut back = vec![0; sent.len()];
                near.read_exact(&mut back).await.unwrap();
                back
            })
        };
        let mut taken = vec![0; sent.len()];
        for part in taken.chunks_mut(500_000) {
            far.read_exact(part).await.unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(taken == sent);
        far.write_all(&taken).await.unwrap();
        assert!(writing.await.unwrap() == sent);
        standing.abort();
    }

    // A machine met at the relay because its address did not answer is reached at the address again once it
    // does: the connection through the relay is given up, and the next one needs no relay.
    #[tokio::test]
    async fn a_connection_through_the_relay_gives_way_to_the_address() {
        use tokio::io::AsyncReadExt;
        let keepalive = Duration::from_millis(100);
        let (_host, _access, _port, entry, _notices) = serving_with_notices(keepalive).await;
        let identity = AcpIdentity::generate().unwrap();
        let fingerprint = identity.fingerprint().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay = format!("ws://127.0.0.1:{}/v1/ws", listener.local_addr().unwrap().port());
        let relaying = tokio::spawn(async move { axum::serve(listener, mailbox()).await.unwrap() });
        let address = TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
        let standing = tokio::spawn(entry.clone().serve_relayed(relay.clone(), &identity).unwrap());
        let dial = dial_ws(
            format!("wss://{address}/acp"),
            "word".into(),
            Some(pinned(&fingerprint).unwrap()),
            Some(Relayed { relay, machine: fingerprint }),
            keepalive,
        );
        let (mut reader, _writer) = loop {
            match dial().await {
                Ok(link) => break link,
                Err(_) => tokio::task::yield_now().await,
            }
        };

        // The address answers now, and the connection through the relay ends by itself.
        let listener = TcpListener::bind(address).await.unwrap();
        tokio::spawn(entry.clone().serve_tls(listener, &identity, std::future::pending()).unwrap());
        let mut rest = Vec::new();
        tokio::time::timeout(Duration::from_secs(10), reader.read_to_end(&mut rest)).await.unwrap().unwrap();

        // With no relay left, the machine is reached all the same.
        standing.abort();
        relaying.abort();
        assert!(dial().await.is_ok());
    }

    // A connection whose other side has gone silent is given up; one that answers is kept.
    #[tokio::test]
    async fn a_silent_connection_is_given_up_and_a_live_one_kept() {
        let keepalive = Duration::from_millis(40);
        let (_host, _access, port) = serving(keepalive).await;
        let connect = || async {
            let mut request = format!("ws://127.0.0.1:{port}/acp").into_client_request().unwrap();
            let protocols = format!("{ACP_PROTOCOL}, {AUTH_PREFIX}word").parse().unwrap();
            request.headers_mut().insert("sec-websocket-protocol", protocols);
            tokio_tungstenite::connect_async(request).await.unwrap().0
        };
        // Answering pings is something a client does while it reads; this one does not read for a while.
        let mut silent = connect().await;
        let mut live = connect().await;
        let kept = tokio::time::timeout(keepalive * 12, async {
            loop {
                match live.next().await {
                    Some(Ok(tungstenite::Message::Ping(_))) => {}
                    other => break other.map(|message| message.map(|_| ())),
                }
            }
        })
        .await;
        assert!(kept.is_err(), "the live connection was closed: {kept:?}");
        let given_up = tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(Ok(tungstenite::Message::Ping(_))) = silent.next().await {}
        })
        .await;
        assert!(given_up.is_ok(), "the silent connection is still open");
    }
}
