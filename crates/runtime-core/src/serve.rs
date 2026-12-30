//! The ACP this Runtime offers to another machine. The other side speaks plain ACP, as if to the
//! agent itself; this side decides what it may reach: one agent, the sessions it opens there and
//! the directories it may open them in. The agent's process, its provider and its other sessions
//! stay with this machine.
//!
//! A connection that ends lets go of its sessions and nothing else: the agent runs on, a turn goes
//! on, and a request for permission waits for whoever holds the session next.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Weak};

use alwith_runtime_protocol::{PendingAgentRequest, ResponseError, RuntimeEvent};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, watch};

use crate::runtime::{AcpOutcome, Runtime, RuntimeEventSink};
use crate::{ProtocolFrame, oversized_envelope, protocol_lines};

/// Tells the other side whether it still holds a session it opened: `{ sessionId, held }`. Without
/// the hold it goes on seeing the session and can no longer write to it.
pub const SESSION_HOLD_METHOD: &str = "_alwith/session_hold";

/// Asks which session a notice was about: `{ token }` gives `{ sessionId }`, once. A notice sent while nobody was
/// connected names no session, only a token; this is where the token is traded in, inside the connection.
pub const ATTENTION_SESSION_METHOD: &str = "_alwith/attention_session";

/// Trades a notice's token for the session it was about.
pub type AttentionLookup = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// What one connection from another machine may reach.
#[derive(Clone)]
pub struct AcpGrant {
    /// The agent on this machine the connection speaks to.
    pub agent_id: String,
    /// The connection as a holder of sessions; no two connections share one.
    pub holder: String,
    /// The directories sessions may be opened in, and everything under them. Empty: anywhere.
    pub roots: Vec<PathBuf>,
    /// Where a session opens when the other machine names no directory: it knows none of this machine's.
    pub directory: Option<PathBuf>,
    /// The tokens of the notices this connection may trade in, if it was sent any.
    pub attention: Option<AttentionLookup>,
}

impl AcpGrant {
    /// The whole agent's reach of directories, and no notices.
    pub fn new(agent_id: impl Into<String>, holder: impl Into<String>) -> Self {
        Self { agent_id: agent_id.into(), holder: holder.into(), roots: Vec::new(), directory: None, attention: None }
    }
}

struct Served {
    runtime: Weak<Runtime>,
    grant: AcpGrant,
    /// Where frames for the other side queue up; `None` once the connection has ended.
    lines: Mutex<Option<mpsc::UnboundedSender<String>>>,
    /// The sessions this connection opened, and whether it holds each now.
    sessions: Mutex<HashMap<String, bool>>,
    /// The sessions the agent listed to this connection inside what it was granted, each with its directory.
    listed: Mutex<HashMap<String, String>>,
    agent_exited: watch::Sender<bool>,
}

impl Served {
    fn write(&self, frame: Value) {
        // Once the connection has ended, what is left to say has nobody to hear it: a turn that outlives the
        // connection still answers, and its answer stays in the session for whoever opens it next.
        if let Some(lines) = &*self.lines.lock().expect("served lines lock poisoned") {
            let _ = lines.send(frame.to_string());
        }
    }

    fn answer(&self, id: Value, outcome: AcpOutcome) {
        self.write(match outcome {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
            Err(error) => {
                let mut frame =
                    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": error.code, "message": error.message } });
                if let Some(data) = error.data {
                    frame["error"]["data"] = data;
                }
                frame
            }
        });
    }

    fn ask(&self, request: PendingAgentRequest) {
        self.write(json!({ "jsonrpc": "2.0", "id": request.id, "method": request.method, "params": request.params }));
    }

    /// Whether the frame is about a session of this connection, and if so whether it holds it.
    fn follows(&self, params: &Value) -> Option<bool> {
        let session_id = params.get("sessionId")?.as_str()?;
        self.sessions.lock().expect("served sessions lock poisoned").get(session_id).copied()
    }

    /// The id a request of this connection carries to the agent: other holders choose theirs apart.
    fn agent_request_id(&self, id: &Value) -> Value {
        Value::String(format!("{}#{id}", self.grant.holder))
    }

    fn within_roots(&self, directory: &str) -> bool {
        if self.grant.roots.is_empty() {
            return true;
        }
        // Resolved on disk, so neither `..` nor a link leads out of what was granted.
        let Ok(directory) = std::fs::canonicalize(directory) else { return false };
        self.grant.roots.iter().any(|root| std::fs::canonicalize(root).is_ok_and(|root| directory.starts_with(root)))
    }
}

impl RuntimeEventSink for Served {
    fn publish(&self, event: RuntimeEvent) {
        match event {
            RuntimeEvent::AcpNotification { agent_id, method, params, .. } if agent_id == self.grant.agent_id => {
                if self.follows(&params).is_some() {
                    self.write(json!({ "jsonrpc": "2.0", "method": method, "params": params }));
                }
            }
            RuntimeEvent::AcpAgentRequest { agent_id, id, method, params, .. } if agent_id == self.grant.agent_id => {
                if self.follows(&params) == Some(true) {
                    self.ask(PendingAgentRequest { id, method, params });
                }
            }
            RuntimeEvent::RunStates { sessions } => {
                let mut followed = self.sessions.lock().expect("served sessions lock poisoned");
                for state in sessions {
                    let Some(held) = followed.get_mut(&state.session_id) else { continue };
                    let holds = state.owner_id == self.grant.holder;
                    if *held != holds {
                        *held = holds;
                        self.write(json!({
                            "jsonrpc": "2.0",
                            "method": SESSION_HOLD_METHOD,
                            "params": { "sessionId": state.session_id, "held": holds }
                        }));
                    }
                }
            }
            RuntimeEvent::Exit { agent_id } if agent_id == self.grant.agent_id => {
                self.agent_exited.send_replace(true);
            }
            _ => {}
        }
    }
}

impl Runtime {
    /// Serve ACP to one connection from another machine until it ends or the agent exits. `input`
    /// and `output` carry one JSON object a line, in order and without loss; keeping it so across a
    /// broken network is the connection's work, not this function's.
    pub async fn serve_acp<R, W>(self: &Arc<Self>, grant: AcpGrant, input: R, mut output: W) -> Result<(), String>
    where
        R: AsyncRead + Unpin,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (lines, mut outgoing) = mpsc::unbounded_channel::<String>();
        let (agent_exited, mut exited) = watch::channel(false);
        let served = Arc::new(Served {
            runtime: Arc::downgrade(self),
            grant,
            lines: Mutex::new(Some(lines)),
            sessions: Mutex::new(HashMap::new()),
            listed: Mutex::new(HashMap::new()),
            agent_exited,
        });
        let sink: Arc<dyn RuntimeEventSink> = served.clone();
        let sink_id = self.add_sink(&sink);
        if self.agent_owner(&served.grant.agent_id).is_none() {
            self.remove_sink(sink_id);
            return Err(format!("no agent process {}", served.grant.agent_id));
        }
        let writer = tokio::spawn(async move {
            while let Some(line) = outgoing.recv().await {
                output.write_all(line.as_bytes()).await?;
                output.write_all(b"\n").await?;
                output.flush().await?;
            }
            output.shutdown().await
        });
        let mut reader = protocol_lines(input);
        let ended = loop {
            let frame = tokio::select! {
                frame = reader.next_frame() => frame,
                _ = exited.changed() => break Ok(()),
            };
            match frame {
                Ok(Some(ProtocolFrame::Line(line))) => self.serve_line(&served, &line).await,
                Ok(Some(ProtocolFrame::Oversized { head })) => {
                    let envelope = oversized_envelope(&head);
                    if let (Some(id), true) = (envelope.id, envelope.method) {
                        served.answer(id, Err(ResponseError::invalid_params("the message exceeds the size limit")));
                    }
                }
                Ok(None) => break Ok(()),
                Err(error) => break Err(format!("read ACP connection: {error}")),
            }
            if writer.is_finished() {
                break Ok(());
            }
        };
        self.remove_sink(sink_id);
        // Letting go, not stopping: the sessions go back to whoever holds the agent and a turn goes on.
        self.detach_owner(&served.grant.holder).await;
        // Closing the queue lets the writer send what is already in it and end.
        served.lines.lock().expect("served lines lock poisoned").take();
        match writer.await {
            Ok(Ok(())) | Err(_) => ended,
            // The other side went first; that is how most connections end.
            Ok(Err(error)) => ended.and(Err(format!("write ACP connection: {error}"))),
        }
    }

    async fn serve_line(self: &Arc<Self>, served: &Arc<Served>, line: &str) {
        let Ok(frame) = serde_json::from_str::<Value>(line) else {
            served.answer(Value::Null, Err(ResponseError::new(-32700, "the message is not JSON")));
            return;
        };
        let id = frame.get("id").filter(|id| id.is_string() || id.is_number()).cloned();
        let method = frame.get("method").and_then(Value::as_str);
        let params = frame.get("params").cloned().unwrap_or(Value::Null);
        let holder = served.grant.holder.as_str();
        let agent_id = served.grant.agent_id.as_str();
        match (id, method) {
            (Some(id), Some(method)) => {
                if let Err(error) = self.serve_request(served, id.clone(), method, params).await {
                    served.answer(id, Err(error));
                }
            }
            (None, Some("$/cancel_request")) => {
                let Some(request_id) = params.get("requestId") else { return };
                if let Err(error) = self.acp_withdraw(agent_id, &served.agent_request_id(request_id), holder).await {
                    log::warn!("Runtime: {holder}: withdraw {request_id}: {}", error.message);
                }
            }
            (None, Some(method)) => {
                let Some(session_id) = params.get("sessionId").and_then(Value::as_str).map(String::from) else {
                    log::warn!("Runtime: {holder}: notification {method} names no session and was dropped");
                    return;
                };
                if let Err(error) = self.acp_notify_held(&session_id, method, params, holder).await {
                    log::warn!("Runtime: {holder}: {method} for {session_id}: {}", error.message);
                }
            }
            (Some(id), None) => {
                let error = frame.get("error").filter(|error| !error.is_null()).cloned();
                let result = frame.get("result").cloned();
                if let Err(error) = self.acp_respond_held(agent_id, id.clone(), result, error, holder).await {
                    log::warn!("Runtime: {holder}: answer to agent request {id}: {}", error.message);
                }
            }
            (None, None) => log::warn!("Runtime: {holder}: a message with neither id nor method was dropped"),
        }
    }

    /// An error means the request was refused here; the caller answers it. Otherwise the answer goes
    /// out on its own, at its place among the agent's frames.
    async fn serve_request(
        self: &Arc<Self>, served: &Arc<Served>, id: Value, method: &str, params: Value,
    ) -> Result<(), ResponseError> {
        let holder = served.grant.holder.as_str();
        let agent_id = served.grant.agent_id.as_str();
        match method {
            // The handshake is the agent's one handshake: answered from what it said the first time.
            "initialize" => {
                let outcome = self.acp_request(agent_id, method, params, None, holder).await;
                served.answer(id, outcome);
                Ok(())
            }
            ATTENTION_SESSION_METHOD => {
                let lookup = served.grant.attention.as_ref().ok_or_else(|| {
                    ResponseError::new(ResponseError::METHOD_NOT_FOUND, "this connection is sent no notices")
                })?;
                let token = params.get("token").and_then(Value::as_str);
                let session_id = token
                    .and_then(|token| lookup(token))
                    .ok_or_else(|| ResponseError::invalid_params("the token names no notice"))?;
                served.answer(id, Ok(json!({ "sessionId": session_id })));
                Ok(())
            }
            "session/list" => {
                let runtime = Arc::clone(self);
                let served = Arc::clone(served);
                tokio::spawn(async move {
                    let listed = runtime
                        .acp_request(&served.grant.agent_id, "session/list", params, None, &served.grant.holder)
                        .await
                        .map(|mut page| {
                            if let Some(sessions) = page.get_mut("sessions").and_then(Value::as_array_mut) {
                                sessions.retain(|session| {
                                    session
                                        .get("cwd")
                                        .and_then(Value::as_str)
                                        .is_some_and(|cwd| served.within_roots(cwd))
                                });
                                let mut listed = served.listed.lock().expect("served listed lock poisoned");
                                listed.extend(sessions.iter().filter_map(|session| {
                                    let id = session.get("sessionId").and_then(Value::as_str)?;
                                    let directory = session.get("cwd").and_then(Value::as_str)?;
                                    Some((id.to_string(), directory.to_string()))
                                }));
                            }
                            page
                        });
                    served.answer(id, listed);
                });
                Ok(())
            }
            "session/new" | "session/resume" | "session/fork" => {
                let source = params.get("sessionId").and_then(Value::as_str).map(String::from);
                let mut params = params;
                if method == "session/new" && params.get("cwd").is_none_or(Value::is_null) {
                    let directory = served.grant.directory.as_ref().ok_or_else(|| {
                        ResponseError::invalid_params(
                            "missing cwd: this machine names no directory to open sessions in",
                        )
                    })?;
                    params["cwd"] = json!(directory);
                }
                // A session it names without a directory is opened where that session lives.
                if method != "session/new" && params.get("cwd").is_none_or(Value::is_null) {
                    let source = source.as_deref().ok_or_else(|| ResponseError::invalid_params("missing sessionId"))?;
                    // One it was shown is known with its directory; any other is looked up.
                    let shown = served.listed.lock().expect("served listed lock poisoned").get(source).cloned();
                    params["cwd"] = json!(match shown {
                        Some(directory) => directory,
                        None => self.listed_directory(agent_id, source, holder).await?,
                    });
                }
                if let Some(directory) = params.get("cwd").and_then(Value::as_str)
                    && !served.within_roots(directory)
                {
                    return Err(ResponseError::invalid_params(format!("{directory} is not open to this connection")));
                }
                if method != "session/new" && !served.grant.roots.is_empty() {
                    let source = source.as_deref().ok_or_else(|| ResponseError::invalid_params("missing sessionId"))?;
                    // One it opened or was already shown is known to lie inside; any other is looked up.
                    let known = served.sessions.lock().expect("served sessions lock poisoned").contains_key(source)
                        || served.listed.lock().expect("served listed lock poisoned").contains_key(source);
                    if !known && !served.within_roots(&self.listed_directory(agent_id, source, holder).await?) {
                        return Err(ResponseError::invalid_params(format!(
                            "session {source} is not open to this connection"
                        )));
                    }
                }
                let resumed = (method == "session/resume").then_some(source).flatten();
                let reply = {
                    let served = Arc::clone(served);
                    let id = id.clone();
                    move |outcome: AcpOutcome| {
                        let opened = outcome.as_ref().ok().and_then(|result| {
                            resumed
                                .clone()
                                .or_else(|| result.get("sessionId").and_then(Value::as_str).map(String::from))
                        });
                        if let Some(session_id) = &opened {
                            served
                                .sessions
                                .lock()
                                .expect("served sessions lock poisoned")
                                .insert(session_id.clone(), true);
                        }
                        served.answer(id, outcome);
                        // What a session taken over still asks is the new holder's to answer; the agent does not ask twice.
                        if let (Some(session_id), Some(runtime)) = (resumed, served.runtime.upgrade()) {
                            for request in runtime.pending_agent_requests(&session_id) {
                                served.ask(request);
                            }
                        }
                    }
                };
                self.acp_call_opening(agent_id, method, params, served.agent_request_id(&id), holder, reply).await
            }
            _ => {
                let Some(session_id) = params.get("sessionId").and_then(Value::as_str).map(String::from) else {
                    // What the agent offers of its own beside the protocol, such as the projects it knows,
                    // speaks of the whole machine. A connection no root confines is shown the whole machine
                    // as it is; one that is confined is not.
                    if method.starts_with('_') && served.grant.roots.is_empty() {
                        let (runtime, served, method) = (Arc::clone(self), Arc::clone(served), method.to_string());
                        tokio::spawn(async move {
                            let outcome = runtime
                                .acp_request(&served.grant.agent_id, &method, params, None, &served.grant.holder)
                                .await;
                            served.answer(id, outcome);
                        });
                        return Ok(());
                    }
                    return Err(ResponseError::new(
                        ResponseError::METHOD_NOT_FOUND,
                        format!("{method} is not offered to another machine"),
                    ));
                };
                let reply = {
                    let served = Arc::clone(served);
                    let id = id.clone();
                    move |outcome: AcpOutcome| served.answer(id, outcome)
                };
                self.acp_call_held(&session_id, method, params, served.agent_request_id(&id), holder, reply).await
            }
        }
    }

    /// The directory the agent lists a session under: what says whether it lies in a granted root.
    async fn listed_directory(
        self: &Arc<Self>, agent_id: &str, session_id: &str, holder: &str,
    ) -> Result<String, ResponseError> {
        let mut cursor = Value::Null;
        loop {
            let params = if cursor.is_null() { json!({}) } else { json!({ "cursor": cursor }) };
            let page = self.acp_request(agent_id, "session/list", params, None, holder).await?;
            let listed = page
                .get("sessions")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .find(|session| session.get("sessionId").and_then(Value::as_str) == Some(session_id));
            if let Some(session) = listed {
                return session.get("cwd").and_then(Value::as_str).map(String::from).ok_or_else(|| {
                    ResponseError::runtime(format!("the agent lists session {session_id} without cwd"))
                });
            }
            cursor = page.get("nextCursor").cloned().unwrap_or(Value::Null);
            if cursor.is_null() {
                return Err(ResponseError::invalid_params(format!("the agent lists no session {session_id}")));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use alwith_runtime_protocol::AgentMetadata;
    use tokio::io::{AsyncBufReadExt, BufReader, DuplexStream, ReadHalf, WriteHalf};
    use tokio::process::Command;

    use super::*;
    use crate::{AgentStream, AttentionStore, Journal};

    fn runtime() -> Arc<Runtime> {
        let root = tempfile::tempdir().expect("temp journal dir").keep();
        Arc::new(Runtime::with_storage(
            Journal::open(root.join("sessions")).expect("open test journal"),
            AttentionStore::open(root).expect("open test attention store"),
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

    /// An agent that opens sessions `s1`, `s2`..., says one thing and asks one permission a turn, and
    /// ends the turn with the answer it got.
    async fn host() -> Arc<Runtime> {
        let host = runtime();
        let mut command = Command::new(alwith_runtime_fixture::agent());
        command.arg("host");
        host.start("agent".into(), metadata("window"), &mut command).await.expect("start the host's agent");
        host
    }

    type Remote = (tokio::io::Lines<BufReader<ReadHalf<DuplexStream>>>, WriteHalf<DuplexStream>);

    /// The other machine's end of a connection the host serves.
    fn connect(host: &Arc<Runtime>, holder: &str) -> (Remote, tokio::task::JoinHandle<Result<(), String>>) {
        connect_within(host, holder, Vec::new())
    }

    fn connect_within(
        host: &Arc<Runtime>, holder: &str, roots: Vec<PathBuf>,
    ) -> (Remote, tokio::task::JoinHandle<Result<(), String>>) {
        let (near, far) = tokio::io::duplex(64 * 1024);
        let (input, output) = tokio::io::split(far);
        let grant = AcpGrant { roots, ..AcpGrant::new("agent", holder) };
        let host = Arc::clone(host);
        let served = tokio::spawn(async move { host.serve_acp(grant, input, output).await });
        let (read, write) = tokio::io::split(near);
        ((BufReader::new(read).lines(), write), served)
    }

    async fn say(remote: &mut Remote, frame: Value) {
        remote.1.write_all(format!("{frame}\n").as_bytes()).await.expect("write to the host");
    }

    async fn hear(remote: &mut Remote) -> Value {
        let line = tokio::time::timeout(Duration::from_secs(5), remote.0.next_line())
            .await
            .expect("the host says something")
            .expect("read from the host")
            .expect("the connection is open");
        serde_json::from_str(&line).expect("the host speaks JSON")
    }

    fn owner_of(runtime: &Runtime, session_id: &str) -> String {
        runtime.run_states().into_iter().find(|state| state.session_id == session_id).expect("session").owner_id
    }

    // Plain ACP from the other machine: a session opened, a turn, a permission asked and answered. The answer to a
    // request arrives at the place it had among the agent's frames.
    #[tokio::test]
    async fn another_machine_drives_a_session_in_plain_acp_and_hears_it_in_order() {
        let host = host().await;
        let (mut remote, _served) = connect(&host, "remote");

        say(&mut remote, json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2}})).await;
        assert_eq!(
            hear(&mut remote).await,
            json!({"jsonrpc":"2.0","id":1,"result":{"protocolVersion":2,"capabilities":{}}})
        );
        say(&mut remote, json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/"}})).await;
        assert_eq!(hear(&mut remote).await, json!({"jsonrpc":"2.0","id":2,"result":{"sessionId":"s1"}}));
        assert_eq!(owner_of(&host, "s1"), "remote");
        assert!(host.owns_agent("agent", "window"));

        say(&mut remote, json!({"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"s1"}})).await;
        assert_eq!(hear(&mut remote).await["params"]["update"]["content"]["text"], "working");
        let asked = hear(&mut remote).await;
        assert_eq!((&asked["id"], &asked["method"]), (&json!("ask-s1"), &json!("session/request_permission")));
        say(&mut remote, json!({"jsonrpc":"2.0","id":"ask-s1","result":{"outcome":"allow"}})).await;
        assert_eq!(hear(&mut remote).await["params"]["update"]["content"]["text"], "done");
        assert_eq!(
            hear(&mut remote).await,
            json!({"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn","answer":{"outcome":"allow"}}})
        );

        // What belongs to this machine is not offered.
        say(&mut remote, json!({"jsonrpc":"2.0","id":4,"method":"providers/set","params":{"providerId":"main"}})).await;
        assert_eq!(hear(&mut remote).await["error"]["code"], ResponseError::METHOD_NOT_FOUND);
    }

    // What the agent offers of its own about the whole machine is asked by a connection that is shown the
    // whole machine, and not by one confined to a directory.
    #[tokio::test]
    async fn what_the_agent_says_of_the_whole_machine_is_for_a_connection_nothing_confines() {
        let host = host().await;
        let (mut remote, _served) = connect(&host, "remote");
        say(&mut remote, json!({"jsonrpc":"2.0","id":1,"method":"_test/where","params":{"asked":true}})).await;
        assert_eq!(hear(&mut remote).await, json!({"jsonrpc":"2.0","id":1,"result":{"home":"/home/of/the/machine"}}));

        let confined = tempfile::tempdir().unwrap();
        let (mut remote, _served) = connect_within(&host, "confined", vec![confined.path().to_path_buf()]);
        say(&mut remote, json!({"jsonrpc":"2.0","id":1,"method":"_test/where","params":{"asked":true}})).await;
        assert_eq!(hear(&mut remote).await["error"]["code"], ResponseError::METHOD_NOT_FOUND);
    }

    // The connection breaks mid-turn while the agent waits for a permission. Nothing stops: the session goes back
    // to the machine's own holder, and a new connection resumes it, is asked again, answers, and the turn ends.
    #[tokio::test]
    async fn a_broken_connection_stops_nothing_and_the_next_one_takes_the_session_up() {
        let host = host().await;
        let (mut remote, served) = connect(&host, "remote");
        say(&mut remote, json!({"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/"}})).await;
        hear(&mut remote).await;
        say(&mut remote, json!({"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"s1"}})).await;
        hear(&mut remote).await;
        assert_eq!(hear(&mut remote).await["id"], "ask-s1");

        drop(remote);
        served.await.expect("serving ends").expect("the connection ended cleanly");
        assert_eq!(owner_of(&host, "s1"), "window");
        assert_eq!(host.agent_snapshots().len(), 1);
        assert_eq!(host.pending_agent_requests("s1").len(), 1);

        let (mut again, _served) = connect(&host, "phone");
        say(
            &mut again,
            json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"s1","cwd":"/"}}),
        )
        .await;
        assert_eq!(hear(&mut again).await, json!({"jsonrpc":"2.0","id":1,"result":{"listed":0}}));
        assert_eq!(hear(&mut again).await["id"], "ask-s1");
        assert_eq!(owner_of(&host, "s1"), "phone");
        say(&mut again, json!({"jsonrpc":"2.0","id":"ask-s1","result":{"outcome":"allow"}})).await;
        assert_eq!(hear(&mut again).await["params"]["update"]["content"]["text"], "done");
        assert!(host.pending_agent_requests("s1").is_empty());
    }

    // The machine's own window takes the session back: the other side is told, goes on seeing it, and can no
    // longer write to it.
    #[tokio::test]
    async fn a_session_taken_back_is_still_seen_and_no_longer_written() {
        let host = host().await;
        let (mut remote, _served) = connect(&host, "remote");
        say(&mut remote, json!({"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/"}})).await;
        hear(&mut remote).await;

        host.attach("s1", "window".into()).await.expect("the window takes the session");
        assert_eq!(
            hear(&mut remote).await,
            json!({"jsonrpc":"2.0","method":SESSION_HOLD_METHOD,"params":{"sessionId":"s1","held":false}})
        );
        say(&mut remote, json!({"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"s1"}})).await;
        assert!(hear(&mut remote).await["error"]["message"].as_str().expect("refusal").contains("not held"));

        let turn = {
            let host = Arc::clone(&host);
            tokio::spawn(async move {
                host.acp_request_owned("agent", "session/prompt", json!({"sessionId":"s1"}), None, "window").await
            })
        };
        assert_eq!(hear(&mut remote).await["params"]["update"]["content"]["text"], "working");
        while host.pending_agent_requests("s1").is_empty() {
            tokio::task::yield_now().await;
        }
        host.acp_respond_owned("agent", json!("ask-s1"), Some(json!({"outcome":"allow"})), None, "window")
            .await
            .unwrap();
        assert_eq!(hear(&mut remote).await["params"]["update"]["content"]["text"], "done");
        turn.await.unwrap().unwrap();
    }

    // A connection granted one directory opens sessions there and nowhere else, and neither sees nor resumes a
    // session that lives outside it.
    #[tokio::test]
    async fn a_connection_reaches_only_the_directories_it_was_granted() {
        let host = host().await;
        host.acp_request("agent", "session/new", json!({"cwd":"/"}), None, "window").await.expect("the window's own");
        let granted = tempfile::tempdir().expect("granted directory");
        let inside = granted.path().join("project");
        std::fs::create_dir(&inside).expect("project directory");
        host.acp_request("agent", "session/new", json!({"cwd":inside}), None, "window").await.expect("one inside");
        let (mut remote, _served) = connect_within(&host, "remote", vec![granted.path().to_path_buf()]);

        let outside = granted.path().join("project/../..");
        say(&mut remote, json!({"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":outside}})).await;
        assert!(hear(&mut remote).await["error"]["message"].as_str().expect("refusal").contains("not open"));
        say(&mut remote, json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":inside}})).await;
        assert_eq!(hear(&mut remote).await, json!({"jsonrpc":"2.0","id":2,"result":{"sessionId":"s3"}}));

        say(&mut remote, json!({"jsonrpc":"2.0","id":3,"method":"session/list","params":{}})).await;
        let listed = hear(&mut remote).await;
        let ids: Vec<&str> =
            listed["result"]["sessions"].as_array().unwrap().iter().map(|s| s["sessionId"].as_str().unwrap()).collect();
        assert_eq!(ids, ["s2", "s3"]);
        // A session it was just shown is resumed without asking the agent for its list again.
        say(&mut remote, json!({"jsonrpc":"2.0","id":4,"method":"session/resume","params":{"sessionId":"s2"}})).await;
        assert_eq!(hear(&mut remote).await, json!({"jsonrpc":"2.0","id":4,"result":{"listed":1}}));
        assert_eq!(owner_of(&host, "s2"), "remote");
        // One it was never shown is looked up, and this one lies outside.
        say(&mut remote, json!({"jsonrpc":"2.0","id":5,"method":"session/resume","params":{"sessionId":"s1"}})).await;
        assert!(hear(&mut remote).await["error"]["message"].as_str().expect("refusal").contains("not open"));
        assert_eq!(owner_of(&host, "s1"), "window");
    }

    // Another machine knows no directory of this one: a session it opens without naming one opens where the
    // host said, and without that it is refused.
    #[tokio::test]
    async fn a_session_opened_without_a_directory_opens_where_the_host_said() {
        let host = host().await;
        let offered = tempfile::tempdir().expect("offered directory");
        let (near, far) = tokio::io::duplex(64 * 1024);
        let (input, output) = tokio::io::split(far);
        let grant = AcpGrant { directory: Some(offered.path().to_path_buf()), ..AcpGrant::new("agent", "remote") };
        let serving = Arc::clone(&host);
        let _served = tokio::spawn(async move { serving.serve_acp(grant, input, output).await });
        let (read, write) = tokio::io::split(near);
        let mut remote = (BufReader::new(read).lines(), write);

        say(&mut remote, json!({"jsonrpc":"2.0","id":1,"method":"session/new","params":{"mcpServers":[]}})).await;
        assert_eq!(hear(&mut remote).await, json!({"jsonrpc":"2.0","id":1,"result":{"sessionId":"s1"}}));
        let states = host.run_states();
        let opened = states.iter().find(|session| session.session_id == "s1").expect("the session is recorded");
        assert_eq!(Some(opened.cwd.as_str()), offered.path().to_str());

        say(&mut remote, json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"s1"}})).await;
        assert!(hear(&mut remote).await.get("result").is_some());
        say(&mut remote, json!({"jsonrpc":"2.0","id":3,"method":"session/resume","params":{"sessionId":"none"}})).await;
        assert!(hear(&mut remote).await["error"]["message"].as_str().expect("refusal").contains("lists no session"));

        let (mut bare, _served) = connect(&host, "other");
        say(&mut bare, json!({"jsonrpc":"2.0","id":1,"method":"session/new","params":{}})).await;
        assert!(hear(&mut bare).await["error"]["message"].as_str().expect("refusal").contains("missing cwd"));
    }

    // The whole path over a network that breaks: this machine's Runtime holds the far agent through a link. The
    // connection is cut while the agent waits for a permission and stays down while the far side keeps talking.
    // Nothing is lost or asked twice, the session never leaves this holder, and the turn ends with the answer.
    #[tokio::test]
    async fn a_turn_survives_the_network_going_away_in_the_middle_of_it() {
        use crate::resume::network::Network;
        use crate::{LINK_OUTBOX_BYTES, dial_link};

        let host = host().await;
        let (network, mut links) = Network::new(LINK_OUTBOX_BYTES);
        let serving = Arc::clone(&host);
        tokio::spawn(async move {
            while let Some((link, stream)) = links.recv().await {
                let (input, output) = tokio::io::split(stream);
                let grant = AcpGrant::new("agent", format!("link:{link}"));
                let serving = Arc::clone(&serving);
                tokio::spawn(async move { serving.serve_acp(grant, input, output).await });
            }
        });
        let client = runtime();
        let (sender, mut events) = mpsc::unbounded_channel();
        struct Events(mpsc::UnboundedSender<RuntimeEvent>);
        impl RuntimeEventSink for Events {
            fn publish(&self, event: RuntimeEvent) {
                let _ = self.0.send(event);
            }
        }
        let sink: Arc<dyn RuntimeEventSink> = Arc::new(Events(sender));
        client.add_sink(&sink);
        #[derive(Default)]
        struct Seen {
            said: Vec<String>,
            asked: usize,
            link: Vec<bool>,
        }
        impl Seen {
            fn take(&mut self, event: RuntimeEvent) {
                match event {
                    RuntimeEvent::AgentLink { connected, .. } => self.link.push(connected),
                    RuntimeEvent::AcpNotification { params, .. } => {
                        self.said.extend(params["update"]["content"]["text"].as_str().map(String::from));
                    }
                    RuntimeEvent::AcpAgentRequest { .. } => self.asked += 1,
                    _ => {}
                }
            }
        }
        let mut seen = Seen::default();
        let (stream, mut connected) = dial_link(network.dial(), Duration::from_millis(10), LINK_OUTBOX_BYTES);
        client.start_stream("far".into(), metadata("app"), stream).await.expect("hold the far agent");
        while seen.link.is_empty() {
            seen.take(events.recv().await.expect("events"));
        }

        client.acp_request("far", "session/new", json!({"cwd":"/"}), None, "app").await.unwrap();
        let turn = {
            let client = Arc::clone(&client);
            tokio::spawn(async move {
                client.acp_request("far", "session/prompt", json!({"sessionId":"s1"}), None, "app").await
            })
        };
        while client.pending_agent_requests("s1").is_empty() {
            tokio::task::yield_now().await;
        }

        network.cut(true);
        connected.wait_for(|connected| !connected).await.unwrap();
        // The agent is still held; what changed is said of the connection, not of the agent.
        assert_eq!(client.agent_snapshots()[0].connected, Some(false));
        while seen.link.last() != Some(&false) {
            seen.take(events.recv().await.expect("events"));
        }
        assert_eq!(owner_of(&host, "s1"), "link:1");
        // The answer is given while there is no network, and the window on the far machine starts a turn of its own
        // in another session: neither waits for the connection.
        client.acp_respond("far", json!("ask-s1"), Some(json!({"outcome":"allow"})), None).await.unwrap();
        host.acp_request("agent", "session/new", json!({"cwd":"/"}), None, "window").await.unwrap();
        network.up();

        assert_eq!(turn.await.unwrap().unwrap()["answer"], json!({"outcome":"allow"}));
        connected.wait_for(|connected| *connected).await.unwrap();
        assert_eq!(client.agent_snapshots()[0].connected, Some(true));
        while seen.link.last() != Some(&true) {
            seen.take(events.recv().await.expect("events"));
        }
        assert_eq!(seen.link, [true, false, true]);
        while let Ok(event) = events.try_recv() {
            seen.take(event);
        }
        assert_eq!((seen.said, seen.asked), (vec!["working".to_string(), "done".to_string()], 1));
        assert_eq!(owner_of(&host, "s1"), "link:1");
    }

    // The program on this side dies in the middle of a turn and comes back on the same storage. The far turn was
    // never touched. Here the session comes back still waiting for the user; opened again over a new link it is
    // taken up where it stands, the waiting permission is asked again, and the turn ends with the answer.
    #[tokio::test]
    async fn a_restart_on_this_side_leaves_the_far_turn_running_and_takes_it_up_again() {
        use std::sync::atomic::{AtomicBool, Ordering};

        use crate::resume::network::Network;
        use crate::{LINK_OUTBOX_BYTES, LinkDial, RunState, dial_link};

        let host = host().await;
        let (network, mut links) = Network::new(LINK_OUTBOX_BYTES);
        let serving = Arc::clone(&host);
        tokio::spawn(async move {
            while let Some((link, stream)) = links.recv().await {
                let (input, output) = tokio::io::split(stream);
                let serving = Arc::clone(&serving);
                let grant = AcpGrant::new("agent", format!("link:{link}"));
                tokio::spawn(async move { serving.serve_acp(grant, input, output).await });
            }
        });
        let storage = tempfile::tempdir().expect("storage").keep();
        let open = || {
            Arc::new(Runtime::with_storage(
                Journal::open(storage.join("sessions")).expect("open journal"),
                AttentionStore::open(storage.clone()).expect("open attention store"),
            ))
        };

        // The first life of the program: its connections stop coming once it is dead.
        let dead = Arc::new(AtomicBool::new(false));
        let first_dial: LinkDial = {
            let (through, dead) = (network.dial(), Arc::clone(&dead));
            Arc::new(move || {
                let (through, dead) = (Arc::clone(&through), Arc::clone(&dead));
                Box::pin(async move {
                    if dead.load(Ordering::Acquire) {
                        return Err(std::io::ErrorKind::ConnectionRefused.into());
                    }
                    through().await
                })
            })
        };
        let first = open();
        let (stream, _) = dial_link(first_dial, Duration::from_millis(10), LINK_OUTBOX_BYTES);
        first.start_stream("far".into(), metadata("app"), stream).await.expect("hold the far agent");
        first.acp_request("far", "session/new", json!({"cwd":"/"}), None, "app").await.unwrap();
        {
            let first = Arc::clone(&first);
            tokio::spawn(async move {
                first.acp_request("far", "session/prompt", json!({"sessionId":"s1"}), None, "app").await
            });
        }
        while first.pending_agent_requests("s1").is_empty() {
            tokio::task::yield_now().await;
        }
        // What the program wrote down before it died says whose agent is elsewhere.
        assert_eq!(AttentionStore::open(storage.clone()).unwrap().read_elsewhere().unwrap(), ["s1"]);
        dead.store(true, Ordering::Release);
        network.cut(false);

        let second = open();
        let came_back = second.run_states().into_iter().find(|state| state.session_id == "s1").expect("session");
        // It was waiting for the user when the program died, and still is: nobody holds it here until it is opened.
        assert_eq!((came_back.state, came_back.owner_id.as_str()), (RunState::RequiresAction, ""));
        assert_eq!(host.agent_snapshots().len(), 1);
        assert_eq!(host.pending_agent_requests("s1").len(), 1);

        let (stream, _) = dial_link(network.dial(), Duration::from_millis(10), LINK_OUTBOX_BYTES);
        second.start_stream("far".into(), metadata("app"), stream).await.expect("hold the far agent again");
        second.acp_request("far", "session/resume", json!({"sessionId":"s1","cwd":"/"}), None, "app").await.unwrap();
        while second.pending_agent_requests("s1").is_empty() {
            tokio::task::yield_now().await;
        }
        assert_eq!(owner_of(&host, "s1"), "link:2");
        second.acp_respond("far", json!("ask-s1"), Some(json!({"outcome":"allow"})), None).await.unwrap();
        while !host.pending_agent_requests("s1").is_empty() {
            tokio::task::yield_now().await;
        }
        assert_eq!(host.agent_snapshots().len(), 1);
    }

    // The same machine, seen from the other one: its Runtime holds this agent like any of its own, only the agent
    // is at the end of a connection.
    #[tokio::test]
    async fn a_runtime_holds_an_agent_on_another_machine_like_one_of_its_own() {
        let host = host().await;
        let (near, far) = tokio::io::duplex(64 * 1024);
        let (input, output) = tokio::io::split(far);
        let grant = AcpGrant::new("agent", "remote");
        let serving = Arc::clone(&host);
        tokio::spawn(async move { serving.serve_acp(grant, input, output).await });

        let client = runtime();
        let (output, input) = tokio::io::split(near);
        let stream = AgentStream {
            input: Box::new(input),
            output: Box::new(output),
            stop: Box::new(|| Ok(())),
            connected: None,
        };
        client.start_stream("far".into(), metadata("app"), stream).await.expect("hold the far agent");

        let opened = client.acp_request("far", "session/new", json!({"cwd":"/"}), None, "app").await.unwrap();
        assert_eq!(opened, json!({"sessionId":"s1"}));
        assert_eq!(owner_of(&client, "s1"), "app");
        assert_eq!(owner_of(&host, "s1"), "remote");
        let turn = {
            let client = Arc::clone(&client);
            tokio::spawn(async move {
                client.acp_request("far", "session/prompt", json!({"sessionId":"s1"}), None, "app").await
            })
        };
        while client.pending_agent_requests("s1").is_empty() {
            tokio::task::yield_now().await;
        }
        client.acp_respond("far", json!("ask-s1"), Some(json!({"outcome":"allow"})), None).await.unwrap();
        assert_eq!(turn.await.unwrap().unwrap()["answer"], json!({"outcome":"allow"}));
    }
}
