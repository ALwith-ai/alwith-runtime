//! An app with the Runtime in it: it holds the engine linked into it and an agent on another machine, and asks
//! both in the same words.

use std::ffi::{CStr, CString, c_char, c_void};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use alwith_runtime_core::{
    AcpGrant, AgentMetadata, AttentionStore, Journal, LINK_ABANDONED_AFTER, LINK_OUTBOX_BYTES, Runtime,
};
use alwith_runtime_embed::{Embedded, Lines};
use alwith_runtime_ws::acp::{ACP_KEEPALIVE, AcpAccess, AcpEntry, AcpIdentity, AcpNotice};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::sync::mpsc;

/// The app's side of the Runtime's protocol.
struct App {
    runtime: Embedded,
    heard: mpsc::UnboundedReceiver<String>,
    next_id: u64,
}

impl App {
    fn start() -> Self {
        let storage = tempfile::tempdir().unwrap().keep();
        let (said, heard) = mpsc::unbounded_channel();
        let runtime = Embedded::start(&storage, Arc::new(move |line| drop(said.send(line)))).unwrap();
        Self { runtime, heard, next_id: 1 }
    }

    /// One request, and its answer. Events that arrive meanwhile are passed over.
    async fn call(&mut self, method: &str, params: Value) -> Result<Value, String> {
        let id = self.next_id;
        self.next_id += 1;
        self.runtime.send(json!({ "id": id, "method": method, "params": params }).to_string());
        loop {
            let line = tokio::time::timeout(Duration::from_secs(10), self.heard.recv()).await.expect("an answer");
            let frame: Value = serde_json::from_str(&line.expect("the Runtime is running")).unwrap();
            // What an agent wrote is not repeated to the app beside what the Runtime made of it.
            assert!(!matches!(frame["type"].as_str(), Some("wire" | "inbound" | "outbound")), "{frame}");
            if frame.get("id").and_then(Value::as_u64) != Some(id) {
                continue;
            }
            return match frame.get("error") {
                Some(error) if !error.is_null() => Err(error["message"].as_str().unwrap().to_string()),
                _ => Ok(frame["result"].clone()),
            };
        }
    }

    /// The same request to whichever agent: where it runs is said once, at `start`.
    async fn ask(&mut self, agent: &str, method: &str, params: Value) -> Value {
        self.call("acpRequest", json!({ "agentId": agent, "method": method, "params": params })).await.unwrap()
    }
}

/// An engine linked into the app: opens sessions `here-1`, `here-2`..., and says what else it heard.
fn engine() -> alwith_runtime_embed::EngineStart {
    Box::new(|said: Lines| {
        let opened = AtomicU64::new(0);
        Arc::new(move |line: String| {
            let frame: Value = serde_json::from_str(&line).unwrap();
            let result = if frame["method"] == "session/new" {
                json!({ "sessionId": format!("here-{}", opened.fetch_add(1, Ordering::SeqCst) + 1) })
            } else {
                json!({ "heard": frame["params"] })
            };
            said(json!({ "jsonrpc": "2.0", "id": frame["id"], "result": result }).to_string());
        })
    })
}

struct OneWord;

#[async_trait::async_trait]
impl AcpAccess for OneWord {
    fn peer(&self, token: &str) -> Option<String> {
        (token == "word").then(|| "phone".to_string())
    }

    async fn grant(&self, peer: &str, link: u64, _request: &str) -> Result<AcpGrant, String> {
        Ok(AcpGrant::new("agent", format!("{peer}:{link}")))
    }

    fn unattended(&self, _peer: &str, _notice: AcpNotice) {}
}

/// Another machine: a Runtime with one agent, serving ACP under a certificate of its own. Returns the `remote`
/// of a `launch` that reaches it.
async fn another_machine() -> Value {
    let root = tempfile::tempdir().unwrap().keep();
    let host = Arc::new(Runtime::with_storage(
        Journal::open(root.join("sessions")).unwrap(),
        AttentionStore::open(root).unwrap(),
    ));
    let mut command = Command::new(alwith_runtime_fixture::agent());
    command.arg("link");
    let metadata = AgentMetadata {
        owner_id: "window".into(),
        engine: "codex".into(),
        provider: "test".into(),
        provider_revision: None,
        model: "test".into(),
        connection: "test".into(),
    };
    host.start("agent".into(), metadata, &mut command).await.unwrap();
    let entry = AcpEntry::new(host, Arc::new(OneWord), LINK_OUTBOX_BYTES, LINK_ABANDONED_AFTER, ACP_KEEPALIVE);
    let identity = AcpIdentity::generate().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("wss://127.0.0.1:{}/acp", listener.local_addr().unwrap().port());
    tokio::spawn(entry.serve_tls(listener, &identity, std::future::pending()).unwrap());
    json!({ "url": url, "token": "word", "fingerprint": identity.fingerprint().unwrap() })
}

#[tokio::test]
async fn the_engine_of_the_app_and_an_agent_of_another_machine_are_held_alike() {
    let mut app = App::start();
    app.runtime.engine("codex", engine());
    let remote = another_machine().await;

    app.call("start", json!({ "agentId": "here", "launch": { "engine": "codex" } })).await.unwrap();
    app.call("start", json!({ "agentId": "there", "launch": { "engine": "codex", "remote": remote } })).await.unwrap();

    // The same words to both; each answers as itself.
    for (agent, session) in [("here", "here-1"), ("there", "s1")] {
        let opened = app.ask(agent, "session/new", json!({ "cwd": "/" })).await;
        assert_eq!(opened, json!({ "sessionId": session }));
        let answer = app.ask(agent, "session/prompt", json!({ "sessionId": session, "text": "hello" })).await;
        assert_eq!(answer, json!({ "heard": { "sessionId": session, "text": "hello" } }));
    }
    let states = app.call("runStates", Value::Null).await.unwrap();
    let sessions: Vec<&str> =
        states.as_array().unwrap().iter().map(|state| state["sessionId"].as_str().unwrap()).collect();
    assert!(sessions.contains(&"here-1") && sessions.contains(&"s1"), "{states}");

    // Held once: a second agent cannot take the same engine.
    let taken = app.call("start", json!({ "agentId": "again", "launch": { "engine": "codex" } })).await;
    assert!(taken.unwrap_err().contains("already held"));
    // Let go of and held again, it is the engine that was running, not a new one.
    app.call("stop", json!({ "agentId": "here" })).await.unwrap();
    let mut held = Err(String::new());
    while held.is_err() {
        held = app.call("start", json!({ "agentId": "here", "launch": { "engine": "codex" } })).await;
        tokio::task::yield_now().await;
    }
    assert_eq!(app.ask("here", "session/new", json!({ "cwd": "/" })).await, json!({ "sessionId": "here-2" }));

    // An app starts no processes: an engine it did not link is refused by name.
    let unknown = app.call("start", json!({ "agentId": "other", "launch": { "engine": "claude" } })).await;
    assert!(unknown.unwrap_err().contains("no engine named \"claude\""));
}

type Receive = extern "C" fn(context: *mut c_void, line: *const c_char);

unsafe extern "C" {
    fn alwith_runtime_start(storage: *const c_char, receive: Receive, context: *mut c_void) -> *mut c_void;
    fn alwith_runtime_send(runtime: *const c_void, line: *const c_char);
    fn alwith_runtime_engine(
        runtime: *const c_void, name: *const c_char,
        start: extern "C" fn(receive: Receive, context: *mut c_void) -> *mut c_void,
        send: unsafe extern "C" fn(engine: *const c_void, line: *const c_char),
    );
}

/// An engine with the two functions an app links, as `codex_acp_start` and `codex_acp_send` are.
struct Linked {
    receive: Receive,
    context: usize,
}

extern "C" fn linked_start(receive: Receive, context: *mut c_void) -> *mut c_void {
    Box::into_raw(Box::new(Linked { receive, context: context as usize })).cast()
}

unsafe extern "C" fn linked_send(engine: *const c_void, line: *const c_char) {
    // SAFETY: `engine` is what `linked_start` returned, and the Runtime gives a line that ends in a zero byte.
    let (engine, line) = unsafe { (&*engine.cast::<Linked>(), CStr::from_ptr(line)) };
    let frame: Value = serde_json::from_str(line.to_str().unwrap()).unwrap();
    let answer = json!({ "jsonrpc": "2.0", "id": frame["id"], "result": { "heard": frame["params"] } });
    let answer = CString::new(answer.to_string()).unwrap();
    (engine.receive)(engine.context as *mut c_void, answer.as_ptr());
}

static HEARD: Mutex<Option<mpsc::UnboundedSender<String>>> = Mutex::new(None);

extern "C" fn app_receive(_context: *mut c_void, line: *const c_char) {
    // SAFETY: the Runtime gives a line that ends in a zero byte.
    let line = unsafe { CStr::from_ptr(line) }.to_str().unwrap().to_string();
    drop(HEARD.lock().unwrap().as_ref().unwrap().send(line));
}

#[tokio::test]
async fn an_app_that_is_not_rust_links_the_runtime_and_an_engine_by_their_functions() {
    let (said, mut heard) = mpsc::unbounded_channel();
    *HEARD.lock().unwrap() = Some(said);
    let storage = CString::new(tempfile::tempdir().unwrap().keep().to_str().unwrap()).unwrap();
    let name = CString::new("codex").unwrap();
    // SAFETY: the texts end in a zero byte, and `linked_send` takes what `linked_start` returns.
    let runtime = unsafe {
        let runtime = alwith_runtime_start(storage.as_ptr(), app_receive, std::ptr::null_mut());
        alwith_runtime_engine(runtime, name.as_ptr(), linked_start, linked_send);
        runtime
    };
    let mut answer = async |id: u64, method: &str, params: Value| {
        let line = CString::new(json!({ "id": id, "method": method, "params": params }).to_string()).unwrap();
        // SAFETY: `runtime` is what `alwith_runtime_start` returned.
        unsafe { alwith_runtime_send(runtime, line.as_ptr()) };
        loop {
            let line = tokio::time::timeout(Duration::from_secs(10), heard.recv()).await.expect("an answer").unwrap();
            let frame: Value = serde_json::from_str(&line).unwrap();
            if frame.get("id").and_then(Value::as_u64) == Some(id) {
                return frame;
            }
        }
    };
    let started = answer(1, "start", json!({ "agentId": "here", "launch": { "engine": "codex" } })).await;
    assert!(started.get("error").is_none_or(Value::is_null), "{started}");
    let request = json!({ "agentId": "here", "method": "test/echo", "params": { "text": "hello" } });
    assert_eq!(answer(2, "acpRequest", request).await["result"], json!({ "heard": { "text": "hello" } }));

    // A storage directory that cannot be made is said, and there is no Runtime.
    let file = tempfile::NamedTempFile::new().unwrap();
    let inside = CString::new(file.path().join("storage").to_str().unwrap()).unwrap();
    // SAFETY: the text ends in a zero byte.
    assert!(unsafe { alwith_runtime_start(inside.as_ptr(), app_receive, std::ptr::null_mut()) }.is_null());
}
