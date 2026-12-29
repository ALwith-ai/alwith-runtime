//! The Runtime inside an app that starts no processes. The app speaks the Runtime's own protocol to it, one JSON
//! object a line each way, as a desktop does over stdio. An agent it holds is either an engine linked into the
//! app or an agent on another machine; after `start` the two are held, driven and recorded alike.
//!
//! An engine is two functions, one that starts it and one that gives it a line, so the engine and this crate
//! know nothing of each other: the app that links both names the one to the other.

#[cfg(target_os = "android")]
mod android;
mod ffi;

use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};

use alwith_runtime_core::{AgentMetadata, AgentStream, AttentionStore, Journal, Runtime};
use alwith_runtime_ws::acp::remote_agent;
use alwith_runtime_ws::{AgentLauncher, NoExtension, RuntimeServer};
use async_trait::async_trait;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;

/// Where lines go: to the app, to the Runtime or to an engine.
pub type Lines = Arc<dyn Fn(String) + Send + Sync>;

/// Starts an engine. It is given where the engine's lines go, and returns where the lines for it go.
pub type EngineStart = Box<dyn Fn(Lines) -> Lines + Send + Sync>;

const PIPE_BYTES: usize = 64 * 1024;

/// The events that repeat an agent's frames as they were written. An app is given what the Runtime made of each
/// frame, an answer, a notification or a request of the agent's, and not the frame again beside it.
const RAW_FRAMES: [&str; 3] = [r#"{"type":"wire""#, r#"{"type":"inbound""#, r#"{"type":"outbound""#];

/// An engine linked into the app. It is started when it is first held and then lives as long as the app, so
/// letting go of it only stops listening to it.
struct Engine {
    start: EngineStart,
    /// Where lines for the engine go, once it is started.
    tell: Option<Lines>,
    /// Where the engine's lines go while a Runtime agent holds it.
    heard: Arc<Mutex<Option<mpsc::UnboundedSender<String>>>>,
}

#[derive(Default)]
struct Engines(Mutex<HashMap<String, Engine>>);

impl Engines {
    /// The engine `name` as an agent of the Runtime, or `None` when the app linked no such engine.
    fn hold(&self, name: &str) -> Result<Option<AgentStream>, String> {
        let mut engines = self.0.lock().expect("engines lock poisoned");
        let Some(engine) = engines.get_mut(name) else { return Ok(None) };
        let mut heard = engine.heard.lock().expect("engine lock poisoned");
        if heard.is_some() {
            return Err(format!("the engine {name} is already held"));
        }
        let (said, mut saying) = mpsc::unbounded_channel::<String>();
        *heard = Some(said);
        drop(heard);
        let tell = match &engine.tell {
            Some(tell) => Arc::clone(tell),
            None => {
                let heard = Arc::clone(&engine.heard);
                let tell = (engine.start)(Arc::new(move |line| {
                    // Nobody holds the engine: what it says then is for nobody.
                    if let Some(said) = heard.lock().expect("engine lock poisoned").as_ref() {
                        drop(said.send(line));
                    }
                }));
                engine.tell = Some(Arc::clone(&tell));
                tell
            }
        };

        let (input, told) = tokio::io::duplex(PIPE_BYTES);
        tokio::spawn(async move {
            let mut told = BufReader::new(told).lines();
            while let Ok(Some(line)) = told.next_line().await {
                tell(line);
            }
        });
        let (mut says, output) = tokio::io::duplex(PIPE_BYTES);
        tokio::spawn(async move {
            // Ends when the agent is let go of, and `output` with it: that is the agent's exit.
            while let Some(line) = saying.recv().await {
                if says.write_all(format!("{line}\n").as_bytes()).await.is_err() {
                    break;
                }
            }
        });
        let heard = Arc::clone(&engine.heard);
        Ok(Some(AgentStream {
            input: Box::new(input),
            output: Box::new(output),
            stop: Box::new(move || {
                heard.lock().expect("engine lock poisoned").take();
                Ok(())
            }),
            connected: None,
        }))
    }
}

struct Launcher(Arc<Engines>);

#[async_trait]
impl AgentLauncher for Launcher {
    async fn prepare(
        &self, _agent_id: &str, _owner_id: &str, params: Value,
    ) -> Result<(Command, AgentMetadata), String> {
        let engine = params.get("engine").and_then(Value::as_str).unwrap_or_default();
        Err(format!("no engine named {engine:?} is linked into this app, and it starts no processes"))
    }

    async fn connect(
        &self, _agent_id: &str, owner_id: &str, params: &Value,
    ) -> Result<Option<(AgentStream, AgentMetadata)>, String> {
        if let Some(remote) = remote_agent(owner_id, params)? {
            return Ok(Some(remote));
        }
        let label = |name: &str| params.get(name).and_then(Value::as_str).unwrap_or_default().to_string();
        let Some(stream) = self.0.hold(&label("engine"))? else { return Ok(None) };
        Ok(Some((
            stream,
            AgentMetadata {
                owner_id: owner_id.to_string(),
                engine: label("engine"),
                provider: label("provider"),
                provider_revision: params.get("providerRevision").and_then(Value::as_u64),
                model: label("model"),
                connection: label("connection"),
            },
        )))
    }

    fn version(&self) -> String {
        env!("CARGO_PKG_VERSION").to_string()
    }
}

/// A running Runtime, as the app holds it.
pub struct Embedded {
    lines: mpsc::UnboundedSender<String>,
    engines: Arc<Engines>,
}

impl Embedded {
    /// Starts the Runtime on a thread of its own. It keeps what it records under `storage`, and gives `receive`
    /// each line it sends. It lives as long as the app.
    pub fn start(storage: &Path, receive: Lines) -> Result<Self, String> {
        let runtime =
            Arc::new(Runtime::with_storage(Journal::open(storage.join("sessions"))?, AttentionStore::open(storage)?));
        let engines = Arc::new(Engines::default());
        let launcher = Arc::new(Launcher(Arc::clone(&engines)));
        let (lines, mut incoming) = mpsc::unbounded_channel::<String>();
        let serving = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| format!("start the Runtime: {error}"))?;
        std::thread::Builder::new()
            .name("runtime".to_string())
            .spawn(move || {
                let told = Arc::clone(&receive);
                let served: io::Result<()> = serving.block_on(async move {
                    let server = RuntimeServer::new(runtime, launcher, Arc::new(NoExtension), String::new());
                    let (mut asks, asked) = tokio::io::duplex(PIPE_BYTES);
                    tokio::spawn(async move {
                        while let Some(line) = incoming.recv().await {
                            if asks.write_all(format!("{line}\n").as_bytes()).await.is_err() {
                                break;
                            }
                        }
                    });
                    let (answers, answered) = tokio::io::duplex(PIPE_BYTES);
                    tokio::spawn(async move {
                        let mut answered = BufReader::new(answered).lines();
                        while let Ok(Some(line)) = answered.next_line().await {
                            if !RAW_FRAMES.iter().any(|event| line.starts_with(event)) {
                                told(line);
                            }
                        }
                    });
                    alwith_runtime_stdio::serve(server, BufReader::new(asked), answers, std::future::pending()).await
                });
                // A Runtime that could not go on tells the app why, which then has no Runtime.
                let reason = served.err().map_or_else(|| "the Runtime ended".to_string(), |error| error.to_string());
                receive(serde_json::json!({ "type": "stopped", "reason": reason }).to_string());
            })
            .map_err(|error| format!("start the Runtime: {error}"))?;
        Ok(Self { lines, engines })
    }

    /// Gives the Runtime one line of its protocol.
    pub fn send(&self, line: String) {
        self.lines.send(line).expect("the Runtime is running");
    }

    /// Names an engine linked into the app. A `start` whose `launch` is `{"engine": name}` then holds it.
    pub fn engine(&self, name: &str, start: EngineStart) {
        let engine = Engine { start, tell: None, heard: Arc::default() };
        self.engines.0.lock().expect("engines lock poisoned").insert(name.to_string(), engine);
    }
}
