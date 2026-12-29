//! The program itself, as another machine meets it: started with `--acp`, speaking its own protocol on stdio at
//! the same time, and held from a second program through a `launch` that names it.
//! The agent in these tests is a script of the system's Python, as in the unit tests: Unix only.
#![cfg(unix)]

use std::process::Stdio;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

const AGENT: &str = r#"
import json,sys
opened=0
for line in sys.stdin:
    frame=json.loads(line)
    if frame.get('method')=='session/new':
        opened+=1
        print(json.dumps({'jsonrpc':'2.0','id':frame['id'],'result':{'sessionId':'s%d'%opened}}),flush=True)
    elif 'id' in frame and 'method' in frame:
        print(json.dumps({'jsonrpc':'2.0','id':frame['id'],'result':{'heard':frame['params']}}),flush=True)
"#;

fn python() -> String {
    std::env::split_paths(&std::env::var_os("PATH").expect("PATH"))
        .map(|directory| directory.join("python3"))
        .find(|candidate| candidate.is_file())
        .expect("python3 on PATH")
        .to_string_lossy()
        .into_owned()
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

struct Program {
    _child: Child,
    stdin: ChildStdin,
    stdout: tokio::io::Lines<BufReader<ChildStdout>>,
    next_id: u64,
}

impl Program {
    /// One Runtime on stdio, with its own storage. `extra` adds arguments and environment.
    async fn start(arguments: &[String], environment: &[(&str, String)]) -> Self {
        let storage = tempfile::tempdir().unwrap().keep();
        let engines = json!({ "fake": { "command": python(), "args": ["-c", AGENT] } });
        let mut command = Command::new(env!("CARGO_BIN_EXE_alwith-runtime"));
        command
            .args(arguments)
            .env("ALWITH_RUNTIME_ENGINES", engines.to_string())
            .env("ALWITH_RUNTIME_JOURNAL", storage.join("sessions"))
            .env("ALWITH_RUNTIME_ATTENTION", &storage)
            .envs(environment.iter().map(|(name, value)| (*name, value.clone())))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let mut child = command.spawn().expect("start alwith-runtime");
        let stdin = child.stdin.take().unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap()).lines();
        let ready: Value = serde_json::from_str(&stdout.next_line().await.unwrap().expect("ready line")).unwrap();
        assert_eq!(ready["transport"], "stdio");
        Self { _child: child, stdin, stdout, next_id: 1 }
    }

    /// One request of the Runtime's own protocol, and its answer.
    async fn call(&mut self, method: &str, params: Value) -> Result<Value, Value> {
        let id = self.next_id;
        self.next_id += 1;
        // A method that takes nothing is sent without `params`.
        let mut request = json!({ "id": id, "method": method });
        if !params.is_null() {
            request["params"] = params;
        }
        self.stdin.write_all(format!("{request}\n").as_bytes()).await.unwrap();
        loop {
            let line = tokio::time::timeout(Duration::from_secs(20), self.stdout.next_line()).await.expect("an answer");
            let frame: Value = serde_json::from_str(&line.unwrap().expect("stdout is open")).unwrap();
            if frame.get("id").and_then(Value::as_u64) != Some(id) {
                continue;
            }
            return match frame.get("error") {
                Some(error) if !error.is_null() => Err(error.clone()),
                _ => Ok(frame["result"].clone()),
            };
        }
    }
}

#[tokio::test]
async fn one_program_serves_acp_next_to_stdio_and_another_holds_its_agent() {
    let port = free_port();
    let granted = tempfile::tempdir().unwrap();
    let mut far = Program::start(
        &["--acp".to_string(), format!("127.0.0.1:{port}")],
        &[
            ("ALWITH_RUNTIME_ACP_TOKEN", "word".to_string()),
            ("ALWITH_RUNTIME_ACP_LAUNCH", json!({ "engine": "fake", "provider": "theirs" }).to_string()),
            ("ALWITH_RUNTIME_ACP_ROOTS", json!([granted.path()]).to_string()),
        ],
    )
    .await;
    // Its own protocol answers on stdio while it serves the other one.
    assert!(far.call("version", Value::Null).await.unwrap().is_string());
    assert_eq!(far.call("agents", Value::Null).await.unwrap(), json!([]));

    let mut near = Program::start(&[], &[]).await;
    let launch = json!({
        "remote": { "url": format!("ws://127.0.0.1:{port}/acp"), "token": "word" },
        "engine": "fake", "provider": "theirs", "model": "far"
    });
    near.call("start", json!({ "agentId": "far", "launch": launch })).await.unwrap();
    let agents = near.call("agents", Value::Null).await.unwrap();
    assert_eq!((&agents[0]["agentId"], &agents[0]["pid"]), (&json!("far"), &Value::Null));
    // An agent on another machine says whether it can be reached right now; one of this machine has nothing to say.
    while near.call("agents", Value::Null).await.unwrap()[0]["connected"] != json!(true) {
        tokio::task::yield_now().await;
    }

    // Outside what was granted there is no session; inside there is, on the far program's agent.
    let outside =
        near.call("acpRequest", json!({ "agentId": "far", "method": "session/new", "params": { "cwd": "/" } })).await;
    assert!(outside.unwrap_err()["message"].as_str().unwrap().contains("not open"));
    let opened = near
        .call("acpRequest", json!({ "agentId": "far", "method": "session/new", "params": { "cwd": granted.path() } }))
        .await
        .unwrap();
    assert_eq!(opened, json!({ "sessionId": "s1" }));
    let answer = near
        .call("acpRequest", json!({ "agentId": "far", "method": "session/prompt", "params": { "sessionId": "s1" } }))
        .await
        .unwrap();
    assert_eq!(answer, json!({ "heard": { "sessionId": "s1" } }));

    let theirs = far.call("agents", Value::Null).await.unwrap();
    assert_eq!((&theirs[0]["agentId"], &theirs[0]["provider"]), (&json!("acp"), &json!("theirs")));
    assert_eq!(theirs[0]["connected"], Value::Null);
    let states = far.call("runStates", Value::Null).await.unwrap();
    assert_eq!((&states[0]["sessionId"], &states[0]["owner"]), (&json!("s1"), &json!("remote:1")));
}

// The host decides while it runs: nothing is served until it asks, what is served is TLS under a certificate of
// its own that the other program trusts by fingerprint, and taking it back ends what the other program holds.
#[tokio::test]
async fn a_running_program_starts_and_stops_serving_acp_when_its_host_says() {
    let mut far = Program::start(&[], &[]).await;
    assert_eq!(far.call("acpServing", Value::Null).await.unwrap(), Value::Null);
    // A host that has no certificate yet says so with `null`, and keeps the one it is answered.
    let serve = json!({
        "address": "127.0.0.1:0", "token": "word", "launch": { "engine": "fake", "provider": "theirs" }, "identity": null
    });
    let served = far.call("acpServe", serve.clone()).await.unwrap();
    let (address, fingerprint) = (served["address"].as_str().unwrap(), served["fingerprint"].as_str().unwrap());
    assert_eq!(
        far.call("acpServing", Value::Null).await.unwrap(),
        json!({ "address": address, "fingerprint": fingerprint, "links": [] })
    );
    assert!(far.call("acpServe", serve.clone()).await.unwrap_err()["message"].as_str().unwrap().contains("already"));

    let mut near = Program::start(&[], &[]).await;
    let remote = json!({ "url": format!("wss://{address}/acp"), "token": "word", "fingerprint": fingerprint });
    near.call("start", json!({ "agentId": "far", "launch": { "remote": remote, "engine": "fake" } })).await.unwrap();
    let opened = near
        .call("acpRequest", json!({ "agentId": "far", "method": "session/new", "params": { "cwd": "/" } }))
        .await
        .unwrap();
    assert_eq!(opened, json!({ "sessionId": "s1" }));
    assert_eq!(far.call("acpServing", Value::Null).await.unwrap()["links"], json!([{ "link": 1, "connected": true }]));
    assert_eq!(far.call("agents", Value::Null).await.unwrap()[0]["agentId"], json!("acp"));

    assert_eq!(far.call("acpStop", Value::Null).await.unwrap(), Value::Null);
    assert_eq!(far.call("acpServing", Value::Null).await.unwrap(), Value::Null);
    while near.call("agents", Value::Null).await.unwrap() != json!([]) {
        tokio::task::yield_now().await;
    }
    while far.call("agents", Value::Null).await.unwrap() != json!([]) {
        tokio::task::yield_now().await;
    }

    // Served again under the identity the host kept, the fingerprint is the one the other side was told.
    let mut again = serve;
    again["identity"] = served["identity"].clone();
    assert_eq!(far.call("acpServe", again).await.unwrap()["fingerprint"], json!(fingerprint));
}
