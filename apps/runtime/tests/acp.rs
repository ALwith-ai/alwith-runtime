//! The program itself, as another machine meets it: started with `--acp`, speaking its own protocol on stdio at
//! the same time, and held from a second program through a `launch` that names it.

use std::process::Stdio;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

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
        let engines = json!({ "fake": { "command": alwith_runtime_fixture::agent(), "args": ["link"] } });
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
        json!({ "address": address, "fingerprint": fingerprint, "links": [], "devices": [] })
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

// Devices are let in one by one, each under a token of its own and each shown as much as the host says. One is
// taken back without the others noticing: what it holds ends, and its token lets nobody in any more.
#[tokio::test]
async fn a_device_is_let_in_by_itself_and_taken_back_by_itself() {
    let mut far = Program::start(&[], &[]).await;
    let open = tempfile::tempdir().unwrap();
    let served = far
        .call(
            "acpServe",
            json!({
                "address": "127.0.0.1:0", "launch": { "engine": "fake", "provider": "theirs" }, "identity": null,
                "devices": [{ "name": "phone", "token": "of-the-phone" }],
            }),
        )
        .await
        .unwrap();
    let (address, fingerprint) = (served["address"].as_str().unwrap(), served["fingerprint"].as_str().unwrap());
    let remote =
        |token: &str| json!({ "url": format!("wss://{address}/acp"), "token": token, "fingerprint": fingerprint });
    let held =
        |agent: &str, token: &str| json!({ "agentId": agent, "launch": { "remote": remote(token), "engine": "fake" } });
    let new = |agent: &str, cwd: &str| json!({ "agentId": agent, "method": "session/new", "params": { "cwd": cwd } });

    // One more is let in while it serves, confined to a directory.
    far.call("acpAllow", json!({ "name": "tablet", "token": "of-the-tablet", "roots": [open.path()] })).await.unwrap();
    let mut near = Program::start(&[], &[]).await;
    near.call("start", held("phone", "of-the-phone")).await.unwrap();
    near.call("start", held("tablet", "of-the-tablet")).await.unwrap();
    assert_eq!(near.call("acpRequest", new("phone", "/")).await.unwrap(), json!({ "sessionId": "s1" }));
    assert!(near.call("acpRequest", new("tablet", "/")).await.is_err());
    let inside = open.path().to_str().unwrap();
    assert_eq!(near.call("acpRequest", new("tablet", inside)).await.unwrap(), json!({ "sessionId": "s2" }));
    // Each has the one link it opened. Which of the two arrived first is theirs to race for.
    let devices = far.call("acpServing", Value::Null).await.unwrap()["devices"].clone();
    let seen: Vec<(&str, Vec<bool>)> = devices
        .as_array()
        .unwrap()
        .iter()
        .map(|device| {
            let links = device["links"].as_array().unwrap();
            (device["name"].as_str().unwrap(), links.iter().map(|link| link["connected"] == true).collect())
        })
        .collect();
    assert_eq!(seen, [("phone", vec![true]), ("tablet", vec![true])]);

    // The tablet is taken back. Its agent ends on the other side; the phone's goes on.
    far.call("acpRevoke", json!({ "name": "tablet" })).await.unwrap();
    while near.call("agents", Value::Null).await.unwrap().as_array().unwrap().len() != 1 {
        tokio::task::yield_now().await;
    }
    assert_eq!(near.call("agents", Value::Null).await.unwrap()[0]["agentId"], json!("phone"));
    assert_eq!(near.call("acpRequest", new("phone", "/")).await.unwrap(), json!({ "sessionId": "s3" }));
    assert_eq!(far.call("acpServing", Value::Null).await.unwrap()["devices"].as_array().unwrap().len(), 1);
    // Let in again under another token, it is a device again, and holds nothing of what it held.
    far.call("acpAllow", json!({ "name": "tablet", "token": "another", "roots": [open.path()] })).await.unwrap();
    near.call("start", held("tablet", "another")).await.unwrap();
    assert_eq!(near.call("acpRequest", new("tablet", inside)).await.unwrap(), json!({ "sessionId": "s4" }));
}

// Told to end by a signal, the program ends although its host still holds its input open: a supervisor that
// stops it is not kept waiting, and a container it runs in is not killed after a grace period.
#[cfg(unix)]
#[tokio::test]
async fn told_to_end_it_ends_while_its_host_still_holds_its_input() {
    let mut program = Program::start(&[], &[]).await;
    assert_eq!(program.call("acpServing", Value::Null).await.unwrap(), Value::Null);
    let pid = program._child.id().expect("the program runs") as libc::pid_t;
    // SAFETY: the signal goes to the child this test started and still holds.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
    let ended = tokio::time::timeout(Duration::from_secs(5), program._child.wait()).await;
    assert!(ended.expect("it ends without its input being closed").unwrap().success());
    drop(program.stdin);
}
