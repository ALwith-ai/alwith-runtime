//! The agents the tests start, one program for all of them. The first argument names the agent; each reads one
//! JSON frame a line on stdin and writes its frames a line each on stdout, as an engine does.

use std::collections::HashMap;
use std::io::Write;
use std::process::{Command, Stdio};
use std::time::Duration;

use serde_json::{Value, json};

fn out(frame: Value) {
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{frame}").unwrap();
    stdout.flush().unwrap();
}

fn frames() -> impl Iterator<Item = Value> {
    std::io::stdin().lines().map(|line| serde_json::from_str(&line.unwrap()).unwrap())
}

fn result(id: &Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

fn said(session: &str, text: &str) -> Value {
    let update = json!({ "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": text } });
    json!({ "jsonrpc": "2.0", "method": "session/update", "params": { "sessionId": session, "update": update } })
}

fn asks(session: &str) -> Value {
    let id = format!("ask-{session}");
    json!({ "jsonrpc": "2.0", "id": id, "method": "session/request_permission", "params": { "sessionId": session } })
}

/// Says back every line it is told.
fn cat() {
    let mut stdout = std::io::stdout().lock();
    for line in std::io::stdin().lines() {
        writeln!(stdout, "{}", line.unwrap()).unwrap();
        stdout.flush().unwrap();
    }
}

/// Says each of its arguments on a line of its own, and leaves.
fn lines(said: impl Iterator<Item = String>) {
    let mut stdout = std::io::stdout().lock();
    for line in said {
        writeln!(stdout, "{line}").unwrap();
    }
    stdout.flush().unwrap();
}

/// Answers `test/big` with more than a frame may hold, asks as much of the client on `test/ask` and answers with
/// what it was told, and answers `test/small` in a word.
fn big() {
    let big = "x".repeat(33 * 1024 * 1024);
    let mut frames = frames();
    while let Some(frame) = frames.next() {
        match frame["method"].as_str() {
            Some("test/big") => out(result(&frame["id"], json!({ "data": big }))),
            Some("test/ask") => {
                let question = json!({ "data": big });
                out(json!({ "jsonrpc": "2.0", "id": "agent-1", "method": "test/question", "params": question }));
                let answer = frames.next().expect("an answer to test/question");
                out(result(&frame["id"], answer));
            }
            Some("test/small") => out(result(&frame["id"], json!("ok"))),
            _ => {}
        }
    }
}

/// Answers every request with the id it came under.
fn echo_id() {
    for frame in frames() {
        if frame.get("id").is_some() && frame.get("method").is_some() {
            out(result(&frame["id"], json!({ "id": frame["id"] })));
        }
    }
}

/// Answers nothing until it is cancelled or told to finish, and says which happened.
fn cancel() {
    for frame in frames() {
        match frame["method"].as_str() {
            Some("$/cancel_request") => {
                let id = &frame["params"]["requestId"];
                out(json!({ "jsonrpc": "2.0", "method": "test/cancelled", "params": { "requestId": id } }));
                let error = json!({ "code": -32800, "message": "Request cancelled" });
                out(json!({ "jsonrpc": "2.0", "id": id, "error": error }));
            }
            Some("test/finish") => out(json!({ "jsonrpc": "2.0", "method": "test/finished", "params": {} })),
            _ => {}
        }
    }
}

/// Takes a credential, and repeats it both in its answer and on stderr.
fn credentials() {
    for frame in frames() {
        assert_eq!(frame["params"]["_meta"]["codex"]["bearerToken"], "private-provider-token");
        eprintln!("upstream rejected private-provider-token");
        out(result(&frame["id"], json!({ "received": true, "echo": "private-provider-token" })));
    }
}

/// Resumes any session, refuses the provider named `rejected` and takes any other.
fn provider() {
    for frame in frames() {
        let id = &frame["id"];
        if frame["method"] == "session/resume" {
            out(result(id, json!({ "sessionId": frame["params"]["sessionId"] })));
        } else if frame["params"]["_meta"]["alwith"]["providerId"] == "rejected" {
            out(json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32000, "message": "provider rejected" } }));
        } else {
            assert_eq!(frame["params"]["providerId"], "main");
            out(result(id, json!({})));
        }
    }
}

/// Opens sessions `s1`, `s2`..., asks one permission a turn, and ends the turn with the answer it got.
fn sessions() {
    let mut opened = 0;
    let mut turns: HashMap<String, Value> = HashMap::new();
    for frame in frames() {
        match frame["method"].as_str() {
            Some("session/new") => {
                opened += 1;
                out(result(&frame["id"], json!({ "sessionId": format!("s{opened}") })));
            }
            Some("session/prompt") => {
                let session = frame["params"]["sessionId"].as_str().unwrap();
                turns.insert(format!("ask-{session}"), frame["id"].clone());
                out(asks(session));
            }
            Some(_) => {}
            None => {
                if let Some(turn) = frame["id"].as_str().and_then(|id| turns.remove(id)) {
                    out(result(&turn, json!({ "answer": frame.get("result") })));
                }
            }
        }
    }
}

/// Opens sessions `s1`, `s2`... and lists them, says one thing and asks one permission a turn, and ends the turn
/// with the answer it got.
fn host() {
    let mut lists = 0;
    let mut cwds: Vec<Value> = Vec::new();
    let mut turns: HashMap<String, Value> = HashMap::new();
    for frame in frames() {
        let id = &frame["id"];
        match frame["method"].as_str() {
            Some("initialize") => out(result(id, json!({ "protocolVersion": 2, "capabilities": {} }))),
            Some("session/new") => {
                cwds.push(frame["params"].get("cwd").cloned().unwrap_or_else(|| json!("/")));
                out(result(id, json!({ "sessionId": format!("s{}", cwds.len()) })));
            }
            Some("session/resume") => out(result(id, json!({ "listed": lists }))),
            Some("session/list") => {
                lists += 1;
                let sessions: Vec<Value> = cwds
                    .iter()
                    .enumerate()
                    .map(|(index, cwd)| json!({ "sessionId": format!("s{}", index + 1), "cwd": cwd }))
                    .collect();
                out(result(id, json!({ "sessions": sessions })));
            }
            Some("session/prompt") => {
                let session = frame["params"]["sessionId"].as_str().unwrap();
                turns.insert(format!("ask-{session}"), id.clone());
                out(said(session, "working"));
                out(asks(session));
            }
            // Something of its own beside the protocol, about the machine it runs on.
            Some("_test/where") => out(result(id, json!({ "home": "/home/of/the/machine" }))),
            Some(_) => {}
            None => {
                let Some(answered) = id.as_str() else { continue };
                if let Some(turn) = turns.remove(answered) {
                    out(said(answered.strip_prefix("ask-").unwrap(), "done"));
                    out(result(&turn, json!({ "stopReason": "end_turn", "answer": frame.get("result") })));
                }
            }
        }
    }
}

/// Opens sessions `s1`, `s2`..., asks a permission when told to, and answers any other request with what it heard.
fn link() {
    let mut opened = 0;
    for frame in frames() {
        match frame["method"].as_str() {
            Some("session/new") => {
                opened += 1;
                out(result(&frame["id"], json!({ "sessionId": format!("s{opened}") })));
            }
            Some("_test/ask") => out(asks(frame["params"]["sessionId"].as_str().unwrap())),
            Some(_) if frame.get("id").is_some() => out(result(&frame["id"], json!({ "heard": frame["params"] }))),
            _ => {}
        }
    }
}

/// Starts a second process on its own stdout, and waits for it: the second says `ready` and stays.
fn descendant() {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .arg("stay")
        .stdin(Stdio::null())
        .spawn()
        .expect("start the descendant");
    child.wait().unwrap();
}

fn stay() {
    lines(["ready".to_string()].into_iter());
    std::thread::sleep(Duration::from_secs(60));
}

fn main() {
    let mut arguments = std::env::args().skip(1);
    let agent = arguments.next().expect("the agent's name");
    match agent.as_str() {
        "cat" => cat(),
        "lines" => lines(arguments),
        "leave" => {}
        "big" => big(),
        "echo-id" => echo_id(),
        "cancel" => cancel(),
        "credentials" => credentials(),
        "provider" => provider(),
        "sessions" => sessions(),
        "host" => host(),
        "link" => link(),
        "descendant" => descendant(),
        "stay" => stay(),
        other => panic!("no agent named {other}"),
    }
}
