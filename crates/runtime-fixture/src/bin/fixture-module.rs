//! A module: answers `echo`, refuses anything else, sends one event at startup and one ping to the Runtime, and
//! reports what the Runtime answers and announces.

use std::io::{BufRead, Write};

use serde_json::{Value, json};

fn out(frame: Value) {
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{frame}").unwrap();
    stdout.flush().unwrap();
}

fn main() {
    out(json!({ "type": "hello", "pid": 1 }));
    out(json!({ "id": 1, "method": "ping" }));
    for line in std::io::stdin().lock().lines() {
        let line = line.unwrap();
        if line.trim().is_empty() {
            continue;
        }
        let value: Value = serde_json::from_str(&line).unwrap();
        if let Some(method) = value.get("method").and_then(Value::as_str) {
            if method == "echo" {
                out(json!({ "id": value["id"], "result": value.get("params") }));
            } else {
                out(json!({ "id": value["id"], "error": { "code": -32601, "message": format!("unknown {method}") } }));
            }
        } else if value.get("id").is_some() {
            out(json!({ "type": "runtime-answered", "result": value.get("result") }));
        } else if let Some(event) = value.get("type") {
            out(json!({ "type": "saw-runtime-event", "event": event }));
        }
    }
}
