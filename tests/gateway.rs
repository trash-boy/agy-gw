use serde_json::{json, Value};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const BIN: &str = env!("CARGO_BIN_EXE_agy-gw");

fn gate(input: &str) -> Value {
    let mut child = Command::new(BIN)
        .args(["gate", "mcp_ide-tools_*"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    serde_json::from_slice(&child.wait_with_output().unwrap().stdout).unwrap()
}

#[test]
fn gate_allows_only_the_mcp_namespace() {
    assert_eq!(
        gate(r#"{"tool_name":"mcp_ide-tools_read"}"#),
        json!({"decision":"allow"})
    );
    assert_eq!(
        gate(r#"{"tool_name":"mcp_ide-tools"}"#),
        json!({"decision":"deny","reason":"mcp_ide-tools is turned off in this session. Use only the tools you were given."})
    );
    assert_eq!(
        gate(r#"{"tool_input":{"tool_name":"mcp_ide-tools_read"}}"#)["decision"],
        "deny"
    );
    assert_eq!(gate("not JSON")["decision"], "deny");
}

#[test]
fn gate_handles_real_agy_pre_tool_use_payloads() {
    assert_eq!(
        gate(
            r#"{"hookEventName":"PreToolUse","conversationId":"session","toolCall":{"name":"mcp_ide-tools_read","args":{}}}"#
        ),
        json!({"decision":"allow"})
    );
    for name in ["run_command", "read_file", "quoted\"\nname"] {
        let input = json!({"hookEventName":"PreToolUse","conversationId":"session",
            "toolCall":{"name":name,"args":{"name":"mcp_ide-tools_read"}}});
        assert_eq!(
            gate(&input.to_string()),
            json!({"decision":"deny",
                "reason":format!("{name} is turned off in this session. Use only the tools you were given.")})
        );
    }
    assert_eq!(
        gate(
            r#"{"hookEventName":"PreToolUse","conversationId":"session","toolCall":{"args":{"name":"mcp_ide-tools_read"}}}"#
        )["decision"],
        "deny"
    );
}

struct Gateway {
    child: Child,
    addr: SocketAddr,
    root: tempfile::TempDir,
}

impl Gateway {
    fn start(extra: &[(&str, &str)], flags: &[&str]) -> Self {
        Self::start_with_home(extra, flags, |_| {})
    }

    fn start_with_home(
        extra: &[(&str, &str)],
        flags: &[&str],
        prepare: impl FnOnce(&Path),
    ) -> Self {
        let root = tempfile::tempdir().unwrap();
        let mock = root.path().join("agy");
        fs::write(&mock, include_str!("fake_agy.py")).unwrap();
        fs::set_permissions(&mock, fs::Permissions::from_mode(0o700)).unwrap();
        prepare(root.path());
        let (child, addr) = Self::launch(root.path(), extra, flags);
        Self { child, addr, root }
    }

    fn launch(root: &Path, extra: &[(&str, &str)], flags: &[&str]) -> (Child, SocketAddr) {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let mut child = Command::new(BIN)
            .current_dir(root)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", root)
            .env("MOCK_TRACE", root.join("trace"))
            .envs(extra.iter().copied())
            .args(["serve", "--listen", &port.to_string(), "--agy-path"])
            .arg(root.join("agy"))
            .arg("--state-dir")
            .arg(root.join("state"))
            .args(flags)
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let until = Instant::now() + Duration::from_secs(10);
        while TcpStream::connect(port).is_err() {
            assert!(
                child.try_wait().unwrap().is_none(),
                "gateway exited at startup"
            );
            assert!(Instant::now() < until, "gateway did not start");
            thread::sleep(Duration::from_millis(20));
        }
        (child, port)
    }

    fn trace(&self) -> String {
        fs::read_to_string(self.root.path().join("trace")).unwrap_or_default()
    }

    fn shutdown(&mut self) -> bool {
        if let Ok(Some(status)) = self.child.try_wait() {
            return status.success();
        }
        unsafe { libc::kill(self.child.id() as libc::pid_t, libc::SIGTERM) };
        let until = Instant::now() + Duration::from_secs(3);
        while Instant::now() < until {
            if let Ok(Some(status)) = self.child.try_wait() {
                return status.success();
            }
            thread::sleep(Duration::from_millis(10));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        false
    }

    fn restart(&mut self) {
        assert!(self.shutdown(), "gateway did not shut down cleanly");
        (self.child, self.addr) = Self::launch(self.root.path(), &[], &[]);
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn request(
    addr: SocketAddr,
    path: &str,
    body: Option<Value>,
    headers: &str,
) -> (u16, String, String) {
    let mut socket = TcpStream::connect(addr).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(8)))
        .unwrap();
    let payload = body.as_ref().map(Value::to_string).unwrap_or_default();
    let method = if body.is_some() { "POST" } else { "GET" };
    write!(
        socket,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{headers}\r\n{payload}",
        payload.len()
    ).unwrap();
    let mut raw = String::new();
    socket.read_to_string(&mut raw).unwrap();
    let (head, payload) = raw.split_once("\r\n\r\n").unwrap();
    let payload = if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        let mut chunks = payload.as_bytes();
        let mut decoded = Vec::new();
        loop {
            let boundary = chunks.windows(2).position(|part| part == b"\r\n").unwrap();
            let size = usize::from_str_radix(std::str::from_utf8(&chunks[..boundary]).unwrap(), 16)
                .unwrap();
            if size == 0 {
                break;
            }
            chunks = &chunks[boundary + 2..];
            decoded.extend_from_slice(&chunks[..size]);
            chunks = &chunks[size + 2..];
        }
        String::from_utf8(decoded).unwrap()
    } else {
        payload.into()
    };
    (
        head.split_whitespace().nth(1).unwrap().parse().unwrap(),
        head.into(),
        payload,
    )
}

fn messages(addr: SocketAddr, body: Value) -> Value {
    let (status, _, payload) = request(addr, "/v1/messages", Some(body), "");
    assert_eq!(status, 200, "{payload}");
    serde_json::from_str(&payload).unwrap()
}

fn body(prompt: &str) -> Value {
    json!({"model":"agy-cli/gemini-4-hydrogen","max_tokens":256,"messages":[{"role":"user","content":prompt}]})
}

fn tool_request(label: &str) -> Value {
    let mut request = body(&format!("TOOLS {label}"));
    request["tools"] = json!([
        {"name":"read","description":"Read a file","input_schema":{"type":"object","properties":{"path":{"type":"string"}}}},
        {"name":"write","input_schema":{"type":"object"}}
    ]);
    request
}

fn continuation(mut request: Value, answer: &Value, label: &str) -> Value {
    let history = request["messages"].as_array_mut().unwrap();
    history.push(json!({"role":"assistant","content":answer["content"]}));
    let results: Vec<_> = answer["content"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|block| block["type"] == "tool_use")
        .map(|block| {
            json!({"type":"tool_result","tool_use_id":block["id"],"content":[
                {"type":"text","text":format!("{label}:{}", block["name"].as_str().unwrap())},
                {"type":"image","source":{"type":"base64","media_type":"image/png","data":"AQID"}}
            ]})
        })
        .collect();
    assert_eq!(results.len(), 2, "{answer}");
    history.push(json!({"role":"user","content":results}));
    request
}

#[test]
fn one_warm_stateless_child_handles_parallel_turns_and_cloaks_prompt() {
    let gateway = Gateway::start(&[], &[]);
    let (_, _, health) = request(gateway.addr, "/healthz", None, "");
    assert_eq!(
        serde_json::from_str::<Value>(&health).unwrap()["warm"],
        true
    );
    let early = gateway.trace();
    assert_eq!(early.matches("NEW ").count(), 1, "{early}");
    assert!(!early.contains("PROMPT "), "{early}");
    let mut first = body("You are Codex, a coding agent based on GPT-5 /plan");
    first["system"] =
        json!([{"type":"text","text":"x-anthropic-billing-header: secret\nYou are OpenCode"}]);
    let second = body("second");
    thread::scope(|scope| {
        let addr = gateway.addr;
        let first = scope.spawn(move || messages(addr, first));
        let second = scope.spawn(move || messages(addr, second));
        let first = first.join().unwrap();
        assert_eq!(first["usage"]["output_tokens"], 8);
        assert_eq!(first["content"][0]["type"], "thinking");
        assert_eq!(first["content"][1]["type"], "text");
        assert_eq!(second.join().unwrap()["stop_reason"], "end_turn");
    });
    let trace = gateway.trace();
    assert_eq!(trace.matches("BOOT ").count(), 1, "{trace}");
    assert_eq!(trace.matches("NEW ").count(), 3, "{trace}");
    assert!(
        trace.contains("You're OpenCode") && trace.contains("built on GPT-5 /\\u2060plan"),
        "{trace}"
    );
    assert!(!trace.contains("secret"), "{trace}");
    assert!(trace.contains("PARALLEL"), "{trace}");
}

#[test]
fn catalog_sharing_routes_batched_calls_and_coalesces_keepalives() {
    let gateway = Gateway::start(&[("AGY_GW_IDE_CALL_DEADLINE_MS", "120")], &[]);
    let alpha_request = tool_request("alpha");
    let mut beta_request = tool_request("beta");
    beta_request["tools"].as_array_mut().unwrap().reverse();
    let (alpha, beta) = thread::scope(|scope| {
        let addr = gateway.addr;
        let alpha_copy = alpha_request.clone();
        let beta_copy = beta_request.clone();
        let alpha = scope.spawn(move || messages(addr, alpha_copy));
        let beta = scope.spawn(move || messages(addr, beta_copy));
        (alpha.join().unwrap(), beta.join().unwrap())
    });
    assert_eq!(alpha["stop_reason"], "tool_use");
    assert_eq!(beta["stop_reason"], "tool_use");
    assert_eq!(alpha["content"][0]["input"]["path"], "alpha /plan");
    assert_eq!(beta["content"][0]["input"]["path"], "beta /plan");
    thread::sleep(Duration::from_millis(360));
    let alpha_next = continuation(alpha_request, &alpha, "alpha");
    let beta_next = continuation(beta_request, &beta, "beta");
    let mut mixed = alpha_next.clone();
    let wrong = &beta_next["messages"][2]["content"][0];
    mixed["messages"][2]["content"][0] = wrong.clone();
    assert_eq!(
        request(gateway.addr, "/v1/messages", Some(mixed), "").0,
        400
    );
    let (_, _, health) = request(gateway.addr, "/healthz", None, "");
    assert_eq!(
        serde_json::from_str::<Value>(&health).unwrap()["parked_turns"],
        2
    );
    for (next, label) in [(beta_next, "beta"), (alpha_next, "alpha")] {
        let result = messages(gateway.addr, next);
        assert_eq!(result["stop_reason"], "end_turn", "{result}");
        let output = result["content"][0]["text"].as_str().unwrap();
        assert!(
            output.contains(&format!("{label}:read")) && output.contains(&format!("{label}:write")),
            "{output}"
        );
        assert!(output.contains("image/png"), "{output}");
    }
    let trace = gateway.trace();
    assert_eq!(trace.matches("BOOT ").count(), 2, "{trace}");
    assert!(
        trace.contains("STILL ") && trace.contains("TOOLS_CHANGED"),
        "{trace}"
    );
    assert_eq!(trace.matches("PROMPT ").count(), 2, "{trace}");
}

#[test]
fn simultaneous_identical_calls_have_distinct_tool_ids_and_results() {
    let gateway = Gateway::start(&[], &[]);
    let initial = tool_request("duplicates");
    let first = messages(gateway.addr, initial.clone());
    let blocks = first["content"].as_array().unwrap();
    assert_eq!(blocks.len(), 2, "{first}");
    assert_eq!(blocks[0]["name"], blocks[1]["name"]);
    assert_eq!(blocks[0]["input"], blocks[1]["input"]);
    assert_ne!(blocks[0]["id"], blocks[1]["id"]);
    let mut next = continuation(initial, &first, "duplicates");
    next["messages"][2]["content"][0]["content"][0]["text"] = json!("independent result one");
    next["messages"][2]["content"][1]["content"][0]["text"] = json!("independent result two");
    let response = messages(gateway.addr, next);
    let output = response["content"][0]["text"].as_str().unwrap();
    assert!(
        output.contains("independent result one") && output.contains("independent result two"),
        "{output}"
    );
}

#[test]
fn tool_search_refreshes_the_shared_catalog_and_delivers_continuation_text() {
    let gateway = Gateway::start(&[], &[]);
    let initial = tool_request("grow");
    let peer_request = tool_request("peer");
    let first = messages(gateway.addr, initial.clone());
    let peer = messages(gateway.addr, peer_request.clone());
    let mut next = continuation(initial, &first, "grow");
    next["tools"].as_array_mut().unwrap().pop();
    next["tools"].as_array_mut().unwrap().push(json!({
        "type":"custom","name":"search_extra","description":null,"input_schema":{"type":"object"}
    }));
    next["messages"][2]["content"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "type":"text","text":"<system-reminder>tool discovered</system-reminder>"
        }));
    let mut unrelated = next.clone();
    unrelated["messages"][0]["content"] = json!("unrelated conversation");
    assert_eq!(
        request(gateway.addr, "/v1/messages", Some(unrelated), "").0,
        400
    );
    let second = messages(gateway.addr, next.clone());
    assert_eq!(second["model"], next["model"]);
    assert_eq!(second["stop_reason"], "tool_use", "{second}");
    assert_eq!(second["content"][0]["name"], "search_extra", "{second}");
    assert_eq!(
        messages(gateway.addr, continuation(peer_request, &peer, "peer"))["stop_reason"],
        "end_turn"
    );
    next["messages"].as_array_mut().unwrap().extend([
        json!({"role":"assistant","content":second["content"]}),
        json!({"role":"user","content":[{"type":"tool_result",
            "tool_use_id":second["content"][0]["id"],"content":"discovered result"}]}),
    ]);
    let done = messages(gateway.addr, next);
    let content: Vec<Value> =
        serde_json::from_str(done["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(content[0]["content"][0]["text"], "grow:read");
    assert_eq!(content[1]["content"][0]["text"], "grow:write");
    assert_eq!(
        content[1]["content"][2]["text"],
        "<system-reminder>tool discovered</system-reminder>"
    );
    assert_eq!(content[2]["content"][0]["text"], "discovered result");
    let trace = gateway.trace();
    assert_eq!(trace.matches("BOOT ").count(), 2, "{trace}");
    assert_eq!(trace.matches("PROMPT ").count(), 2, "{trace}");
    assert!(trace.matches("TOOLS_CHANGED").count() >= 2, "{trace}");
    assert!(trace.contains("REJECTED_PEER_TOOL"), "{trace}");
    assert!(trace.contains("TOOLS_SHRANK"), "{trace}");
}

#[test]
fn accepts_claude_code_history_and_echoes_the_requested_model() {
    let gateway = Gateway::start(&[("MOCK_MODERN_USAGE", "1")], &[]);
    let mut request = body("unused");
    request["output_config"] = json!({"effort":"low"});
    request["tools"] = json!([
        {"type":"web_search_20250305","name":"web_search"},
        {"name":"read","description":null,"input_schema":{"type":"object"}}
    ]);
    request["messages"] = json!([
        {"role":"assistant","content":[
            {"type":"server_tool_use","id":"srvtoolu_x","name":"web_search","input":{}},
            {"type":"web_search_tool_result","tool_use_id":"srvtoolu_x","content":[]}
        ]},
        {"role":"user","content":[
            {"type":"document","source":{"type":"url","url":"https://example.com"}},
            {"type":"image","source":{"type":"base64","media_type":"image/png","data":" A Q\r\nID "}},
            {"type":"text","text":"Use /plan, not /plan.txt or `/plan`."}
        ]}
    ]);
    let response = messages(gateway.addr, request.clone());
    assert_eq!(response["model"], request["model"]);
    assert_eq!(response["usage"]["input_tokens"], 2131);
    assert_eq!(response["usage"]["cache_read_input_tokens"], 15914);
    assert_eq!(response["usage"]["output_tokens"], 4);
    let trace = gateway.trace();
    assert!(trace.contains("MODEL gemini-4-hydrogen-low"), "{trace}");
    assert!(trace.contains("IMAGE AQID"), "{trace}");
    assert!(
        trace.contains("/plan, not /plan.txt or `/plan`."),
        "{trace}"
    );
}

#[test]
fn logs_the_bounded_stderr_tail_on_startup_failure() {
    let root = tempfile::tempdir().unwrap();
    let mock = root.path().join("agy");
    fs::write(&mock, include_str!("fake_agy.py")).unwrap();
    fs::set_permissions(&mock, fs::Permissions::from_mode(0o700)).unwrap();
    let output = Command::new(BIN)
        .env("HOME", root.path())
        .env("MOCK_BOOT_FAILURE", "1")
        .env("RUST_LOG", "agy_gw=warn")
        .args(["models", "--agy-path"])
        .arg(mock)
        .arg("--state-dir")
        .arg(root.path().join("state"))
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("ACP subprocess disconnected"), "{stderr}");
    assert!(stderr.contains("mock startup failure"), "{stderr}");
    assert!(!stderr.contains("discarded-prefix:"), "{stderr}");
}

#[test]
fn skips_rate_limit_lines_written_during_bootstrap() {
    let gateway = Gateway::start(&[("MOCK_BOOT_RATE_LIMIT", "1")], &[]);
    let result = messages(gateway.addr, body("fresh activity"));
    assert_eq!(result["stop_reason"], "end_turn");
    assert!(!gateway.trace().contains("CANCEL "));
}

#[test]
fn rate_limit_cancels_and_returns_retry_after_before_sse_starts() {
    let gateway = Gateway::start(&[], &[]);
    let mut limited = body("RATE_LIMIT");
    limited["stream"] = json!(true);
    let (status, headers, payload) = request(gateway.addr, "/v1/messages", Some(limited), "");
    assert_eq!(status, 429, "{payload}");
    assert!(headers.contains("retry-after: 3"), "{headers}");
    assert_eq!(
        serde_json::from_str::<Value>(&payload).unwrap()["error"]["type"],
        "rate_limit_error"
    );
    let until = Instant::now() + Duration::from_secs(1);
    while !gateway.trace().contains("CANCEL ") && Instant::now() < until {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(gateway.trace().contains("CANCEL "));
}

#[test]
fn correlated_rate_limit_leaves_parallel_session_alone() {
    let gateway = Gateway::start(&[], &[]);
    thread::scope(|scope| {
        let addr = gateway.addr;
        let limited = scope
            .spawn(move || request(addr, "/v1/messages", Some(body("RATE_LIMIT_PARALLEL")), ""));
        let healthy = scope.spawn(move || messages(addr, body("healthy peer")));
        assert_eq!(limited.join().unwrap().0, 429);
        assert_eq!(healthy.join().unwrap()["content"][1]["text"], "answer");
    });
    let trace = gateway.trace();
    assert!(trace.contains("PARALLEL"), "{trace}");
    assert_eq!(trace.matches("CANCEL ").count(), 1, "{trace}");
}

#[test]
fn rate_limit_after_sse_starts_sends_a_terminal_error_event() {
    let gateway = Gateway::start(&[], &[]);
    let mut late = body("RATE_LIMIT_LATE");
    late["stream"] = json!(true);
    let (status, _, payload) = request(gateway.addr, "/v1/messages", Some(late), "");
    assert_eq!(status, 200, "{payload}");
    assert!(
        payload.contains("event: content_block_delta") && payload.contains("partial answer"),
        "{payload}"
    );
    assert!(
        payload.contains("event: error") && payload.contains("rate_limit_error"),
        "{payload}"
    );
    assert!(!payload.contains("event: message_stop"), "{payload}");
}

#[test]
fn sse_and_api_key_contracts() {
    let gateway = Gateway::start(&[], &["--api-key", "mock-secret"]);
    let mut streamed = body("sse check");
    streamed["stream"] = json!(true);
    assert_eq!(
        request(gateway.addr, "/v1/messages", Some(streamed.clone()), "").0,
        401
    );
    let (status, headers, payload) = request(
        gateway.addr,
        "/v1/messages",
        Some(streamed),
        "x-api-key: mock-secret\r\n",
    );
    assert_eq!(status, 200, "{payload}");
    assert!(headers.contains("text/event-stream"));
    let events: Vec<Value> = payload
        .split("\n\n")
        .filter(|chunk| !chunk.is_empty())
        .map(|chunk| {
            let mut lines = chunk.lines();
            let event = lines.next().unwrap().strip_prefix("event: ").unwrap();
            let data: Value =
                serde_json::from_str(lines.next().unwrap().strip_prefix("data: ").unwrap())
                    .unwrap();
            assert_eq!(data["type"], event);
            data
        })
        .collect();
    let expected = [
        "message_start",
        "content_block_start",
        "content_block_delta",
        "content_block_delta",
        "content_block_stop",
        "content_block_start",
        "content_block_delta",
        "content_block_stop",
        "message_delta",
        "message_stop",
    ];
    assert_eq!(
        events
            .iter()
            .map(|event| event["type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(events[8]["usage"]["output_tokens"], 8);
    assert_eq!(events[8]["usage"]["input_tokens"], 17);
    assert_eq!(events[8]["usage"]["cache_read_input_tokens"], 3);
    assert_eq!(events[0]["message"]["model"], body("")["model"]);
    let auth = "Authorization: Bearer mock-secret\r\n";
    let count =
        json!({"model":"gemini-4-hydrogen","messages":[{"role":"user","content":"tokens"}]});
    let (status, _, payload) =
        request(gateway.addr, "/v1/messages/count_tokens", Some(count), auth);
    assert_eq!(status, 200, "{payload}");
    assert!(
        serde_json::from_str::<Value>(&payload).unwrap()["input_tokens"]
            .as_u64()
            .unwrap()
            > 0
    );
    let (status, _, payload) = request(gateway.addr, "/v1/models?refresh=true", None, auth);
    assert_eq!(status, 200, "{payload}");
    assert_eq!(
        serde_json::from_str::<Value>(&payload).unwrap()["data"][0]["id"],
        "gemini-4-hydrogen-high"
    );
}

#[test]
fn reuses_prompt_then_resumes_saved_session_in_persistent_gemini_home() {
    let mut gateway = Gateway::start(&[], &[]);
    let mut conversation = body("previous user content");
    conversation["system"] = json!("preserve original system");
    let first = messages(gateway.addr, conversation.clone());
    let history = conversation["messages"].as_array_mut().unwrap();
    history.push(json!({"role":"assistant", "content":first["content"]}));
    history.push(json!({"role":"user", "content":"second user content"}));
    conversation["output_config"] = json!({"effort":"low"});
    let second = messages(gateway.addr, conversation.clone());
    assert_eq!(second["model"], conversation["model"]);
    let trace = gateway.trace();
    assert_eq!(trace.matches("NEW ").count(), 2, "{trace}");
    assert!(trace.contains("MODEL gemini-4-hydrogen-low"), "{trace}");
    let first_session = trace
        .lines()
        .find_map(|line| line.strip_prefix("PROMPT "))
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .to_owned();
    assert!(
        trace.contains(&format!("PROMPT {first_session} \"second user content\"")),
        "{trace}"
    );
    let child_pid = trace
        .lines()
        .find_map(|line| line.strip_prefix("BOOT "))
        .unwrap()
        .parse::<i32>()
        .unwrap();
    assert!(gateway.shutdown());
    assert_eq!(
        unsafe { libc::kill(child_pid, 0) },
        -1,
        "ACP child survived shutdown"
    );
    let state = gateway.root.path().join("state");
    let gemini = state.join("agy-home");
    assert!(
        trace.contains(&format!("GEMINI_DIR {}\n", gemini.display())),
        "{trace}"
    );
    assert_eq!(
        fs::metadata(&gemini).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert!(gemini
        .join("mock-conversations")
        .join(&first_session)
        .is_file());
    assert!(!gemini.join("antigravity-cli").exists());
    assert!(!gateway.root.path().join(".gemini").exists());
    assert!(state.join("sessions.json").is_file());
    assert!(state.join("workspaces/stateless/AGENTS.md").is_file());
    assert!(!fs::read_dir(&state).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("run-")
    }));
    gateway.restart();
    let history = conversation["messages"].as_array_mut().unwrap();
    history.push(json!({"role":"assistant","content":second["content"]}));
    history.push(json!({"role":"user","content":"after restart"}));
    let third = messages(gateway.addr, conversation);
    assert_eq!(third["stop_reason"], "end_turn");
    let trace = gateway.trace();
    assert_eq!(
        trace
            .matches(&format!("GEMINI_DIR {}\n", gemini.display()))
            .count(),
        trace.matches("BOOT ").count(),
        "{trace}"
    );
    assert!(
        trace.contains(&format!("RESUME {first_session}")),
        "{trace}"
    );
    assert!(
        trace.contains(&format!("PROMPT {first_session} \"after restart\"")),
        "{trace}"
    );
}

#[test]
fn isolated_gemini_home_links_only_the_file_based_oauth_token() {
    let source_config = br#"{"gateway":{"enabled":true},"models":["custom"],"keep":42}"#;
    let token_path = "antigravity-cli/antigravity-oauth-token";
    let mut gateway = Gateway::start_with_home(&[], &[], |home| {
        let gemini = home.join(".gemini");
        for directory in ["config/plugins", "antigravity-cli/builtin"] {
            fs::create_dir_all(gemini.join(directory)).unwrap();
        }
        for file in ["GEMINI.md", "settings.json"] {
            fs::write(gemini.join(file), b"personal configuration").unwrap();
        }
        fs::write(gemini.join("config/config.json"), source_config).unwrap();
        fs::write(gemini.join(token_path), b"mock OAuth token").unwrap();
    });
    let home = gateway.root.path().join(".gemini");
    let gemini = gateway.root.path().join("state/agy-home");
    for attempt in 0..2 {
        messages(gateway.addr, body("check isolated Gemini home"));
        assert_eq!(
            fs::read_link(gemini.join(token_path)).unwrap(),
            home.join(token_path)
        );
        assert_eq!(
            fs::read(gemini.join(token_path)).unwrap(),
            b"mock OAuth token"
        );
        for path in [
            "GEMINI.md",
            "settings.json",
            "config",
            "antigravity-cli/builtin",
        ] {
            assert!(fs::symlink_metadata(gemini.join(path)).is_err(), "{path}");
        }
        assert_eq!(
            fs::read(home.join("config/config.json")).unwrap(),
            source_config
        );
        if attempt == 0 {
            gateway.restart();
        }
    }
}

#[test]
fn gemini_dir_default_uses_agy_default_home() {
    let gateway = Gateway::start(&[("AGY_GW_GEMINI_DIR", "default")], &[]);
    messages(gateway.addr, body("check AGY default Gemini home"));
    let trace = gateway.trace();
    assert!(trace.contains("GEMINI_DIR default\n"), "{trace}");
    assert!(!gateway.root.path().join("state/agy-home").exists());
}

#[test]
fn gemini_dir_opt_out_still_uses_gateway_free_mirror() {
    let source_config = br#"{"gateway":{"enabled":true},"models":["custom"],"keep":42}"#;
    let gateway = Gateway::start_with_home(&[("AGY_GW_GEMINI_DIR", "OFF")], &[], |home| {
        let config = home.join(".gemini/config");
        fs::create_dir_all(&config).unwrap();
        fs::write(config.join("config.json"), source_config).unwrap();
    });
    messages(gateway.addr, body("check gateway-free mirror"));
    let trace = gateway.trace();
    let gemini = Path::new(
        trace
            .lines()
            .find_map(|line| line.strip_prefix("GEMINI_DIR "))
            .unwrap(),
    );
    assert!(
        gemini.starts_with(gateway.root.path().join("state")),
        "{trace}"
    );
    let config: Value =
        serde_json::from_slice(&fs::read(gemini.join("config/config.json")).unwrap()).unwrap();
    assert_eq!(config, json!({"keep":42}));
    assert_eq!(
        fs::read(gateway.root.path().join(".gemini/config/config.json")).unwrap(),
        source_config
    );
    assert!(!gateway.root.path().join("state/agy-home").exists());
}

#[test]
fn gemini_dir_flag_resolves_relative_to_startup_directory_and_overrides_env() {
    let gateway = Gateway::start(
        &[("AGY_GW_GEMINI_DIR", "default")],
        &["--gemini-dir", "custom/agy"],
    );
    messages(gateway.addr, body("check custom Gemini home"));
    let gemini = gateway
        .root
        .path()
        .canonicalize()
        .unwrap()
        .join("custom/agy");
    let trace = gateway.trace();
    assert!(
        trace.contains(&format!("GEMINI_DIR {}\n", gemini.display())),
        "{trace}"
    );
    assert!(gemini.join("mock-conversations").is_dir());
    assert!(!gateway.root.path().join("state/agy-home").exists());
}

#[test]
fn mcp_fallback_requires_missing_meta_and_an_unambiguous_turn() {
    let gateway = Gateway::start(&[], &[]);
    let initial = tool_request("no-meta");
    let first = messages(gateway.addr, initial.clone());
    assert_eq!(first["stop_reason"], "tool_use");
    let after = messages(gateway.addr, continuation(initial, &first, "no-meta"));
    assert_eq!(after["stop_reason"], "end_turn");
    let trace = gateway.trace();
    assert!(trace.contains("REJECTED_UNKNOWN_SESSION"), "{trace}");
}

#[test]
fn seeds_history_with_cancellation_and_preserves_current_message() {
    let gateway = Gateway::start(
        &[
            ("AGY_GW_MAX_PROMPT_BYTES", "512"),
            ("MOCK_CANCEL_SEEDS", "1"),
        ],
        &[],
    );
    let mut request = body("must remain latest");
    request["messages"] = json!([
        {"role":"user","content":"seed ".repeat(240)},
        {"role":"assistant","content":"old answer"},
        {"role":"user","content":"LATEST_ONLY"}
    ]);
    let answer = messages(gateway.addr, request);
    assert_eq!(answer["content"][1]["text"], "answer");
    let trace = gateway.trace();
    assert!(trace.matches("CANCEL ").count() >= 3, "{trace}");
    assert!(!trace.contains("UNCANCELLED_SEED"), "{trace}");
    assert!(trace.contains("\"LATEST_ONLY\""), "{trace}");
}

#[test]
fn evicts_a_detached_tool_worker_under_process_pressure() {
    let gateway = Gateway::start(&[], &["--max-procs", "1"]);
    let first = messages(gateway.addr, tool_request("evict-me"));
    assert_eq!(first["stop_reason"], "tool_use");
    let first_tool_pid = gateway
        .trace()
        .lines()
        .filter_map(|line| line.strip_prefix("BOOT "))
        .nth(1)
        .unwrap()
        .parse::<i32>()
        .unwrap();
    let mut next = tool_request("replacement");
    next["tools"][1]["description"] = json!("different effective catalog");
    let result = messages(gateway.addr, next);
    assert_eq!(result["stop_reason"], "tool_use");
    assert_eq!(
        unsafe { libc::kill(first_tool_pid, 0) },
        -1,
        "evicted tool worker survived"
    );
    let trace = gateway.trace();
    assert_eq!(trace.matches("BOOT ").count(), 3, "{trace}");
}

#[test]
fn nc_subcommand_closes_cancelled_control_socket_without_late_reply() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut nc = Command::new(BIN)
        .arg("nc")
        .env("AGY_GW_CONTROL_PORT", port.to_string())
        .env("AGY_GW_TOKEN", "mock-token")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = nc.stdin.take().unwrap();
    writeln!(
        input,
        "{}",
        json!({"jsonrpc":"2.0","id":"call","method":"tools/call","params":{
            "name":"read","_meta":{"antigravity.google/conversation_id":"exact-session"}
        }})
    )
    .unwrap();
    let (connection, _) = listener.accept().unwrap();
    connection
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let mut control = BufReader::new(connection);
    let mut line = String::new();
    control.read_line(&mut line).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&line).unwrap(),
        json!({"token":"mock-token","kind":"call","session_id":"exact-session","name":"read","arguments":{}})
    );
    writeln!(
        input,
        "{}",
        json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"call"}})
    )
    .unwrap();
    line.clear();
    assert_eq!(control.read_line(&mut line).unwrap(), 0);
    writeln!(
        input,
        "{}",
        json!({"jsonrpc":"2.0","id":2,"method":"server/discover"})
    )
    .unwrap();
    drop(input);
    let output = nc.wait_with_output().unwrap();
    assert!(output.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap()["id"],
        2
    );
}
