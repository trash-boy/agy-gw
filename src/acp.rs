use crate::{cloak::lock, nc_shim::MAX_LINE};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, VecDeque},
    io,
    path::Path,
    process::Stdio,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, Command},
    sync::{mpsc, oneshot, watch},
    time,
};

type RpcResult = Result<Value, RpcError>;
const RPC_TIMEOUT: Duration = Duration::from_secs(60);
const STDERR_TAIL_BYTES: usize = 8 * 1024;
const STDERR_DRAIN: Duration = Duration::from_millis(100);

#[derive(Debug)]
pub enum RpcError {
    Closed(String),
    Timeout,
    Invalid,
    Remote(Value),
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed(_) => write!(formatter, "ACP subprocess disconnected"),
            Self::Timeout => write!(formatter, "ACP request timed out"),
            Self::Invalid => write!(formatter, "invalid ACP response"),
            Self::Remote(error) => {
                match error["code"].as_i64() {
                    Some(code) => write!(formatter, "ACP request failed (code {code})")?,
                    None => write!(formatter, "ACP request failed")?,
                }
                match error["message"].as_str().filter(|text| !text.is_empty()) {
                    Some(text) => {
                        let text: String = text.chars().take(300).collect();
                        write!(formatter, ": {text}")
                    }
                    None => Ok(()),
                }
            }
        }
    }
}

impl std::error::Error for RpcError {}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Model {
    pub model_id: String,
    pub name: String,
}

#[derive(Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Models {
    #[serde(default)]
    pub available_models: Vec<Model>,
    #[serde(default)]
    pub current_model_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Session {
    pub session_id: String,
    #[serde(default)]
    pub models: Models,
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Usage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cached_read_tokens: u64,
    pub cached_write_tokens: u64,
    pub thought_tokens: u64,
    pub total_tokens: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptResult {
    pub stop_reason: String,
    pub usage: Option<Usage>,
}

#[derive(Debug)]
pub enum Update {
    Thinking(String),
    Text(String),
}

struct Transport {
    pending: Mutex<HashMap<u64, oneshot::Sender<RpcResult>>>,
    sessions: Mutex<HashMap<String, mpsc::UnboundedSender<Update>>>,
    commands: Mutex<Vec<String>>,
    closed: AtomicBool,
    stop: watch::Sender<bool>,
    stderr: Arc<Mutex<VecDeque<u8>>>,
    stderr_done: watch::Receiver<()>,
}

impl Transport {
    fn stderr_snapshot(&self) -> String {
        String::from_utf8_lossy(lock(&self.stderr).make_contiguous()).into_owned()
    }

    async fn stderr_tail(&self) -> String {
        let mut done = self.stderr_done.clone();
        let _ = time::timeout(STDERR_DRAIN, done.changed()).await;
        self.stderr_snapshot()
    }

    fn close(&self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            self.stop.send_replace(true);
            lock(&self.pending).clear();
            lock(&self.sessions).clear();
        }
    }
}

pub struct Acp {
    state: Arc<Transport>,
    output: mpsc::UnboundedSender<Value>,
    child: Mutex<Option<Child>>,
    next: AtomicU64,
}

impl Acp {
    pub fn spawn(command: &mut Command) -> io::Result<Self> {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .kill_on_drop(true)
            .spawn()?;
        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("ACP stdin unavailable"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| io::Error::other("ACP stdout unavailable"))?;
        let mut stderr = child
            .stderr
            .take()
            .ok_or_else(|| io::Error::other("ACP stderr unavailable"))?;
        let (stop, mut writer_stop) = watch::channel(false);
        let mut reader_stop = stop.subscribe();
        let mut stderr_stop = stop.subscribe();
        let (stderr_done, stderr_finished) = watch::channel(());
        let stderr_tail = Arc::new(Mutex::new(VecDeque::with_capacity(STDERR_TAIL_BYTES)));
        let tail = stderr_tail.clone();
        tokio::spawn(async move {
            let drain = async {
                let mut chunk = [0; STDERR_TAIL_BYTES];
                while let Ok(size @ 1..) = stderr.read(&mut chunk).await {
                    let mut tail = lock(&tail);
                    let excess = (tail.len() + size).saturating_sub(STDERR_TAIL_BYTES);
                    tail.drain(..excess);
                    tail.extend(&chunk[..size]);
                }
            };
            tokio::pin!(drain);
            tokio::select! {
                _ = &mut drain => {}
                _ = stderr_stop.changed() => {
                    let _ = time::timeout(STDERR_DRAIN, drain).await;
                }
            }
            drop(stderr_done);
        });
        let state = Arc::new(Transport {
            pending: Mutex::default(),
            sessions: Mutex::default(),
            commands: Mutex::default(),
            closed: AtomicBool::new(false),
            stop,
            stderr: stderr_tail,
            stderr_done: stderr_finished,
        });
        let (output, mut outgoing) = mpsc::unbounded_channel::<Value>();
        let writer_state = state.clone();
        tokio::spawn(async move {
            loop {
                let message = tokio::select! {
                    biased;
                    _ = writer_stop.changed() => break,
                    message = outgoing.recv() => message,
                };
                let Some(message) = message else { break };
                let Ok(mut line) = serde_json::to_vec(&message) else {
                    break;
                };
                line.push(b'\n');
                let success = tokio::select! {
                    biased;
                    _ = writer_stop.changed() => false,
                    result = stdin.write_all(&line) => result.is_ok(),
                };
                if !success {
                    break;
                }
            }
            writer_state.close();
        });
        let reader_state = state.clone();
        let replies = output.clone();
        tokio::spawn(async move {
            let mut reader = BufReader::new(stdout);
            loop {
                let line = tokio::select! {
                    biased;
                    _ = reader_stop.changed() => break,
                    line = read_line(&mut reader) => line,
                };
                let Ok(Some(line)) = line else { break };
                let Ok(message) = serde_json::from_slice::<Value>(&line) else {
                    continue;
                };
                dispatch(&reader_state, &replies, message);
            }
            reader_state.close();
        });
        Ok(Self {
            state,
            output,
            child: Mutex::new(Some(child)),
            next: AtomicU64::new(1),
        })
    }

    pub fn alive(&self) -> bool {
        !self.state.closed.load(Ordering::Acquire)
    }

    pub fn pid(&self) -> Option<u32> {
        lock(&self.child).as_ref().and_then(Child::id)
    }

    pub async fn stderr_tail(&self) -> String {
        self.state.stderr_tail().await
    }

    pub async fn closed_error(&self) -> RpcError {
        RpcError::Closed(self.stderr_tail().await)
    }

    fn take_child(&self) -> Option<Child> {
        self.state.close();
        let mut child = lock(&self.child).take()?;
        if let Some(pid) = child.id() {
            unsafe { libc::kill(-(pid as libc::pid_t), libc::SIGKILL) };
            let _ = child.start_kill();
        }
        Some(child)
    }

    pub async fn shutdown(&self) {
        if let Some(mut child) = self.take_child() {
            let _ = child.wait().await;
        }
    }

    pub fn stop_now(&self) {
        self.take_child();
    }

    fn start(&self, method: &str, params: Value) -> Result<Rpc, RpcError> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = oneshot::channel();
        let mut pending = lock(&self.state.pending);
        if !self.alive() {
            return Err(RpcError::Closed(self.state.stderr_snapshot()));
        }
        pending.insert(id, sender);
        if self
            .output
            .send(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
            .is_err()
        {
            pending.remove(&id);
            return Err(RpcError::Closed(self.state.stderr_snapshot()));
        }
        Ok(Rpc {
            id,
            state: self.state.clone(),
            receiver,
        })
    }

    async fn call(&self, method: &str, params: Value) -> RpcResult {
        time::timeout(RPC_TIMEOUT, self.start(method, params)?.finish())
            .await
            .map_err(|_| RpcError::Timeout)?
    }

    pub async fn initialize(&self) -> Result<(), RpcError> {
        self.call("initialize", json!({
            "protocolVersion":1,"clientInfo":{"name":"agy-gw","version":env!("CARGO_PKG_VERSION")},
            "clientCapabilities":{}
        })).await.map(drop)
    }

    pub async fn new_session(&self, cwd: &Path) -> Result<Session, RpcError> {
        let result = self
            .call("session/new", json!({"cwd":cwd,"mcpServers":[]}))
            .await?;
        let session: Session = serde_json::from_value(result).map_err(|_| RpcError::Invalid)?;
        if session.session_id.is_empty() {
            return Err(RpcError::Invalid);
        }
        Ok(session)
    }

    pub async fn resume(&self, session: &str, cwd: &Path) -> RpcResult {
        self.call(
            "session/resume",
            json!({"sessionId":session,"cwd":cwd,"mcpServers":[]}),
        )
        .await
    }

    pub async fn set_model(&self, session: &str, model: &str) -> Result<(), RpcError> {
        self.call(
            "session/set_model",
            json!({"sessionId":session,"modelId":model}),
        )
        .await
        .map(drop)
    }

    pub async fn prompt(
        &self,
        session: &str,
        blocks: Vec<Value>,
    ) -> Result<PromptResult, RpcError> {
        let result = self
            .start(
                "session/prompt",
                json!({"sessionId":session,"prompt":blocks}),
            )?
            .finish()
            .await?;
        serde_json::from_value(result).map_err(|_| RpcError::Invalid)
    }

    pub fn cancel(&self, session: &str) {
        let _ = self.output.send(
            json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":session}}),
        );
    }

    pub fn subscribe(&self, session: &str) -> Result<Updates, RpcError> {
        let (sender, receiver) = mpsc::unbounded_channel();
        let mut sessions = lock(&self.state.sessions);
        if sessions.contains_key(session) || !self.alive() {
            return Err(RpcError::Closed(self.state.stderr_snapshot()));
        }
        sessions.insert(session.to_owned(), sender);
        Ok(Updates {
            state: self.state.clone(),
            session: session.to_owned(),
            receiver,
        })
    }

    pub fn slash_commands(&self) -> std::collections::HashSet<String> {
        lock(&self.state.commands).iter().cloned().collect()
    }
}

impl Drop for Acp {
    fn drop(&mut self) {
        self.stop_now();
    }
}

struct Rpc {
    id: u64,
    state: Arc<Transport>,
    receiver: oneshot::Receiver<RpcResult>,
}

impl Rpc {
    async fn finish(mut self) -> RpcResult {
        match (&mut self.receiver).await {
            Ok(result) => result,
            Err(_) => Err(RpcError::Closed(self.state.stderr_tail().await)),
        }
    }
}

impl Drop for Rpc {
    fn drop(&mut self) {
        lock(&self.state.pending).remove(&self.id);
    }
}

pub struct Updates {
    state: Arc<Transport>,
    session: String,
    pub receiver: mpsc::UnboundedReceiver<Update>,
}

impl Drop for Updates {
    fn drop(&mut self) {
        lock(&self.state.sessions).remove(&self.session);
    }
}

fn dispatch(state: &Transport, replies: &mpsc::UnboundedSender<Value>, message: Value) {
    let params = &message["params"];
    if let Some(method) = message["method"].as_str() {
        if let Some(id) = message
            .get("id")
            .filter(|id| id.is_string() || id.is_number())
        {
            let reply = if method == "session/request_permission" {
                json!({"jsonrpc":"2.0","id":id,"result":{"outcome":permission(params)}})
            } else {
                json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"unsupported ACP request"}})
            };
            let _ = replies.send(reply);
        } else if method == "session/update" {
            let update = &params["update"];
            let kind = update["sessionUpdate"].as_str().unwrap_or_default();
            if kind == "available_commands_update" {
                if let Some(commands) = update["availableCommands"].as_array() {
                    let mut dynamic = lock(&state.commands);
                    for command in commands {
                        if let Some(name) = command["name"].as_str() {
                            let name = name.trim_start_matches('/').to_ascii_lowercase();
                            if !dynamic.contains(&name) {
                                dynamic.push(name);
                            }
                        }
                    }
                }
            } else if let (Some(session), Some(text)) = (
                params["sessionId"].as_str(),
                update["content"]["text"].as_str(),
            ) {
                if let Some(sender) = lock(&state.sessions).get(session) {
                    let event = match kind {
                        "agent_thought_chunk" => Update::Thinking(text.to_owned()),
                        "agent_message_chunk" => Update::Text(text.to_owned()),
                        _ => return,
                    };
                    let _ = sender.send(event);
                }
            }
        }
    } else if let Some(id) = message["id"].as_u64() {
        if let Some(sender) = lock(&state.pending).remove(&id) {
            let response =
                if let Some(error) = message.get("error").filter(|error| !error.is_null()) {
                    Err(RpcError::Remote(error.clone()))
                } else {
                    message.get("result").cloned().ok_or(RpcError::Invalid)
                };
            let _ = sender.send(response);
        }
    }
}

fn permission(params: &Value) -> Value {
    let tool = &params["toolCall"];
    if tool["name"]
        .as_str()
        .or_else(|| tool["title"].as_str())
        .is_some_and(|name| name.starts_with("mcp_ide-tools_"))
    {
        if let Some(options) = params["options"].as_array() {
            let option = options
                .iter()
                .filter_map(|option| {
                    let id = option["optionId"].as_str()?;
                    let kind = option["kind"].as_str().unwrap_or_default();
                    if ["reject", "deny", "disallow"]
                        .iter()
                        .any(|excluded| id.contains(excluded) || kind.contains(excluded))
                    {
                        return None;
                    }
                    let rank = if kind == "allow_once" || id == "allow_once" {
                        0
                    } else if kind == "allow" || id == "allow" {
                        1
                    } else if kind.contains("allow") || id.contains("allow") {
                        2
                    } else {
                        return None;
                    };
                    Some((rank, id))
                })
                .min_by_key(|(rank, _)| *rank);
            if let Some((_, id)) = option {
                return json!({"outcome":"selected","optionId":id});
            }
        }
    }
    json!({"outcome":"cancelled"})
}

pub async fn read_line(reader: &mut (impl AsyncBufRead + Unpin)) -> io::Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    let count = reader
        .take((MAX_LINE + 1) as u64)
        .read_until(b'\n', &mut line)
        .await?;
    if count > MAX_LINE {
        return Err(io::Error::other("NDJSON line too long"));
    }
    Ok((count != 0).then_some(line))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permission_only_selects_safe_mcp_options_and_prefers_once() {
        let mut params = json!({
            "toolCall":{"title":"mcp_ide-tools_read"},
            "options":[{"kind":"reject_once","optionId":"disallow"},
                       {"kind":"allow_always","optionId":"always"},
                       {"kind":"allow_once","optionId":"once"}]
        });
        assert_eq!(
            permission(&params),
            json!({"outcome":"selected","optionId":"once"})
        );
        params["toolCall"]["title"] = json!("workspace_read");
        assert_eq!(permission(&params), json!({"outcome":"cancelled"}));
    }
}
