use serde_json::{json, Value};
use std::{
    collections::HashMap,
    env,
    io::{self, BufRead, BufReader, Read, Write},
    net::{Ipv4Addr, Shutdown, SocketAddr, TcpStream},
    sync::{Arc, Mutex},
    thread,
    time::Duration,
};

use crate::cloak::lock;

pub const MAX_LINE: usize = 16 * 1024 * 1024;
pub const SESSION_META: &str = "antigravity.google/conversation_id";
type Output = Arc<Mutex<io::Stdout>>;
type Pending = Arc<Mutex<HashMap<Value, (u64, TcpStream)>>>;

pub fn run() -> io::Result<()> {
    let port = env::var("AGY_GW_CONTROL_PORT")
        .ok()
        .and_then(|port| port.parse::<u16>().ok())
        .filter(|port| *port != 0)
        .ok_or_else(|| io::Error::other("missing AGY_GW_CONTROL_PORT"))?;
    let token = env::var("AGY_GW_TOKEN").map_err(io::Error::other)?;
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let output = Arc::new(Mutex::new(io::stdout()));
    let pending = Pending::default();
    let mut input = io::stdin().lock();
    let mut watch_started = false;
    let mut sequence = 0_u64;
    while let Some(line) = read_line(&mut input)? {
        let message: Value = match serde_json::from_slice(&line) {
            Ok(message) => message,
            Err(_) => {
                emit(&output, &error(Value::Null, -32700, "invalid JSON"))?;
                continue;
            }
        };
        let method = message["method"].as_str().unwrap_or_default();
        if method == "notifications/initialized" && !watch_started {
            watch_started = true;
            let (token, output) = (token.clone(), output.clone());
            thread::Builder::new()
                .name("mcp-watch".into())
                .spawn(move || watch(address, &token, &output))?;
        }
        if method == "notifications/cancelled" {
            if let Some((_, stream)) = lock(&pending).remove(&message["params"]["requestId"]) {
                let _ = stream.shutdown(Shutdown::Both);
            }
        }
        let Some(id) = message
            .get("id")
            .filter(|id| id.is_number() || id.is_string())
            .cloned()
        else {
            continue;
        };
        let response = match method {
            "server/discover" => success(id, json!({})),
            "initialize" => success(
                id,
                json!({
                    "protocolVersion":"2025-11-25",
                    "capabilities":{"tools":{"listChanged":true}},
                    "serverInfo":{"name":"agy-gw","version":env!("CARGO_PKG_VERSION")}
                }),
            ),
            "tools/list" | "tools/call" => {
                let request = if method == "tools/list" {
                    json!({"token":token,"kind":"list"})
                } else {
                    let params = &message["params"];
                    let Some(name) = params["name"].as_str().filter(|name| !name.is_empty()) else {
                        emit(&output, &error(id, -32602, "missing tool name"))?;
                        continue;
                    };
                    let arguments = params
                        .get("arguments")
                        .cloned()
                        .unwrap_or_else(|| json!({}));
                    let session = params["_meta"].get(SESSION_META);
                    if !arguments.is_object()
                        || session.is_some_and(|value| value.as_str().is_none_or(str::is_empty))
                    {
                        emit(
                            &output,
                            &error(id, -32602, "invalid tool arguments or session id"),
                        )?;
                        continue;
                    }
                    json!({"token":token,"kind":"call","name":name,"arguments":arguments,
                        "session_id":session})
                };
                let mut map = lock(&pending);
                if map.contains_key(&id) || map.len() >= 1024 {
                    continue;
                }
                match connect(address, &request)
                    .and_then(|stream| Ok((stream.try_clone()?, stream)))
                {
                    Ok((cancel, stream)) => {
                        sequence = sequence.wrapping_add(1);
                        let generation = sequence;
                        map.insert(id.clone(), (generation, cancel));
                        drop(map);
                        let (output, pending) = (output.clone(), pending.clone());
                        thread::Builder::new()
                            .name("mcp-request".into())
                            .spawn(move || {
                                let _ = stream.set_read_timeout(Some(Duration::from_secs(180)));
                                let response =
                                    read_line(&mut BufReader::new(stream)).and_then(|line| {
                                        line.ok_or_else(|| {
                                            io::Error::other("control connection closed")
                                        })
                                        .and_then(
                                            |line| {
                                                serde_json::from_slice::<Value>(&line)
                                                    .map_err(io::Error::other)
                                            },
                                        )
                                    });
                                let mut map = lock(&pending);
                                if map
                                    .get(&id)
                                    .is_some_and(|(registered, _)| *registered == generation)
                                {
                                    map.remove(&id);
                                    let response = match response {
                                        Ok(value) => success(id, value),
                                        Err(error_value) => {
                                            error(id, -32000, &error_value.to_string())
                                        }
                                    };
                                    let _ = emit(&output, &response);
                                }
                            })?;
                        continue;
                    }
                    Err(failure) => error(id, -32000, &failure.to_string()),
                }
            }
            _ => error(id, -32601, "method not found"),
        };
        emit(&output, &response)?;
    }
    Ok(())
}

fn watch(address: SocketAddr, token: &str, output: &Output) {
    let request = json!({"token":token,"kind":"watch"});
    loop {
        if let Ok(stream) = connect(address, &request) {
            let mut stream = BufReader::new(stream);
            while let Ok(Some(line)) = read_line(&mut stream) {
                if serde_json::from_slice::<Value>(&line)
                    .is_ok_and(|value| value["event"] == "tools_changed")
                    && emit(
                        output,
                        &json!({"jsonrpc":"2.0","method":"notifications/tools/list_changed"}),
                    )
                    .is_err()
                {
                    return;
                }
            }
        }
        thread::sleep(Duration::from_millis(250));
    }
}

fn connect(address: SocketAddr, request: &Value) -> io::Result<TcpStream> {
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_millis(500))?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    write_json(&mut stream, request)?;
    Ok(stream)
}

fn read_line(reader: &mut impl BufRead) -> io::Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    let count = reader
        .take((MAX_LINE + 1) as u64)
        .read_until(b'\n', &mut line)?;
    if count > MAX_LINE {
        return Err(io::Error::other("MCP line too long"));
    }
    Ok((count != 0).then_some(line))
}

fn emit(output: &Output, value: &Value) -> io::Result<()> {
    write_json(&mut *lock(output), value)
}

fn write_json(writer: &mut impl Write, value: &Value) -> io::Result<()> {
    serde_json::to_writer(&mut *writer, value)?;
    writer.write_all(b"\n")?;
    writer.flush()
}

fn success(id: Value, result: Value) -> Value {
    json!({"jsonrpc":"2.0","id":id,"result":result})
}

fn error(id: Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}
