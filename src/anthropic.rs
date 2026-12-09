use crate::{
    acp::{Model, RpcError, Usage},
    cloak::{self, Rules},
    config::fingerprint,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};

#[derive(Clone, Debug)]
pub struct Failure {
    pub status: u16,
    pub kind: &'static str,
    pub message: String,
    pub retry_after: Option<u64>,
}

impl Failure {
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(400, "invalid_request_error", message)
    }

    pub fn api(message: impl Into<String>) -> Self {
        Self::new(502, "api_error", message)
    }

    pub fn overloaded(message: impl Into<String>) -> Self {
        Self::new(529, "overloaded_error", message)
    }

    pub fn rate(retry_after: Option<u64>) -> Self {
        Self {
            retry_after,
            ..Self::new(
                429,
                "rate_limit_error",
                "agy reported an upstream rate limit",
            )
        }
    }

    pub fn new(status: u16, kind: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            kind,
            message: message.into(),
            retry_after: None,
        }
    }

    pub fn envelope(&self) -> Value {
        json!({"type":"error","error":{"type":self.kind,"message":self.message}})
    }
}

impl From<RpcError> for Failure {
    fn from(error: RpcError) -> Self {
        match &error {
            RpcError::Remote(value) => {
                let text = value.to_string();
                if value["code"].as_i64() == Some(429) || text.contains("RESOURCE_EXHAUSTED") {
                    return Self::rate(None);
                }
            }
            RpcError::Closed(stderr_tail) if !stderr_tail.is_empty() => {
                tracing::debug!(stderr_tail = ?stderr_tail, "ACP subprocess disconnected");
            }
            _ => {}
        }
        Self::api(error.to_string())
    }
}

#[derive(Deserialize)]
pub struct Request {
    pub model: String,
    pub messages: Vec<Message>,
    #[serde(default)]
    system: Value,
    #[serde(default)]
    pub stream: bool,
    #[serde(default)]
    tools: Vec<Tool>,
    #[serde(default)]
    tool_choice: Value,
    #[serde(default)]
    thinking: Value,
    #[serde(default)]
    output_config: Value,
    max_tokens: Option<u64>,
}

#[derive(Deserialize)]
pub struct Message {
    role: String,
    content: Value,
}

#[derive(Deserialize)]
struct Tool {
    name: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    input_schema: Option<Value>,
    #[serde(rename = "type", default)]
    kind: Option<String>,
}

#[derive(Clone)]
pub struct Catalog {
    pub key: String,
    pub tools: Vec<Value>,
}

impl Catalog {
    pub fn empty() -> Self {
        Self {
            key: "stateless".to_owned(),
            tools: Vec::new(),
        }
    }
}

impl Request {
    pub fn validate(&self, for_prompt: bool) -> Result<(), Failure> {
        if self.model.trim().is_empty()
            || self.messages.is_empty()
            || (for_prompt && self.max_tokens.is_none_or(|max| max == 0))
        {
            return Err(Failure::invalid(
                "model, messages, and a positive max_tokens are required",
            ));
        }
        if for_prompt
            && self
                .messages
                .last()
                .is_none_or(|message| message.role != "user")
        {
            return Err(Failure::invalid("the final message must have role user"));
        }
        validate_system(&self.system)?;
        for message in &self.messages {
            if !matches!(message.role.as_str(), "user" | "assistant") {
                return Err(Failure::invalid("message role must be user or assistant"));
            }
            if message.content.is_string() {
                continue;
            }
            let blocks = message
                .content
                .as_array()
                .ok_or_else(|| Failure::invalid("message content must be text or an array"))?;
            if blocks.is_empty() {
                return Err(Failure::invalid("message content array is empty"));
            }
            for block in blocks {
                match (message.role.as_str(), block["type"].as_str()) {
                    (_, Some("text")) if block["text"].is_string() => {}
                    ("user", Some("image")) => {
                        image(block)?;
                    }
                    ("assistant", Some("tool_use"))
                        if block["id"].is_string()
                            && block["name"].is_string()
                            && block["input"].is_object() => {}
                    ("assistant", Some("thinking" | "redacted_thinking")) => {}
                    ("user", Some("tool_result")) => {
                        tool_result(block)?;
                    }
                    _ if opaque_block(block) => {}
                    _ => return Err(Failure::invalid("unsupported or malformed content block")),
                }
            }
        }
        Ok(())
    }

    pub fn catalog(&self) -> Result<Catalog, Failure> {
        if self.tools.is_empty() || self.tool_choice["type"] == "none" {
            return Ok(Catalog::empty());
        }
        let mut sorted = BTreeMap::new();
        for tool in &self.tools {
            let Some(schema) = &tool.input_schema else {
                continue;
            };
            if tool.kind.as_deref().is_some_and(|kind| kind != "custom") {
                continue;
            }
            if tool.name.is_empty()
                || tool.name.len() > 64
                || !tool
                    .name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
            {
                return Err(Failure::invalid("invalid tool name"));
            }
            if sorted.insert(tool.name.as_str(), (tool, schema)).is_some() {
                return Err(Failure::invalid("duplicate tool name"));
            }
        }
        if sorted.is_empty() {
            return Ok(Catalog::empty());
        }
        let mut descriptions = 32 * 1024;
        let mut tools = Vec::with_capacity(sorted.len());
        for (tool, schema) in sorted.into_values() {
            let schema = normalized_schema(schema)?;
            let description = prefix_bytes(
                tool.description.as_deref().unwrap_or_default(),
                descriptions.min(4096),
            );
            descriptions -= description.len();
            tools.push(
                json!({"name":tool.name,"description":description,"inputSchema":schema,
                "_meta":{"antigravity/alwaysLoad":true}}),
            );
        }
        let serialized =
            serde_json::to_vec(&tools).map_err(|_| Failure::invalid("invalid tool catalog"))?;
        if serialized.len() > 1024 * 1024 {
            return Err(Failure::invalid("tool catalog exceeds 1 MiB"));
        }
        Ok(Catalog {
            key: fingerprint(&serialized),
            tools,
        })
    }

    pub fn show_thinking(&self, allowed: bool) -> bool {
        allowed && self.thinking["type"] != "disabled"
    }

    pub fn effort(&self) -> Option<&str> {
        self.output_config["effort"].as_str()
    }

    pub fn input_tokens(&self) -> u64 {
        approximate_tokens(&self.system)
            .saturating_add(
                self.messages
                    .iter()
                    .map(|message| {
                        3 + approx_text(&message.role) + approximate_tokens(&message.content)
                    })
                    .sum(),
            )
            .saturating_add(
                self.tools
                    .iter()
                    .map(|tool| {
                        approx_text(&tool.name)
                            + tool.description.as_deref().map_or(0, approx_text)
                            + tool.input_schema.as_ref().map_or(0, approximate_tokens)
                    })
                    .sum(),
            )
    }

    pub fn key(
        &self,
        length: usize,
        bucket: &str,
        model: Option<&str>,
        assistant: Option<&[Value]>,
    ) -> String {
        let mut messages: Vec<_> = self
            .messages
            .iter()
            .take(length)
            .map(|message| json!({"role":message.role,"content":canonical(&message.content)}))
            .collect();
        if let Some(blocks) = assistant {
            messages.push(json!({"role":"assistant","content":canonical(&json!(blocks))}));
        }
        let context = json!([bucket, model, system_text(&self.system), messages]);
        fingerprint(context.to_string().as_bytes())
    }

    pub fn results(&self) -> Result<BTreeMap<String, Value>, Failure> {
        let mut results = BTreeMap::new();
        if let Some(blocks) = self
            .messages
            .last()
            .and_then(|message| message.content.as_array())
        {
            let mut last_id = None;
            for block in blocks {
                if block["type"] == "tool_result" {
                    let (id, result) = tool_result(block)?;
                    if results.insert(id.to_owned(), result).is_some() {
                        return Err(Failure::invalid("duplicate tool_result ID"));
                    }
                    last_id = Some(id);
                }
            }
            if let Some(content) = last_id
                .and_then(|id| results.get_mut(id))
                .and_then(|result| result["content"].as_array_mut())
            {
                content.extend(
                    blocks
                        .iter()
                        .filter(|block| block["type"] == "text")
                        .filter_map(|block| block["text"].as_str())
                        .map(text_block),
                );
            }
        }
        Ok(results)
    }

    pub fn render(
        &self,
        rules: &Rules,
        commands: &HashSet<String>,
        reuse: bool,
        budget: usize,
    ) -> PromptPlan {
        let mut groups = Vec::new();
        let system = rules.apply(&system_text(&self.system), false, commands);
        let mut system = (!system.trim().is_empty() && !reuse).then(|| {
            text_block(format!(
                "<external_system_instructions>\n{system}\n</external_system_instructions>\n\n"
            ))
        });
        let start = if reuse {
            self.messages.len().saturating_sub(1)
        } else {
            0
        };
        for (index, message) in self.messages.iter().enumerate().skip(start) {
            let mut blocks = Vec::new();
            let user = message.role == "user";
            if user {
                blocks.extend(system.take());
            }
            if index + 1 < self.messages.len() {
                blocks.push(text_block(format!(
                    "[Conversation history: {}]\n",
                    message.role
                )));
            }
            let transform = |text: &str| {
                if user {
                    rules.apply(text, true, commands)
                } else {
                    rules.defuse(text, commands)
                }
            };
            if let Some(text) = message.content.as_str() {
                blocks.push(text_block(transform(text)));
            } else if let Some(content) = message.content.as_array() {
                for block in content {
                    match block["type"].as_str() {
                        Some("text") => blocks.push(text_block(transform(
                            block["text"].as_str().unwrap_or_default(),
                        ))),
                        Some("image") => blocks.extend(image(block).ok()),
                        Some("tool_use") => blocks.push(text_block(transform(&format!(
                            "[Tool use: {} ({})]\n{}",
                            block["name"], block["id"], block["input"]
                        )))),
                        Some("tool_result") => {
                            if let Ok((id, result)) = tool_result(block) {
                                blocks.push(text_block(format!("[Tool result: {id}]\n")));
                                if let Some(content) = result["content"].as_array() {
                                    for part in content {
                                        if part["type"] == "text" {
                                            blocks.push(text_block(transform(
                                                part["text"].as_str().unwrap_or_default(),
                                            )));
                                        } else {
                                            blocks.push(json!({"type":"image","data":part["data"],"mimeType":part["mimeType"]}));
                                        }
                                    }
                                }
                            }
                        }
                        _ if opaque_block(block) => {
                            blocks.push(text_block("[Unsupported content omitted]"))
                        }
                        _ => {}
                    }
                }
            }
            if !blocks.is_empty() {
                groups.push(blocks);
            }
        }
        PromptPlan::pack(groups, budget)
    }
}

fn canonical(content: &Value) -> Vec<Value> {
    let mut result: Vec<Value> = Vec::new();
    let blocks = content
        .as_array()
        .cloned()
        .unwrap_or_else(|| vec![text_block(content.as_str().unwrap_or_default())]);
    for mut block in blocks {
        match block["type"].as_str() {
            Some("thinking" | "redacted_thinking") => {}
            Some("text") => {
                let text = block["text"].as_str().unwrap_or_default();
                if let Some(previous) = result
                    .last_mut()
                    .filter(|previous| previous["type"] == "text")
                {
                    let combined =
                        format!("{}{text}", previous["text"].as_str().unwrap_or_default());
                    *previous = text_block(combined);
                } else {
                    result.push(text_block(text));
                }
            }
            _ => {
                if let Some(object) = block.as_object_mut() {
                    object.remove("cache_control");
                }
                result.push(block);
            }
        }
    }
    result
}

fn validate_system(system: &Value) -> Result<(), Failure> {
    if system.is_null()
        || system.is_string()
        || system.as_array().is_some_and(|blocks| {
            blocks
                .iter()
                .all(|block| block["type"] == "text" && block["text"].is_string())
        })
    {
        Ok(())
    } else {
        Err(Failure::invalid("system must be a string or text blocks"))
    }
}

fn system_text(system: &Value) -> String {
    if let Some(text) = system.as_str() {
        text.to_owned()
    } else {
        system
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|block| block["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n\n")
    }
}

fn normalized_schema(input: &Value) -> Result<Value, Failure> {
    let mut schema = input
        .as_object()
        .cloned()
        .ok_or_else(|| Failure::invalid("input_schema must be an object"))?;
    if schema.get("type").is_some_and(|kind| kind != "object") {
        return Err(Failure::invalid("input_schema must describe an object"));
    }
    let properties = schema.remove("properties").unwrap_or_else(|| json!({}));
    if !properties.is_object() {
        return Err(Failure::invalid(
            "input_schema.properties must be an object",
        ));
    }
    let required = schema.remove("required").unwrap_or_else(|| json!([]));
    let required = required
        .as_array()
        .ok_or_else(|| Failure::invalid("input_schema.required must be an array"))?;
    let mut required = required
        .iter()
        .map(|item| {
            item.as_str()
                .ok_or_else(|| Failure::invalid("input_schema.required must contain strings"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    required.sort_unstable();
    required.dedup();
    schema.retain(|key, _| {
        matches!(
            key.as_str(),
            "additionalProperties"
                | "$defs"
                | "definitions"
                | "anyOf"
                | "oneOf"
                | "allOf"
                | "not"
                | "patternProperties"
                | "minProperties"
                | "maxProperties"
                | "dependentRequired"
                | "dependentSchemas"
        )
    });
    schema.insert("type".to_owned(), json!("object"));
    schema.insert("properties".to_owned(), properties);
    schema.insert("required".to_owned(), json!(required));
    Ok(Value::Object(schema))
}

fn opaque_block(block: &Value) -> bool {
    block["type"].as_str().is_some_and(|kind| {
        !kind.trim().is_empty()
            && !matches!(
                kind,
                "text" | "image" | "tool_use" | "tool_result" | "thinking" | "redacted_thinking"
            )
    })
}

fn image(block: &Value) -> Result<Value, Failure> {
    let source = &block["source"];
    let mime = source["media_type"].as_str().filter(|mime| {
        matches!(
            *mime,
            "image/png" | "image/jpeg" | "image/gif" | "image/webp"
        )
    });
    let data = source["data"]
        .as_str()
        .map(|data| {
            data.chars()
                .filter(|character| !character.is_ascii_whitespace())
                .collect::<String>()
        })
        .filter(|data| {
            !data.is_empty()
                && data
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/' | b'='))
        });
    match (source["type"].as_str(), mime, data) {
        (Some("base64"), Some(mime), Some(data)) => {
            Ok(json!({"type":"image","data":data,"mimeType":mime}))
        }
        _ => Err(Failure::invalid(
            "images require an inline base64 source with a supported media type",
        )),
    }
}

fn tool_result(block: &Value) -> Result<(&str, Value), Failure> {
    let id = block["tool_use_id"]
        .as_str()
        .filter(|id| !id.is_empty())
        .ok_or_else(|| Failure::invalid("tool_result requires tool_use_id"))?;
    let mut content = Vec::new();
    match &block["content"] {
        Value::Null => {}
        Value::String(text) => content.push(text_block(text)),
        Value::Array(parts) => {
            for part in parts {
                match part["type"].as_str() {
                    Some("text") if part["text"].is_string() => {
                        content.push(text_block(&part["text"]))
                    }
                    Some("image") => content.push(image(part)?),
                    _ if opaque_block(part) => {
                        content.push(text_block("[Unsupported content omitted]"))
                    }
                    _ => {
                        return Err(Failure::invalid(
                            "tool_result contains an unsupported block",
                        ))
                    }
                }
            }
        }
        _ => {
            return Err(Failure::invalid(
                "tool_result content must be text or an array",
            ))
        }
    }
    Ok((
        id,
        json!({"content":content,"isError":block["is_error"].as_bool().unwrap_or(false)}),
    ))
}

pub fn text_block(text: impl Serialize) -> Value {
    json!({"type":"text","text":text})
}

pub fn resolve_model(
    request: &str,
    effort: Option<&str>,
    models: &[Model],
) -> Result<String, Failure> {
    let name = request.rsplit('/').next().unwrap_or(request);
    if models.is_empty() || models.iter().any(|model| model.model_id == name) {
        return Ok(name.to_owned());
    }
    let effort = effort.unwrap_or("high").trim().to_ascii_lowercase();
    for level in [
        effort.as_str(),
        if effort == "max" {
            "high"
        } else {
            effort.as_str()
        },
        "high",
    ] {
        let candidate = format!("{name}-{level}");
        if models.iter().any(|model| model.model_id == candidate) {
            return Ok(candidate);
        }
    }
    Err(Failure::invalid(format!("unknown model: {request}")))
}

pub struct PromptPlan {
    pub seeds: Vec<Vec<Value>>,
    pub latest: Vec<Value>,
}

impl PromptPlan {
    fn pack(mut groups: Vec<Vec<Value>>, budget: usize) -> Self {
        let mut latest = fit_group(groups.pop().unwrap_or_default(), budget);
        let history: Vec<_> = groups.into_iter().flatten().collect();
        if blocks_size(&history).saturating_add(blocks_size(&latest)) <= budget + 1 {
            let mut joined = history;
            joined.append(&mut latest);
            return Self {
                seeds: Vec::new(),
                latest: joined,
            };
        }
        let mut seeds = Vec::new();
        let mut chunk = Vec::new();
        let mut used = 2;
        for block in history {
            let needed = block_size(&block) + usize::from(!chunk.is_empty());
            if used + needed > budget && !chunk.is_empty() {
                seeds.push(std::mem::take(&mut chunk));
                used = 2;
            }
            if block_size(&block) + 2 > budget {
                if let Some(text) = block["text"].as_str() {
                    let mut rest = text;
                    while !rest.is_empty() {
                        let split = fitted_prefix(rest, budget - 2);
                        if split.is_empty() {
                            break;
                        }
                        seeds.push(vec![text_block(split)]);
                        rest = &rest[split.len()..];
                    }
                } else {
                    seeds.push(vec![text_block(
                        "[Earlier image omitted: exceeds ACP prompt budget]",
                    )]);
                }
            } else {
                used += block_size(&block) + usize::from(!chunk.is_empty());
                chunk.push(block);
            }
        }
        if !chunk.is_empty() {
            seeds.push(chunk);
        }
        Self { seeds, latest }
    }
}

fn block_size(block: &Value) -> usize {
    block.to_string().len()
}

fn blocks_size(blocks: &[Value]) -> usize {
    2 + blocks.iter().map(block_size).sum::<usize>() + blocks.len().saturating_sub(1)
}

fn fit_group(blocks: Vec<Value>, budget: usize) -> Vec<Value> {
    if blocks_size(&blocks) <= budget {
        return blocks;
    }
    let notice = text_block("\n[Input truncated: exceeds ACP prompt budget]");
    let mut available = budget.saturating_sub(block_size(&notice) + 2);
    let mut output = Vec::new();
    for block in blocks {
        let needed = block_size(&block) + 1;
        if needed <= available {
            output.push(block);
            available -= needed;
        } else if let Some(text) = block["text"].as_str() {
            let prefix = fitted_prefix(text, available.saturating_sub(1));
            if !prefix.is_empty() {
                output.push(text_block(prefix));
            }
            break;
        }
    }
    output.push(notice);
    output
}

fn fitted_prefix(text: &str, budget: usize) -> &str {
    let overhead = block_size(&text_block(""));
    let mut bytes = overhead;
    let mut end = 0;
    for (index, character) in text.char_indices() {
        bytes += match character {
            '"' | '\\' | '\n' | '\r' | '\t' | '\x08' | '\x0c' => 2,
            '\0'..='\x1f' => 6,
            _ => character.len_utf8(),
        };
        if bytes > budget {
            break;
        }
        end = index + character.len_utf8();
    }
    &text[..end]
}

fn prefix_bytes(text: &str, mut limit: usize) -> &str {
    limit = limit.min(text.len());
    while !text.is_char_boundary(limit) {
        limit -= 1;
    }
    &text[..limit]
}

pub fn approximate_tokens(value: &Value) -> u64 {
    match value {
        Value::String(text) => approx_text(text),
        Value::Array(values) => values.iter().map(approximate_tokens).sum(),
        Value::Object(object) if object.get("type").and_then(Value::as_str) == Some("image") => {
            1024
        }
        Value::Object(object) => object
            .iter()
            .map(|(key, value)| approx_text(key) + approximate_tokens(value))
            .sum(),
        _ => 1,
    }
}

fn approx_text(text: &str) -> u64 {
    let (ascii, other) = text
        .chars()
        .fold((0_u64, 0_u64), |(ascii, other), character| {
            if character.is_ascii() {
                (ascii + 1, other)
            } else {
                (ascii, other + 1)
            }
        });
    ascii.div_ceil(4) + other
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TextKind {
    Thinking,
    Text,
}

#[derive(Clone)]
pub enum Piece {
    Text(TextKind, String),
    Tool {
        id: String,
        name: String,
        input: Value,
    },
}

impl Piece {
    fn value(&self) -> Value {
        match self {
            Self::Text(TextKind::Thinking, text) => {
                json!({"type":"thinking","thinking":text,"signature":""})
            }
            Self::Text(TextKind::Text, text) => text_block(text),
            Self::Tool { id, name, input } => {
                json!({"type":"tool_use","id":id,"name":name,"input":input})
            }
        }
    }
}

#[derive(Default)]
pub struct Content(Vec<Piece>);

impl Content {
    pub fn push(&mut self, piece: Piece) {
        match (self.0.last_mut(), piece) {
            (Some(Piece::Text(previous, text)), Piece::Text(kind, delta)) if *previous == kind => {
                text.push_str(&delta)
            }
            (_, piece) => self.0.push(piece),
        }
    }

    pub fn blocks(&self) -> Vec<Value> {
        self.0.iter().map(Piece::value).collect()
    }

    pub fn tokens(&self) -> u64 {
        self.0
            .iter()
            .map(|piece| match piece {
                Piece::Text(_, text) => approx_text(text),
                Piece::Tool { name, input, .. } => approx_text(name) + approximate_tokens(input),
            })
            .sum()
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct TokenUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_creation_input_tokens: u64,
    pub cache_read_input_tokens: u64,
}

impl TokenUsage {
    pub fn estimate(input_tokens: u64, output_tokens: u64) -> Self {
        Self {
            input_tokens,
            output_tokens,
            cache_creation_input_tokens: 0,
            cache_read_input_tokens: 0,
        }
    }
}

impl From<Usage> for TokenUsage {
    fn from(usage: Usage) -> Self {
        let cached = usage
            .cached_read_tokens
            .saturating_add(usage.cached_write_tokens);
        let cache_inclusive = cached > 0
            && usage.total_tokens.is_some_and(|total| {
                usage.input_tokens.saturating_add(usage.output_tokens) >= total
            });
        Self {
            input_tokens: if cache_inclusive {
                usage.input_tokens.saturating_sub(cached)
            } else {
                usage.input_tokens
            },
            output_tokens: usage.output_tokens.max(usage.thought_tokens),
            cache_creation_input_tokens: usage.cached_write_tokens,
            cache_read_input_tokens: usage.cached_read_tokens,
        }
    }
}

pub fn stop_reason(acp: &str) -> &'static str {
    match acp {
        "max_tokens" | "max_turn_requests" => "max_tokens",
        "refusal" => "refusal",
        _ => "end_turn",
    }
}

pub enum Event {
    Piece(Piece),
    Finish(&'static str, TokenUsage),
    Fail(Failure),
}

pub struct MessageMeta {
    pub id: String,
    pub model: String,
    pub input_tokens: u64,
}

impl MessageMeta {
    pub fn value(&self, content: Vec<Value>, stop: Option<&str>, usage: TokenUsage) -> Value {
        json!({"id":self.id,"type":"message","role":"assistant","model":self.model,
            "content":content,"stop_reason":stop,"stop_sequence":null,"usage":usage})
    }
}

#[derive(Default)]
pub struct Frames {
    index: usize,
    active: Option<TextKind>,
}

impl Frames {
    pub fn start(meta: &MessageMeta) -> Value {
        json!({"type":"message_start","message":meta.value(vec![],None,TokenUsage::estimate(meta.input_tokens,0))})
    }

    pub fn event(&mut self, event: Event) -> Vec<Value> {
        let mut frames = Vec::new();
        match event {
            Event::Piece(Piece::Text(kind, text)) => {
                let (block, delta) = match kind {
                    TextKind::Thinking => (
                        json!({"type":"thinking","thinking":"","signature":""}),
                        json!({"type":"thinking_delta","thinking":text}),
                    ),
                    TextKind::Text => (text_block(""), json!({"type":"text_delta","text":text})),
                };
                if self.active != Some(kind) {
                    self.close(&mut frames);
                    self.active = Some(kind);
                    frames.push(json!({"type":"content_block_start","index":self.index,"content_block":block}));
                }
                frames.push(json!({"type":"content_block_delta","index":self.index,"delta":delta}));
            }
            Event::Piece(Piece::Tool { id, name, input }) => {
                self.close(&mut frames);
                frames.push(json!({"type":"content_block_start","index":self.index,
                    "content_block":{"type":"tool_use","id":id,"name":name,"input":{}}}));
                frames.push(json!({"type":"content_block_delta","index":self.index,
                    "delta":{"type":"input_json_delta","partial_json":input.to_string()}}));
                frames.push(json!({"type":"content_block_stop","index":self.index}));
                self.index += 1;
            }
            Event::Finish(stop, usage) => {
                self.close(&mut frames);
                frames.push(json!({"type":"message_delta","delta":{"stop_reason":stop,"stop_sequence":null},"usage":usage}));
                frames.push(json!({"type":"message_stop"}));
            }
            Event::Fail(error) => frames.push(error.envelope()),
        }
        frames
    }

    fn close(&mut self, frames: &mut Vec<Value>) {
        if self.active.take().is_some() {
            frames.push(json!({"type":"content_block_stop","index":self.index}));
            self.index += 1;
        }
    }
}

#[derive(Default)]
pub struct TextChunks(Option<TextKind>);

impl TextChunks {
    pub fn push(&mut self, kind: TextKind, text: &str) -> Vec<Piece> {
        let mut pieces = Vec::new();
        let mut text = if self.0 == Some(kind) {
            self.0 = None;
            cloak::restore(&format!("/{text}"))
        } else {
            pieces.extend(self.flush());
            cloak::restore(text)
        };
        if text.ends_with('/') {
            text.pop();
            self.0 = Some(kind);
        }
        if !text.is_empty() {
            pieces.push(Piece::Text(kind, text));
        }
        pieces
    }

    pub fn flush(&mut self) -> Option<Piece> {
        self.0.take().map(|kind| Piece::Text(kind, "/".to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_schema_and_catalog_order() {
        assert_eq!(
            normalized_schema(&json!({"required":["z","a","z"],"ignored":1})).unwrap(),
            json!({"type":"object","properties":{},"required":["a","z"]})
        );
        assert!(normalized_schema(&json!({"type":"array"})).is_err());
        assert!(normalized_schema(&json!({"properties":[]})).is_err());
    }

    #[test]
    fn sse_indices_and_authoritative_usage() {
        let usage: Usage = serde_json::from_value(json!({"inputTokens":100,"outputTokens":23,
            "thoughtTokens":10,"cachedReadTokens":20,"cachedWriteTokens":5,"totalTokens":123}))
        .unwrap();
        let mut frames = Frames::default();
        assert_eq!(
            frames.event(Event::Piece(Piece::Text(TextKind::Thinking, "a".into())))[1]["delta"]
                ["type"],
            "thinking_delta"
        );
        assert_eq!(
            frames
                .event(Event::Piece(Piece::Text(TextKind::Thinking, "b".into())))
                .len(),
            1
        );
        let text = frames.event(Event::Piece(Piece::Text(TextKind::Text, "c".into())));
        assert_eq!(text[0]["type"], "content_block_stop");
        assert_eq!(text[1]["index"], 1);
        let tools = frames.event(Event::Piece(Piece::Tool {
            id: "toolu_x".into(),
            name: "read".into(),
            input: json!({"x":1}),
        }));
        assert_eq!(tools[1]["index"], 2);
        assert_eq!(tools[2]["delta"]["partial_json"], r#"{"x":1}"#);
        let end = frames.event(Event::Finish("tool_use", usage.into()));
        assert_eq!(
            end[0]["usage"],
            json!({"input_tokens":75,"output_tokens":23,"cache_creation_input_tokens":5,"cache_read_input_tokens":20})
        );
        assert_eq!(end[1]["type"], "message_stop");
    }

    #[test]
    fn keeps_uncached_input_and_uses_thought_tokens_as_an_output_floor() {
        for (reported, input, output) in [
            (
                json!({"inputTokens":2131,"outputTokens":4,"cachedReadTokens":15914,
                "cachedWriteTokens":0,"thoughtTokens":0,"totalTokens":18049}),
                2131,
                4,
            ),
            (
                json!({"inputTokens":100,"outputTokens":3,"cachedReadTokens":20,
                "cachedWriteTokens":5,"thoughtTokens":8}),
                100,
                8,
            ),
        ] {
            let usage = TokenUsage::from(serde_json::from_value::<Usage>(reported).unwrap());
            assert_eq!(usage.input_tokens, input);
            assert_eq!(usage.output_tokens, output);
        }
    }

    #[test]
    fn accepts_sdk_blocks_and_normalizes_only_client_tools_and_inline_images() {
        let request: Request = serde_json::from_value(json!({
            "model":"test","max_tokens":32,
            "tools":[
                {"type":"web_search_20250305","name":"web_search"},
                {"type":"builtin","name":"ignored","input_schema":{"type":"array"}},
                {"name":"missing_schema"},
                {"type":"custom","name":"read","description":null,"input_schema":{"type":"object"}}
            ],
            "messages":[
                {"role":"assistant","content":[
                    {"type":"server_tool_use","id":"srvtoolu_x","name":"web_search","input":{}},
                    {"type":"web_search_tool_result","tool_use_id":"srvtoolu_x","content":[]}
                ]},
                {"role":"user","content":[
                    {"type":"document","source":{"type":"url","url":"https://example.com"}},
                    {"type":"tool_result","tool_use_id":"toolu_x","content":[
                        {"type":"tool_reference","tool_name":"read"}
                    ]},
                    {"type":"image","source":{"type":"base64","media_type":"image/png","data":" A Q\r\nID "}}
                ]}
            ]
        })).unwrap();
        request.validate(true).unwrap();
        let catalog = request.catalog().unwrap();
        assert_eq!(catalog.tools.len(), 1);
        assert_eq!(catalog.tools[0]["name"], "read");
        assert_eq!(catalog.tools[0]["description"], "");
        assert!(request.input_tokens() > 0);
        assert_eq!(
            image(&request.messages[1].content[2]).unwrap()["data"],
            "AQID"
        );
        assert!(
            image(&json!({"source":{"type":"base64","media_type":"image/png","data":" ? "}}))
                .is_err()
        );
    }

    #[test]
    fn appends_user_text_to_the_last_result_in_message_order() {
        let request: Request = serde_json::from_value(json!({
            "model":"test","max_tokens":32,
            "messages":[{"role":"user","content":[
                {"type":"tool_result","tool_use_id":"z","content":"first"},
                {"type":"text","text":"reminder one"},
                {"type":"tool_result","tool_use_id":"a","content":"last"},
                {"type":"text","text":"reminder two"}
            ]}]
        }))
        .unwrap();
        let results = request.results().unwrap();
        assert_eq!(results["z"]["content"], json!([text_block("first")]));
        assert_eq!(
            results["a"]["content"],
            json!([
                text_block("last"),
                text_block("reminder one"),
                text_block("reminder two")
            ])
        );
    }

    #[test]
    fn bounds_serialized_prompt_size_and_preserves_newest_turn() {
        let history = "é\\\n".repeat(600);
        let plan = PromptPlan::pack(
            vec![vec![text_block(&history)], vec![text_block("new")]],
            512,
        );
        assert!(plan.seeds.len() > 1);
        assert!(plan.seeds.iter().all(|seed| blocks_size(seed) <= 512));
        assert_eq!(
            plan.seeds
                .iter()
                .flatten()
                .filter_map(|block| block["text"].as_str())
                .collect::<String>(),
            history
        );
        assert_eq!(plan.latest, vec![text_block("new")]);
        let oversized = PromptPlan::pack(vec![vec![text_block(history)]], 512);
        assert!(blocks_size(&oversized.latest) <= 512);
        assert!(oversized.latest.last().unwrap()["text"]
            .as_str()
            .unwrap()
            .contains("truncated"));
    }

    #[test]
    fn restores_slash_joiner_across_delta_boundaries() {
        let mut chunks = TextChunks::default();
        let mut content = Content::default();
        for piece in chunks
            .push(TextKind::Text, "say /")
            .into_iter()
            .chain(chunks.push(TextKind::Text, "\u{2060}plan/"))
            .chain(chunks.flush())
        {
            content.push(piece);
        }
        assert_eq!(content.blocks(), [text_block("say /plan/")]);
    }
}
