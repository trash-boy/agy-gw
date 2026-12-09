use std::io::{self, Read, Write};

pub fn run(patterns: &[std::ffi::OsString]) -> io::Result<()> {
    let mut input = String::new();
    let valid = io::stdin()
        .lock()
        .take(1024 * 1024 + 1)
        .read_to_string(&mut input)
        .is_ok()
        && input.len() <= 1024 * 1024;
    let name = valid
        .then(|| tool_name(&input))
        .flatten()
        .filter(|name| !name.is_empty());
    let mut output = io::stdout().lock();
    if name.as_ref().is_some_and(|name| {
        patterns
            .iter()
            .filter_map(|pattern| pattern.to_str())
            .any(|pattern| glob(pattern.as_bytes(), name.as_bytes()))
    }) {
        writeln!(output, "{{\"decision\":\"allow\"}}")
    } else {
        let name = name.as_deref().unwrap_or("This tool");
        let reason =
            format!("{name} is turned off in this session. Use only the tools you were given.");
        serde_json::to_writer(
            &mut output,
            &serde_json::json!({"decision":"deny","reason":reason}),
        )?;
        writeln!(output)
    }
}

fn glob(mut pattern: &[u8], mut text: &[u8]) -> bool {
    let mut retry = None;
    while let Some((&first, rest)) = text.split_first() {
        match pattern.split_first() {
            Some((b'*', after)) => {
                pattern = after;
                retry = Some((after, text));
            }
            Some((&symbol, after)) if symbol == b'?' || symbol == first => {
                pattern = after;
                text = rest;
            }
            _ => match retry {
                Some((after, [_, remaining @ ..])) => {
                    retry = Some((after, remaining));
                    pattern = after;
                    text = remaining;
                }
                _ => return false,
            },
        }
    }
    pattern.iter().all(|symbol| *symbol == b'*')
}

fn tool_name(input: &str) -> Option<String> {
    let mut parser = Parser(input);
    let name = parser.name(false)?;
    parser.space();
    parser.0.is_empty().then_some(name)
}

struct Parser<'a>(&'a str);

impl Parser<'_> {
    fn name(&mut self, nested: bool) -> Option<String> {
        self.eat('{')?;
        let mut name = None;
        if self.eat('}').is_some() {
            return None;
        }
        loop {
            let key = self.string(true)?;
            self.eat(':')?;
            let value = match (nested, key.as_str()) {
                (true, "name") | (false, "tool_name" | "toolName") => Some(self.string(true)?),
                (false, "toolCall") => Some(self.name(true)?),
                _ => {
                    self.value(usize::from(nested))?;
                    None
                }
            };
            if let Some(value) = value {
                if name.replace(value).is_some() {
                    return None;
                }
            }
            if self.eat('}').is_some() {
                return name;
            }
            self.eat(',')?;
        }
    }

    fn space(&mut self) {
        self.0 = self.0.trim_start_matches([' ', '\t', '\r', '\n']);
    }

    fn eat(&mut self, token: char) -> Option<()> {
        self.space();
        self.0 = self.0.strip_prefix(token)?;
        Some(())
    }

    fn hex(&mut self) -> Option<u16> {
        let digits = self.0.get(..4)?;
        if !digits.bytes().all(|digit| digit.is_ascii_hexdigit()) {
            return None;
        }
        self.0 = self.0.get(4..)?;
        u16::from_str_radix(digits, 16).ok()
    }

    fn string(&mut self, save: bool) -> Option<String> {
        self.eat('"')?;
        let mut output = String::new();
        loop {
            let character = self.0.chars().next()?;
            self.0 = &self.0[character.len_utf8()..];
            let decoded = match character {
                '"' => return Some(output),
                '\\' => {
                    let escape = self.0.chars().next()?;
                    self.0 = &self.0[escape.len_utf8()..];
                    match escape {
                        '"' | '\\' | '/' => escape,
                        'b' => '\x08',
                        'f' => '\x0c',
                        'n' => '\n',
                        'r' => '\r',
                        't' => '\t',
                        'u' => {
                            let high = self.hex()?;
                            let code = if (0xd800..=0xdbff).contains(&high) {
                                self.0 = self.0.strip_prefix("\\u")?;
                                let low = self.hex()?;
                                if !(0xdc00..=0xdfff).contains(&low) {
                                    return None;
                                }
                                0x10000 + ((u32::from(high) - 0xd800) << 10) + u32::from(low)
                                    - 0xdc00
                            } else {
                                u32::from(high)
                            };
                            char::from_u32(code)?
                        }
                        _ => return None,
                    }
                }
                '\0'..='\x1f' => return None,
                _ => character,
            };
            if save {
                output.push(decoded);
            }
        }
    }

    fn digits(&mut self) -> Option<()> {
        let digits = self
            .0
            .trim_start_matches(|character: char| character.is_ascii_digit());
        if digits.len() == self.0.len() {
            return None;
        }
        self.0 = digits;
        Some(())
    }

    fn number(&mut self) -> Option<()> {
        self.0 = self.0.strip_prefix('-').unwrap_or(self.0);
        if let Some(rest) = self.0.strip_prefix('0') {
            self.0 = rest;
        } else {
            self.digits()?;
        }
        if let Some(rest) = self.0.strip_prefix('.') {
            self.0 = rest;
            self.digits()?;
        }
        if let Some(rest) = self.0.strip_prefix(['e', 'E']) {
            self.0 = rest.strip_prefix(['+', '-']).unwrap_or(rest);
            self.digits()?;
        }
        Some(())
    }

    fn value(&mut self, depth: usize) -> Option<()> {
        if depth >= 128 {
            return None;
        }
        self.space();
        match self.0.chars().next()? {
            '"' => return self.string(false).map(drop),
            open @ ('[' | '{') => {
                let close = if open == '{' { '}' } else { ']' };
                self.eat(open)?;
                if self.eat(close).is_some() {
                    return Some(());
                }
                loop {
                    if open == '{' {
                        self.string(false)?;
                        self.eat(':')?;
                    }
                    self.value(depth + 1)?;
                    if self.eat(close).is_some() {
                        break;
                    }
                    self.eat(',')?;
                }
            }
            't' => self.0 = self.0.strip_prefix("true")?,
            'f' => self.0 = self.0.strip_prefix("false")?,
            'n' => self.0 = self.0.strip_prefix("null")?,
            '-' | '0'..='9' => return self.number(),
            _ => return None,
        }
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_only_unambiguous_valid_top_level_names() {
        assert_eq!(
            tool_name(r#"{"toolName":"a\uD83D\uDE00","tool_input":[1e-2,null,{"nested":false}]}"#)
                .as_deref(),
            Some("a😀")
        );
        for input in [
            r#"{"tool_name":"allow","toolName":"deny"}"#,
            r#"{"toolName":"allow","tool_input":01}"#,
            r#"{"toolName":"allow","tool_input":[1,]}"#,
            r#"{"toolName":"allow"} garbage"#,
            r#"{"toolName":"\uD83D"}"#,
        ] {
            assert!(tool_name(input).is_none(), "{input}");
        }
    }

    #[test]
    fn matches_full_name_with_multiple_wildcards() {
        assert!(glob(b"mcp_*_?*", b"mcp_ide-tools_read"));
        assert!(glob(b"mcp_*_read", b"mcp_foo_bar_read"));
        assert!(!glob(b"mcp_*_read", b"other_mcp_a_read"));
        assert!(!glob(b"mcp_*_read", b"mcp_a_read_extra"));
    }

    #[test]
    fn parses_real_hook_and_rejects_ambiguous_or_spoofed_names() {
        assert_eq!(
            tool_name(r#"{"hookEventName":"PreToolUse","conversationId":"session","toolCall":{"name":"mcp_ide-tools_read","args":{}}}"#)
                .as_deref(),
            Some("mcp_ide-tools_read")
        );
        for input in [
            r#"{"toolCall":{"args":{"name":"mcp_ide-tools_read"}}}"#,
            r#"{"toolCall":{"name":"read_file","name":"mcp_ide-tools_read"}}"#,
            r#"{"toolCall":{"name":"mcp_ide-tools_read"},"toolName":"run_command"}"#,
            r#"{"toolName":"mcp_ide-tools_read","toolCall":null}"#,
            r#"{"toolCall":{"name":"mcp_ide-tools_read"},"toolCall":{"name":"mcp_ide-tools_read"}}"#,
        ] {
            assert!(tool_name(input).is_none(), "{input}");
        }
    }
}
