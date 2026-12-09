use regex::Regex;
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::HashSet,
    fs, io,
    path::PathBuf,
    sync::{Arc, Mutex, MutexGuard},
    time::SystemTime,
};

const DEFAULT: &str = include_str!("../cloak.toml");
const SHIELDED_SLASH: &str = "/\u{2060}";

#[derive(Deserialize)]
struct Definition {
    #[serde(default)]
    slash_commands: Vec<String>,
    #[serde(default)]
    rules: Vec<RuleDefinition>,
    #[serde(default)]
    paragraph_rewrites: Vec<Paragraph>,
}

#[derive(Deserialize)]
struct RuleDefinition {
    phrase: String,
    replacement: String,
    #[serde(default)]
    apply_in_user: bool,
    #[serde(default)]
    match_to_eol: bool,
    #[serde(default)]
    workbuddy_tail: bool,
}

#[derive(Deserialize)]
struct Paragraph {
    from: String,
    to: String,
}

pub struct Rules {
    slash: Regex,
    separator: Regex,
    commands: HashSet<String>,
    rules: Vec<(Regex, RuleDefinition)>,
    paragraphs: Vec<(Regex, String)>,
}

impl Rules {
    fn parse(text: &str) -> Result<Self, crate::config::AnyError> {
        let definition: Definition = toml::from_str(text)?;
        let mut rules = Vec::new();
        for rule in definition.rules {
            rules.push((
                Regex::new(&format!("(?i){}", flexible(&rule.phrase)?))?,
                rule,
            ));
        }
        let mut paragraphs = Vec::new();
        for paragraph in definition.paragraph_rewrites {
            paragraphs.push((
                Regex::new(&format!(r"(?i)\A{}\z", flexible(&paragraph.from)?))?,
                paragraph.to,
            ));
        }
        Ok(Self {
            slash: Regex::new(r"/[A-Za-z0-9][A-Za-z0-9_-]*")?,
            separator: Regex::new(r"\r?\n[^\S\r\n]*\r?\n")?,
            commands: definition
                .slash_commands
                .into_iter()
                .map(|name| name.trim_start_matches('/').to_ascii_lowercase())
                .collect(),
            rules,
            paragraphs,
        })
    }

    pub fn apply(&self, input: &str, user: bool, dynamic: &HashSet<String>) -> String {
        let mut text = input.to_owned();
        if !user && !self.paragraphs.is_empty() {
            let mut start = 0;
            let mut output = String::with_capacity(text.len());
            for separator in self.separator.find_iter(&text) {
                self.rewrite_paragraph(&text[start..separator.start()], &mut output);
                output.push_str(separator.as_str());
                start = separator.end();
            }
            self.rewrite_paragraph(&text[start..], &mut output);
            text = output;
        }
        for (matcher, rule) in &self.rules {
            if !user || rule.apply_in_user {
                if let Some(rewritten) = rewrite(&text, matcher, rule) {
                    text = rewritten;
                }
            }
        }
        self.defuse(&text, dynamic)
    }

    pub fn defuse(&self, input: &str, dynamic: &HashSet<String>) -> String {
        let mut output = String::new();
        let mut cursor = 0;
        for command in self.slash.find_iter(input) {
            if !input[..command.start()]
                .chars()
                .next_back()
                .is_none_or(char::is_whitespace)
                || !input[command.end()..]
                    .chars()
                    .next()
                    .is_none_or(char::is_whitespace)
            {
                continue;
            }
            let name = command.as_str()[1..].to_ascii_lowercase();
            if self.commands.contains(&name) || dynamic.contains(&name) {
                output.push_str(&input[cursor..command.start()]);
                output.push_str(SHIELDED_SLASH);
                cursor = command.start() + 1;
            }
        }
        output.push_str(&input[cursor..]);
        output
    }

    fn rewrite_paragraph(&self, paragraph: &str, output: &mut String) {
        let left = paragraph.len() - paragraph.trim_start().len();
        let body = paragraph[left..].trim_end();
        let visible: String = body
            .chars()
            .filter(|character| !invisible(*character))
            .collect();
        if let Some((_, replacement)) = self
            .paragraphs
            .iter()
            .find(|(pattern, _)| pattern.is_match(&visible))
        {
            output.push_str(&paragraph[..left]);
            output.push_str(replacement);
            output.push_str(&paragraph[left + body.len()..]);
        } else {
            output.push_str(paragraph);
        }
    }
}

fn flexible(phrase: &str) -> Result<String, crate::config::AnyError> {
    let visible: String = phrase
        .chars()
        .filter(|character| !invisible(*character))
        .collect();
    let expression = visible
        .split_whitespace()
        .map(regex::escape)
        .collect::<Vec<_>>()
        .join(r"\s+");
    if expression.is_empty() {
        return Err("cloak phrase cannot be empty".into());
    }
    Ok(expression)
}

fn invisible(character: char) -> bool {
    matches!(character, '\u{00ad}' | '\u{180e}' | '\u{200b}'..='\u{200f}'
        | '\u{2060}'..='\u{2064}' | '\u{feff}')
}

fn rewrite(input: &str, matcher: &Regex, rule: &RuleDefinition) -> Option<String> {
    let (visible, positions) = if input.is_ascii() || !input.chars().any(invisible) {
        (std::borrow::Cow::Borrowed(input), Vec::new())
    } else {
        let mut visible = String::with_capacity(input.len());
        let mut positions = Vec::new();
        for (offset, character) in input.char_indices() {
            if !invisible(character) {
                visible.push(character);
                positions.extend(offset..offset + character.len_utf8());
            }
        }
        positions.push(input.len());
        (std::borrow::Cow::Owned(visible), positions)
    };
    let offset = |index| positions.get(index).copied().unwrap_or(index);
    let mut matches = matcher.find_iter(&visible).peekable();
    matches.peek()?;
    let mut output = String::new();
    let mut cursor = 0;
    for found in matches {
        let start = offset(found.start());
        if start < cursor {
            continue;
        }
        let end = offset(found.end());
        let tail = &input[end..];
        let line = tail.split(['\r', '\n']).next().unwrap_or_default();
        let consumed = if rule.match_to_eol {
            line.len()
        } else if rule.workbuddy_tail {
            line.match_indices('.')
                .find(|(index, _)| {
                    line[index + 1..]
                        .chars()
                        .next()
                        .is_none_or(char::is_whitespace)
                })
                .map_or(line.len(), |(index, _)| index + 1)
        } else {
            0
        };
        output.push_str(&input[cursor..start]);
        output.push_str(&rule.replacement);
        cursor = end + consumed;
    }
    output.push_str(&input[cursor..]);
    Some(output)
}

pub fn restore(input: &str) -> String {
    input.replace(SHIELDED_SLASH, "/")
}

pub fn restore_arguments(value: Value) -> Value {
    match value {
        Value::String(text) => Value::String(restore(&text)),
        Value::Array(values) => Value::Array(values.into_iter().map(restore_arguments).collect()),
        Value::Object(values) => Value::Object(
            values
                .into_iter()
                .map(|(key, value)| (restore(&key), restore_arguments(value)))
                .collect(),
        ),
        value => value,
    }
}

pub fn lock<State>(mutex: &Mutex<State>) -> MutexGuard<'_, State> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub struct Cloak {
    path: PathBuf,
    default: Arc<Rules>,
    active: Mutex<(Option<SystemTime>, Arc<Rules>)>,
}

impl Cloak {
    pub fn new(path: PathBuf) -> Result<Self, crate::config::AnyError> {
        use std::{io::Write, os::unix::fs::OpenOptionsExt};
        let default = Arc::new(Rules::parse(DEFAULT)?);
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)?;
        }
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
        {
            Ok(mut file) => file.write_all(DEFAULT.as_bytes())?,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => {
                tracing::warn!(%error, path = %path.display(), "could not seed cloak rules")
            }
        }
        Ok(Self {
            path,
            active: Mutex::new((None, default.clone())),
            default,
        })
    }

    pub fn current(&self) -> Arc<Rules> {
        let modified = fs::metadata(&self.path)
            .and_then(|meta| meta.modified())
            .ok();
        let mut active = lock(&self.active);
        if active.0 != modified {
            active.0 = modified;
            if modified.is_none() {
                active.1 = self.default.clone();
            } else {
                match fs::read_to_string(&self.path)
                    .map_err(Into::into)
                    .and_then(|text| Rules::parse(&text))
                {
                    Ok(rules) => active.1 = Arc::new(rules),
                    Err(error) => {
                        tracing::warn!(%error, "invalid cloak config; retaining last valid rules")
                    }
                }
            }
        }
        active.1.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_default_patterns_match_across_case_spacing_and_invisible_chars() {
        let definition: Definition = toml::from_str(DEFAULT).unwrap();
        let rules = Rules::parse(DEFAULT).unwrap();
        assert_eq!(definition.rules.len(), 14);
        let invisible = "\u{00ad}\u{180e}\u{200b}\u{200c}\u{200d}\u{200e}\u{200f}\u{2060}\u{2061}\u{2062}\u{2063}\u{2064}\u{feff}";
        for rule in definition.rules {
            let mut input = rule.phrase.to_uppercase().replace(' ', "\t\u{2003}");
            input.insert_str(1, invisible);
            if rule.match_to_eol {
                input.push_str(" secret");
            }
            if rule.workbuddy_tail {
                input.push_str(" WorkBuddy 1.2. Keep this.");
            }
            let expected = if rule.workbuddy_tail {
                format!("{} Keep this.", rule.replacement)
            } else {
                rule.replacement.clone()
            };
            assert_eq!(rules.apply(&input, false, &HashSet::new()), expected);
            assert_eq!(
                rules.apply(&input, true, &HashSet::new()),
                if rule.apply_in_user { expected } else { input }
            );
        }
    }

    #[test]
    fn preserves_other_paragraphs_and_only_defuses_known_commands() {
        let definition: Definition = toml::from_str(DEFAULT).unwrap();
        let rules = Rules::parse(DEFAULT).unwrap();
        let paragraph = &definition.paragraph_rewrites[0];
        let dynamic = HashSet::from(["custom".to_owned()]);
        let input = format!(
            "{}\n\n/plan /custom /unknown https://x/plan",
            paragraph.from
        );
        let output = rules.apply(&input, false, &dynamic);
        assert_eq!(
            output,
            format!(
                "{}\n\n/\u{2060}plan /\u{2060}custom /unknown https://x/plan",
                paragraph.to
            )
        );
        assert_eq!(
            restore_arguments(serde_json::json!({"args":[output]}))["args"][0],
            format!("{}\n\n/plan /custom /unknown https://x/plan", paragraph.to)
        );
    }

    #[test]
    fn seeds_reloads_and_uses_last_valid_or_embedded_rules() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("cloak.toml");
        let cloak = Cloak::new(path.clone()).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), DEFAULT);
        let check = || cloak.current().apply("/plan /other", true, &HashSet::new());
        assert_eq!(check(), "/\u{2060}plan /other");
        std::thread::sleep(std::time::Duration::from_millis(20));
        fs::write(&path, "slash_commands=['other']").unwrap();
        assert_eq!(check(), "/plan /\u{2060}other");
        std::thread::sleep(std::time::Duration::from_millis(20));
        fs::write(&path, "invalid toml !!").unwrap();
        assert_eq!(check(), "/plan /\u{2060}other");
        fs::remove_file(path).unwrap();
        assert_eq!(check(), "/\u{2060}plan /other");
    }

    #[test]
    fn defuses_only_whitespace_delimited_commands() {
        let rules = Rules::parse(DEFAULT).unwrap();
        let dynamic = HashSet::from(["custom".to_owned()]);
        assert_eq!(
            rules.defuse("/plan\u{2003}/CUSTOM\n/plan", &dynamic),
            "/\u{2060}plan\u{2003}/\u{2060}CUSTOM\n/\u{2060}plan"
        );
        let literals = r#"/plan/foo /plan.txt "/plan" `/plan` [ /plan] {"path":"/plan"}"#;
        assert_eq!(rules.defuse(literals, &dynamic), literals);
    }
}
