use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    env,
    ffi::OsString,
    fs, io,
    net::SocketAddr,
    os::unix::{
        ffi::OsStrExt,
        fs::{symlink, DirBuilderExt, PermissionsExt},
    },
    path::{Path, PathBuf},
    time::Duration,
};

pub type AnyError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Clone)]
pub struct Config {
    pub listen: SocketAddr,
    pub agy: PathBuf,
    pub state: PathBuf,
    pub gemini: Option<PathBuf>,
    pub cloak: PathBuf,
    pub home: Option<PathBuf>,
    pub max_procs: usize,
    pub idle: Duration,
    pub api_key: Option<String>,
    pub prewarm: bool,
    pub thinking: bool,
    pub call_deadline: Duration,
    pub prompt_bytes: usize,
}

pub const USAGE: &str = "agy-gw serve [--listen ADDR] [--agy-path PATH] [--state-dir PATH] \
    [--gemini-dir PATH|default] \
    [--cloak-config PATH] [--max-procs N] [--idle-secs N] [--api-key KEY] \
    [--no-prewarm] [--allow-thinking[=BOOL]]\nagy-gw models [serve options]\n\
    agy-gw nc\nagy-gw gate [patterns...]\n\
    --gemini-dir / AGY_GW_GEMINI_DIR: defaults to <state_dir>/agy-home; \
    use default, off, false, 0, or none to opt out unless AGY's gateway is enabled.";

impl Config {
    pub fn parse(args: &[OsString]) -> Result<Self, AnyError> {
        let mut flags = HashMap::new();
        let mut remaining = args.iter().peekable();
        while let Some(argument) = remaining.next() {
            let argument = argument.to_str().ok_or("option is not valid UTF-8")?;
            let (flag, inline) = argument
                .split_once('=')
                .map_or((argument, None), |(flag, value)| (flag, Some(value)));
            let value = match flag {
                "--no-prewarm" if inline.is_none() => OsString::from("false"),
                "--prewarm" | "--allow-thinking" => {
                    if let Some(value) = inline {
                        value.into()
                    } else if remaining
                        .peek()
                        .and_then(|value| value.to_str())
                        .is_some_and(|value| !value.starts_with("--"))
                    {
                        remaining.next().cloned().ok_or("missing boolean")?
                    } else {
                        "true".into()
                    }
                }
                "--listen" | "--agy-path" | "--cloak-config" | "--state-dir" | "--max-procs"
                | "--idle-secs" | "--api-key" | "--gemini-dir" => inline
                    .map(OsString::from)
                    .or_else(|| remaining.next().cloned())
                    .ok_or_else(|| format!("{flag} requires a value"))?,
                _ => return Err(format!("unknown option: {flag}").into()),
            };
            flags.insert(flag, value);
        }
        let selected = |flag, name| flags.get(flag).cloned().or_else(|| env::var_os(name));
        let text = |flag, name, default: &str| -> Result<String, AnyError> {
            selected(flag, name).map_or_else(
                || Ok(default.to_owned()),
                |value| {
                    value
                        .into_string()
                        .map_err(|_| format!("{name} must be valid UTF-8").into())
                },
            )
        };
        let cwd = env::current_dir()?;
        let home = env::var_os("HOME")
            .filter(|value| !value.is_empty())
            .map(|value| cwd.join(value));
        let state = selected("--state-dir", "AGY_GW_STATE_DIR")
            .map(PathBuf::from)
            .or_else(|| home.as_ref().map(|home| home.join(".local/state/agy-gw")))
            .ok_or("set --state-dir when HOME is unavailable")?;
        let state = cwd.join(state);
        let gemini = match selected("--gemini-dir", "AGY_GW_GEMINI_DIR") {
            None => Some(state.join("agy-home")),
            Some(value) if value.is_empty() => return Err("--gemini-dir requires a value".into()),
            Some(value) => match value.to_str().map(str::to_ascii_lowercase).as_deref() {
                Some("default" | "off" | "false" | "0" | "none") => None,
                _ => Some(cwd.join(value)),
            },
        };
        let cloak = selected("--cloak-config", "AGY_GW_CLOAK_CONFIG")
            .map(PathBuf::from)
            .unwrap_or_else(|| state.join("cloak.toml"));
        let agy = find_agy(selected("--agy-path", "AGY_PATH"), home.as_deref())?;
        let max_procs = text("--max-procs", "AGY_GW_MAX_PROCS", "4")?.parse()?;
        let prompt_bytes = text("", "AGY_GW_MAX_PROMPT_BYTES", "114688")?.parse()?;
        let deadline: u64 = text("", "AGY_GW_IDE_CALL_DEADLINE_MS", "150000")?.parse()?;
        if max_procs == 0 || deadline == 0 || !(128..=112 * 1024).contains(&prompt_bytes) {
            return Err("max-procs and call deadline must be positive; prompt budget must be 128..=114688 bytes".into());
        }
        let prewarm = !flags.contains_key("--no-prewarm")
            && parse_bool(&text("--prewarm", "AGY_GW_PREWARM", "true")?)?;
        Ok(Self {
            listen: text("--listen", "AGY_GW_LISTEN", "127.0.0.1:3435")?.parse()?,
            agy,
            state,
            gemini,
            cloak,
            home,
            max_procs,
            idle: Duration::from_secs(text("--idle-secs", "AGY_GW_IDLE_SECS", "180")?.parse()?),
            api_key: Some(text("--api-key", "AGY_GW_API_KEY", "")?).filter(|key| !key.is_empty()),
            prewarm,
            thinking: parse_bool(&text("--allow-thinking", "AGY_GW_THINKING", "true")?)?,
            call_deadline: Duration::from_millis(deadline.min(179_000)),
            prompt_bytes,
        })
    }
}

fn parse_bool(value: &str) -> Result<bool, AnyError> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" => Ok(true),
        "false" | "0" | "no" => Ok(false),
        _ => Err(format!("invalid boolean: {value}").into()),
    }
}

fn find_agy(explicit: Option<OsString>, home: Option<&Path>) -> Result<PathBuf, AnyError> {
    let path = env::var_os("PATH").unwrap_or_default();
    let candidates = |name: &Path| {
        env::split_paths(&path)
            .map(|directory| directory.join(name))
            .collect::<Vec<_>>()
    };
    let choices = if let Some(explicit) = explicit {
        let explicit = PathBuf::from(explicit);
        if explicit.as_os_str().as_bytes().contains(&b'/') {
            vec![explicit]
        } else {
            candidates(&explicit)
        }
    } else {
        let mut choices = candidates(Path::new("agy"));
        if let Some(home) = home {
            choices.extend([home.join(".gemini/bin/agy"), home.join(".local/bin/agy")]);
        }
        choices.push(PathBuf::from("/opt/homebrew/bin/agy"));
        choices
    };
    for choice in choices {
        if fs::metadata(&choice)
            .is_ok_and(|metadata| metadata.is_file() && metadata.permissions().mode() & 0o111 != 0)
        {
            return Ok(fs::canonicalize(choice)?);
        }
    }
    Err("cannot find an executable agy; set --agy-path or AGY_PATH".into())
}

pub fn random_hex() -> io::Result<String> {
    let mut bytes = [0_u8; 24];
    getrandom::fill(&mut bytes).map_err(|error| io::Error::other(error.to_string()))?;
    Ok(hex(&bytes))
}

pub fn fingerprint(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(output, "{byte:02x}");
    }
    output
}

pub fn atomic_write(path: &Path, bytes: &[u8]) -> io::Result<()> {
    use std::{io::Write, os::unix::fs::OpenOptionsExt};
    let temp = path.with_file_name(format!(".agy-gw-{}.tmp", random_hex()?));
    let result = (|| {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temp)?;
        file.write_all(bytes)?;
        fs::rename(&temp, path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(temp);
    }
    result
}

pub struct RuntimeFiles {
    pub root: PathBuf,
    pub shim: PathBuf,
    pub gemini: Option<PathBuf>,
}

impl RuntimeFiles {
    pub fn new(config: &Config) -> Result<Self, AnyError> {
        fs::create_dir_all(&config.state)?;
        let root = config.state.join(format!("run-{}", random_hex()?));
        fs::create_dir(&root)?;
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
        let mut files = Self {
            shim: root.join("bin"),
            root,
            gemini: None,
        };
        fs::create_dir(&files.shim)?;
        let exe = env::current_exe()?;
        let shim = files.shim.join("nc");
        if symlink(&exe, &shim).is_err() {
            fs::copy(&exe, &shim)?;
        }
        files.gemini = if let Some(gemini) = &config.gemini {
            prepare_gemini_home(gemini, config.home.as_deref())?;
            Some(gemini.clone())
        } else {
            gateway_free(config.home.as_deref(), &files.root)?
        };
        Ok(files)
    }
}

impl Drop for RuntimeFiles {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn prepare_gemini_home(target: &Path, home: Option<&Path>) -> io::Result<()> {
    let mut private_dir = fs::DirBuilder::new();
    private_dir.recursive(true).mode(0o700);
    private_dir.create(target)?;
    let Some(source) =
        home.map(|home| home.join(".gemini/antigravity-cli/antigravity-oauth-token"))
    else {
        return Ok(());
    };
    if !source.is_file() {
        return Ok(());
    }
    let auth_dir = target.join("antigravity-cli");
    private_dir.create(&auth_dir)?;
    match symlink(source, auth_dir.join("antigravity-oauth-token")) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(error),
    }
}

fn gateway_free(home: Option<&Path>, runtime: &Path) -> Result<Option<PathBuf>, AnyError> {
    let Some(source) = home.map(|home| home.join(".gemini")) else {
        return Ok(None);
    };
    let bytes = match fs::read(source.join("config/config.json")) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let mut config: serde_json::Value = serde_json::from_slice(&bytes)?;
    if config
        .pointer("/gateway/enabled")
        .and_then(serde_json::Value::as_bool)
        != Some(true)
    {
        return Ok(None);
    }
    let object = config
        .as_object_mut()
        .ok_or("Gemini config is not an object")?;
    object.remove("gateway");
    object.remove("models");
    let target = runtime.join("gemini");
    fs::create_dir_all(target.join("config"))?;
    for (input, output, skip) in [
        (source.clone(), target.clone(), "config"),
        (source.join("config"), target.join("config"), "config.json"),
    ] {
        for entry in fs::read_dir(input)? {
            let entry = entry?;
            if entry.file_name() != skip {
                symlink(entry.path(), output.join(entry.file_name()))?;
            }
        }
    }
    atomic_write(
        &target.join("config/config.json"),
        &serde_json::to_vec_pretty(&config)?,
    )?;
    Ok(Some(target))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_gateway_free_snapshot_without_editing_source() {
        let temp = tempfile::tempdir().unwrap();
        let config = temp.path().join(".gemini/config");
        fs::create_dir_all(&config).unwrap();
        let original = br#"{"gateway":{"enabled":true},"models":["a"],"keep":42}"#;
        fs::write(config.join("config.json"), original).unwrap();
        fs::write(config.join("session"), b"example").unwrap();
        let mirror = gateway_free(Some(temp.path()), temp.path())
            .unwrap()
            .unwrap();
        assert_eq!(fs::read(config.join("config.json")).unwrap(), original);
        let contents: serde_json::Value =
            serde_json::from_slice(&fs::read(mirror.join("config/config.json")).unwrap()).unwrap();
        assert_eq!(contents, serde_json::json!({"keep":42}));
        assert_eq!(fs::read(mirror.join("config/session")).unwrap(), b"example");
    }
}
