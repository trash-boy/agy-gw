use crate::{
    acp::{self, Acp, Model, Models, PromptResult, RpcError, Session, Update},
    anthropic::{
        self, Catalog, Content, Event, Failure, MessageMeta, Piece, PromptPlan, Request,
        TextChunks, TextKind, TokenUsage,
    },
    cloak::{self, lock, Cloak},
    config::{atomic_write, random_hex, AnyError, Config, RuntimeFiles},
};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    env, fs, io,
    net::Ipv4Addr,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering},
        Arc, Mutex, OnceLock, Weak,
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    process::Command,
    sync::{mpsc, oneshot, watch},
    time::{self, Instant as Deadline},
};

const TOOL_BATCH_WINDOW: Duration = Duration::from_millis(30);
const TURN_LIMIT: Duration = Duration::from_secs(30 * 60);
const MAX_BUFFER: usize = 16 * 1024 * 1024;
const MAX_TOOLS_PER_TURN: usize = 1024;

pub struct Pool {
    config: Config,
    runtime: RuntimeFiles,
    cloak: Cloak,
    created: Instant,
    port: u16,
    workers: Mutex<HashMap<String, Arc<Worker>>>,
    routes: Mutex<HashMap<String, Weak<Worker>>>,
    parked: Arc<Mutex<HashMap<String, Weak<Turn>>>>,
    opening: tokio::sync::Mutex<()>,
    models: Mutex<Vec<Model>>,
    version: Mutex<Option<String>>,
    store: Arc<SessionStore>,
    sessions: AtomicU64,
    stop: watch::Sender<bool>,
}

impl Pool {
    pub async fn new(config: Config) -> Result<Arc<Self>, AnyError> {
        let runtime = RuntimeFiles::new(&config)?;
        let cloak = Cloak::new(config.cloak.clone())?;
        let store = Arc::new(SessionStore::new(config.state.join("sessions.json")));
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let port = listener.local_addr()?.port();
        let (stop, _) = watch::channel(false);
        let pool = Arc::new(Self {
            config,
            runtime,
            cloak,
            created: Instant::now(),
            port,
            workers: Mutex::default(),
            routes: Mutex::default(),
            parked: Arc::default(),
            opening: tokio::sync::Mutex::new(()),
            models: Mutex::default(),
            version: Mutex::default(),
            store,
            sessions: AtomicU64::new(0),
            stop,
        });
        tokio::spawn(accept_control(
            Arc::downgrade(&pool),
            listener,
            pool.stop.subscribe(),
        ));
        tokio::spawn(maintenance(Arc::downgrade(&pool), pool.stop.subscribe()));
        let weak = Arc::downgrade(&pool);
        let agy = pool.config.agy.clone();
        tokio::spawn(async move {
            let mut command = Command::new(agy);
            command
                .arg("--version")
                .env("AGY_CLI_DISABLE_AUTO_UPDATE", "true")
                .kill_on_drop(true)
                .stdin(Stdio::null())
                .stderr(Stdio::null());
            if let Ok(Ok(output)) = time::timeout(Duration::from_secs(3), command.output()).await {
                if output.status.success() {
                    if let Some(pool) = weak.upgrade() {
                        let version = String::from_utf8_lossy(&output.stdout);
                        *lock(&pool.version) = version
                            .lines()
                            .next()
                            .map(|line| line.trim().chars().take(200).collect());
                    }
                }
            }
        });
        Ok(pool)
    }

    pub async fn prewarm(&self) -> Result<(), Failure> {
        self.acquire(Catalog::empty()).await.map(drop)
    }

    pub async fn models(&self, refresh: bool) -> Result<Vec<Model>, Failure> {
        let cached = lock(&self.models).clone();
        if refresh || cached.is_empty() {
            if let Some(lease) = self.any_worker() {
                if refresh {
                    let session = lease.worker.acp.new_session(&lease.worker.cwd).await?;
                    self.cache_models(&session.models);
                }
            } else {
                self.prewarm().await?;
            }
        }
        Ok(lock(&self.models).clone())
    }

    fn cache_models(&self, models: &Models) {
        if !models.available_models.is_empty() {
            *lock(&self.models) = models.available_models.clone();
        }
    }

    fn any_worker(&self) -> Option<Lease> {
        lock(&self.workers)
            .values()
            .find(|worker| worker.acp.alive())
            .map(Lease::new)
    }

    fn existing(&self, key: &str) -> Option<Lease> {
        lock(&self.workers)
            .get(key)
            .filter(|worker| worker.acp.alive())
            .map(Lease::new)
    }

    async fn acquire(&self, catalog: Catalog) -> Result<Lease, Failure> {
        if *self.stop.borrow() {
            return Err(Failure::overloaded("gateway is shutting down"));
        }
        if let Some(lease) = self.existing(&catalog.key) {
            return Ok(lease);
        }
        let _opening = self.opening.lock().await;
        if *self.stop.borrow() {
            return Err(Failure::overloaded("gateway is shutting down"));
        }
        if let Some(lease) = self.existing(&catalog.key) {
            return Ok(lease);
        }
        let evicted = {
            let mut workers = lock(&self.workers);
            let candidate = if workers.contains_key(&catalog.key) {
                Some(catalog.key.clone())
            } else if workers.len() >= self.config.max_procs {
                workers
                    .iter()
                    .filter(|(_, worker)| !worker.acp.alive() || worker.evictable())
                    .min_by_key(|(_, worker)| (worker.acp.alive(), *lock(&worker.last_used)))
                    .map(|(key, _)| key.clone())
            } else {
                None
            };
            if workers.len() >= self.config.max_procs && candidate.is_none() {
                return Err(Failure::overloaded(
                    "all ACP workers are busy with attached turns",
                ));
            }
            candidate.and_then(|key| workers.remove(&key))
        };
        if let Some(worker) = evicted {
            self.retire(worker).await;
        }
        let mut stop = self.stop.subscribe();
        if *stop.borrow_and_update() {
            return Err(Failure::overloaded("gateway is shutting down"));
        }
        let worker = Arc::new(
            Worker::spawn(&self.config, &self.runtime, self.port, catalog)
                .map_err(|error| Failure::api(format!("cannot start ACP worker: {error}")))?,
        );
        lock(&self.routes).insert(worker.id.clone(), Arc::downgrade(&worker));
        let bootstrap = tokio::select! {
            biased;
            _ = stop.changed() => Err(Failure::overloaded("gateway is shutting down")),
            result = async {
                worker.acp.initialize().await?;
                worker.acp.new_session(&worker.cwd).await.map_err(Failure::from)
            } => result,
        };
        match bootstrap {
            Ok(session) => {
                self.cache_models(&session.models);
                let offset = log_length(&worker.log);
                let lease = Lease::new(&worker);
                lock(&self.workers).insert(worker.catalog.key.clone(), worker.clone());
                tokio::spawn(tail_log(
                    Arc::downgrade(&worker),
                    worker.log.clone(),
                    offset,
                    worker.stop.subscribe(),
                ));
                Ok(lease)
            }
            Err(error) => {
                self.retire(worker.clone()).await;
                let stderr_tail = worker.acp.stderr_tail().await;
                tracing::warn!(message = %error.message, stderr_tail = ?stderr_tail, "ACP worker startup failed");
                Err(error)
            }
        }
    }

    async fn retire(&self, worker: Arc<Worker>) {
        lock(&self.routes).remove(&worker.id);
        worker.stop.send_replace(true);
        worker.acp.shutdown().await;
    }

    pub async fn shutdown(&self) {
        self.stop.send_replace(true);
        let _opening = self.opening.lock().await;
        let workers = std::mem::take(&mut *lock(&self.workers));
        for worker in workers.into_values() {
            self.retire(worker).await;
        }
    }

    pub async fn health(&self) -> Value {
        let (pids, warm, active, parked) = {
            let workers = lock(&self.workers);
            let warm = workers
                .get("stateless")
                .is_some_and(|worker| worker.acp.alive());
            let mut pids = Vec::new();
            let mut active = 0;
            let mut parked = 0;
            for worker in workers.values().filter(|worker| worker.acp.alive()) {
                pids.extend(worker.acp.pid());
                for turn in lock(&worker.turns).values().filter_map(Weak::upgrade) {
                    if turn.attached.load(Ordering::Acquire) {
                        active += 1;
                    } else {
                        parked += 1;
                    }
                }
            }
            (pids, warm, active, parked)
        };
        let rss = rss(&pids).await;
        json!({
            "status":"ok","uptime_secs":self.created.elapsed().as_secs(),"active_workers":pids.len(),
            "active_turns":active,"total_sessions":self.sessions.load(Ordering::Relaxed),
            "persisted_sessions":self.store.count(),"parked_turns":parked,"warm":warm,
            "agy_binary":self.config.agy,"agy_version":&*lock(&self.version),
            "rss_bytes":rss,"process_count":pids.len()
        })
    }

    pub async fn begin(&self, request: Request, effort: Option<&str>) -> Result<Segment, Failure> {
        let catalog = request.catalog()?;
        let results = request.results()?;
        let effort = effort.or_else(|| request.effort()).map(str::to_owned);
        if let Some(turn) = self.parked_turn(&results)? {
            let _lease = {
                let workers = lock(&self.workers);
                let worker = turn
                    .worker
                    .upgrade()
                    .ok_or_else(|| Failure::overloaded("parked ACP worker was evicted"))?;
                if workers
                    .get(&worker.catalog.key)
                    .is_none_or(|registered| !Arc::ptr_eq(registered, &worker))
                {
                    return Err(Failure::overloaded("parked ACP worker was evicted"));
                }
                Lease::new(&worker)
            };
            let model =
                anthropic::resolve_model(&request.model, effort.as_deref(), &lock(&self.models))?;
            let (active, segment) = Segment::new(&request)?;
            let (ack, attached) = oneshot::channel();
            turn.commands
                .send(TurnCommand::Attach {
                    request,
                    catalog,
                    model,
                    results,
                    active,
                    ack,
                })
                .map_err(|_| Failure::api("parked ACP turn is no longer available"))?;
            attached
                .await
                .map_err(|_| Failure::api("parked ACP turn closed"))??;
            return Ok(segment);
        }

        let lease = self.acquire(catalog).await?;
        let worker = &lease.worker;
        let model =
            anthropic::resolve_model(&request.model, effort.as_deref(), &lock(&self.models))?;
        let prefix = request.messages.len() - 1;
        let saved = self
            .store
            .lookup(&request, prefix, &worker.catalog.key, &model);
        let mut reuse = false;
        let mut current_model = String::new();
        let mut claim = None;
        if let Some(saved) = saved {
            if let Some(reserved) = Claim::new(worker, &saved.session).filter(|_| {
                self.store
                    .lookup(&request, prefix, &worker.catalog.key, &model)
                    .as_ref()
                    == Some(&saved)
            }) {
                if worker.id == saved.worker_id {
                    current_model = saved.model;
                    reuse = true;
                } else {
                    match worker.acp.resume(&saved.session, &worker.cwd).await {
                        Ok(response) => {
                            let models: Models = serde_json::from_value(response["models"].clone())
                                .unwrap_or_default();
                            self.cache_models(&models);
                            current_model = models.current_model_id;
                            self.sessions.fetch_add(1, Ordering::Relaxed);
                            reuse = true;
                        }
                        Err(_) => self.store.forget(&worker.catalog.key, &saved.session),
                    }
                }
                if reuse {
                    claim = Some(reserved);
                }
            }
        }
        let claim = if let Some(claim) = claim {
            claim
        } else {
            let Session { session_id, models } = worker.acp.new_session(&worker.cwd).await?;
            self.cache_models(&models);
            current_model = models.current_model_id;
            let claim = Claim::new(worker, &session_id)
                .ok_or_else(|| Failure::api("ACP returned an already active sessionId"))?;
            self.sessions.fetch_add(1, Ordering::Relaxed);
            claim
        };
        if reuse {
            self.store.forget(&worker.catalog.key, &claim.session);
        }
        if current_model != model {
            worker.acp.set_model(&claim.session, &model).await?;
        }
        let (active, segment) = Segment::new(&request)?;
        let plan = request.render(
            &self.cloak.current(),
            &worker.acp.slash_commands(),
            reuse,
            self.config.prompt_bytes,
        );
        let thinking = request.show_thinking(self.config.thinking);
        let (commands, receiver) = mpsc::unbounded_channel();
        let turn = Arc::new(Turn {
            commands,
            worker: Arc::downgrade(worker),
            attached: AtomicBool::new(true),
            log_start: AtomicU64::new(u64::MAX),
        });
        worker.set_turn_catalog(&claim.session, None);
        lock(&worker.turns).insert(claim.session.clone(), Arc::downgrade(&turn));
        let running = Running {
            claim,
            turn,
            receiver,
            request,
            model,
            thinking,
            allow_thinking: self.config.thinking,
            active: Some(active),
            parked: None,
            parked_index: self.parked.clone(),
            store: self.store.clone(),
            slots: HashMap::new(),
            next_tool: 0,
            batch: Vec::new(),
            batch_due: None,
            buffered: Vec::new(),
            buffered_bytes: 0,
            chunks: TextChunks::default(),
            park_ttl: self
                .config
                .idle
                .max(self.config.call_deadline.saturating_mul(3))
                .min(TURN_LIMIT),
        };
        tokio::spawn(running.run(plan));
        Ok(segment)
    }

    fn parked_turn(&self, results: &BTreeMap<String, Value>) -> Result<Option<Arc<Turn>>, Failure> {
        let mut index = lock(&self.parked);
        let mut target = None;
        for id in results.keys() {
            match index.get(id).and_then(Weak::upgrade) {
                Some(turn) => {
                    if target
                        .as_ref()
                        .is_some_and(|previous| !Arc::ptr_eq(previous, &turn))
                    {
                        return Err(Failure::invalid(
                            "tool results refer to different parked turns",
                        ));
                    }
                    target = Some(turn);
                }
                None => {
                    index.remove(id);
                }
            }
        }
        Ok(target)
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.stop.send_replace(true);
        for worker in lock(&self.routes).values().filter_map(Weak::upgrade) {
            worker.stop.send_replace(true);
            worker.acp.stop_now();
        }
    }
}

async fn rss(children: &[u32]) -> Option<u64> {
    let pids: Vec<_> = std::iter::once(std::process::id())
        .chain(children.iter().copied())
        .map(|pid| pid.to_string())
        .collect();
    let mut command = Command::new("ps");
    command
        .args(["-o", "rss=", "-p", &pids.join(",")])
        .kill_on_drop(true)
        .stderr(Stdio::null());
    let output = time::timeout(Duration::from_millis(500), command.output())
        .await
        .ok()?
        .ok()?;
    let memory: u64 = String::from_utf8_lossy(&output.stdout)
        .split_whitespace()
        .filter_map(|value| value.parse::<u64>().ok())
        .sum();
    (memory > 0).then_some(memory.saturating_mul(1024))
}

async fn maintenance(weak: Weak<Pool>, mut stop: watch::Receiver<bool>) {
    let mut clock = time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            _ = clock.tick() => {}
        }
        let Some(pool) = weak.upgrade() else { break };
        let Ok(_opening) = pool.opening.try_lock() else {
            continue;
        };
        let retired = {
            let mut workers = lock(&pool.workers);
            let expired: Vec<_> = workers
                .iter()
                .filter(|(key, worker)| {
                    !worker.acp.alive()
                        || (!(pool.config.prewarm && key.as_str() == "stateless")
                            && worker.opening.load(Ordering::Acquire) == 0
                            && lock(&worker.claimed).is_empty()
                            && lock(&worker.last_used).elapsed() >= pool.config.idle)
                })
                .map(|(key, _)| key.clone())
                .collect();
            expired
                .into_iter()
                .filter_map(|key| workers.remove(&key))
                .collect::<Vec<_>>()
        };
        for worker in retired {
            pool.retire(worker).await;
        }
        lock(&pool.routes).retain(|_, worker| worker.strong_count() > 0);
    }
}

struct Worker {
    id: String,
    cwd: PathBuf,
    log: PathBuf,
    catalog: Catalog,
    tools: Mutex<Vec<Value>>,
    tools_version: watch::Sender<u64>,
    turn_catalogs: Mutex<BTreeMap<String, Option<Vec<Value>>>>,
    acp: Acp,
    claimed: Mutex<HashSet<String>>,
    turns: Mutex<HashMap<String, Weak<Turn>>>,
    opening: AtomicUsize,
    last_used: Mutex<Instant>,
    stop: watch::Sender<bool>,
}

impl Worker {
    fn spawn(
        config: &Config,
        runtime: &RuntimeFiles,
        port: u16,
        catalog: Catalog,
    ) -> Result<Self, AnyError> {
        let id = random_hex()?;
        let cwd = config.state.join("workspaces").join(&catalog.key);
        prepare_workspace(&cwd)?;
        let log = runtime.root.join(format!("{id}.log"));
        let inherited = env::var_os("PATH").unwrap_or_default();
        let path = env::join_paths(
            std::iter::once(runtime.shim.clone()).chain(env::split_paths(&inherited)),
        )?;
        let mut command = Command::new(&config.agy);
        command
            .arg("acp")
            .arg("--log-file")
            .arg(&log)
            .arg("--ide-mcp-port")
            .arg(port.to_string())
            .args([
                "--disable-telemetry",
                "--include-default-customizations=false",
            ])
            .current_dir(&cwd)
            .env("PATH", path)
            .env("AGY_GW_CONTROL_PORT", port.to_string())
            .env("AGY_GW_TOKEN", &id)
            .env("AGY_CLI_DISABLE_AUTO_UPDATE", "true");
        if let Some(gemini) = &runtime.gemini {
            command.arg("--gemini-dir").arg(gemini);
        }
        let acp = Acp::spawn(&mut command)?;
        let (stop, _) = watch::channel(false);
        let (tools_version, _) = watch::channel(0);
        Ok(Self {
            id,
            cwd,
            log,
            tools: Mutex::new(catalog.tools.clone()),
            catalog,
            tools_version,
            turn_catalogs: Mutex::default(),
            acp,
            claimed: Mutex::default(),
            turns: Mutex::default(),
            opening: AtomicUsize::new(0),
            last_used: Mutex::new(Instant::now()),
            stop,
        })
    }

    fn set_turn_catalog(&self, session: &str, catalog: Option<Catalog>) {
        let mut catalogs = lock(&self.turn_catalogs);
        let tools = catalog.filter(|catalog| catalog.key != self.catalog.key);
        catalogs.insert(session.to_owned(), tools.map(|catalog| catalog.tools));
        self.refresh_tools(&catalogs);
    }

    fn remove_turn_catalog(&self, session: &str) {
        let mut catalogs = lock(&self.turn_catalogs);
        if catalogs.remove(session).is_some() {
            self.refresh_tools(&catalogs);
        }
    }

    fn refresh_tools(&self, catalogs: &BTreeMap<String, Option<Vec<Value>>>) {
        let mut union = BTreeMap::new();
        let mut include_base = catalogs.is_empty();
        for tools in catalogs.values() {
            if let Some(tools) = tools {
                for tool in tools {
                    if let Some(name) = tool["name"].as_str() {
                        union.entry(name).or_insert(tool);
                    }
                }
            } else {
                include_base = true;
            }
        }
        if include_base {
            for tool in &self.catalog.tools {
                if let Some(name) = tool["name"].as_str() {
                    union.insert(name, tool);
                }
            }
        }
        let mut tools = lock(&self.tools);
        if !tools.iter().eq(union.values().copied()) {
            *tools = union.into_values().cloned().collect();
            self.tools_version
                .send_modify(|version| *version = version.wrapping_add(1));
        }
    }

    fn has_tool(&self, session: &str, name: &str) -> bool {
        lock(&self.turn_catalogs).get(session).is_some_and(|tools| {
            tools
                .as_ref()
                .unwrap_or(&self.catalog.tools)
                .iter()
                .any(|tool| tool["name"] == name)
        })
    }

    fn evictable(&self) -> bool {
        self.opening.load(Ordering::Acquire) == 0
            && !lock(&self.turns)
                .values()
                .filter_map(Weak::upgrade)
                .any(|turn| turn.attached.load(Ordering::Acquire))
    }

    fn turn(&self, session: Option<&str>) -> Option<Arc<Turn>> {
        let turns = lock(&self.turns);
        if let Some(session) = session {
            return turns.get(session).and_then(Weak::upgrade);
        }
        let mut candidates = turns.values().filter_map(Weak::upgrade);
        let only = candidates.next()?;
        candidates.next().is_none().then_some(only)
    }

    fn touch(&self) {
        *lock(&self.last_used) = Instant::now();
    }
}

fn prepare_workspace(cwd: &Path) -> Result<(), AnyError> {
    use std::os::unix::ffi::OsStrExt;
    let agents = cwd.join(".agents");
    fs::create_dir_all(&agents)?;
    atomic_write(&cwd.join("AGENTS.md"), b"Act as a helpful assistant. Use only the tools provided by the client. Never call built-in workspace tools.\n")?;
    let excluded = [
        "agy-customizations",
        "antigravity-guide",
        "antigravity_guide",
        "automation",
        "conversations",
        "generative_ui",
        "mcp-app-development",
        "migrate-agent-settings",
        "migrate-workflows",
        "native_swarm",
        "permissioned-github",
        "plugin",
        "run-workflow",
        "swarm",
        "swarm_monitor",
        "swarm_narrator",
        "swarm_pane",
        "ui-plugin-navigation",
    ];
    atomic_write(
        &agents.join("skills.json"),
        &serde_json::to_vec(&json!({"exclude":excluded}))?,
    )?;
    let executable = env::current_exe()?;
    let executable = std::str::from_utf8(executable.as_os_str().as_bytes())?.replace('\'', "'\\''");
    let hooks = json!({"agy-gw-gate":{"PreToolUse":[{"matcher":"*","hooks":[{
        "type":"command","command":format!("'{executable}' gate 'mcp_ide-tools_*'"),"timeout":10
    }]}]}});
    atomic_write(&agents.join("hooks.json"), &serde_json::to_vec(&hooks)?)?;
    Ok(())
}

struct Lease {
    worker: Arc<Worker>,
}

impl Lease {
    fn new(worker: &Arc<Worker>) -> Self {
        worker.opening.fetch_add(1, Ordering::AcqRel);
        worker.touch();
        Self {
            worker: worker.clone(),
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.worker.touch();
        self.worker.opening.fetch_sub(1, Ordering::AcqRel);
    }
}

struct Claim {
    worker: Arc<Worker>,
    session: String,
}

impl Claim {
    fn new(worker: &Arc<Worker>, session: &str) -> Option<Self> {
        lock(&worker.claimed)
            .insert(session.to_owned())
            .then(|| Self {
                worker: worker.clone(),
                session: session.to_owned(),
            })
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        lock(&self.worker.turns).remove(&self.session);
        self.worker.remove_turn_catalog(&self.session);
        self.worker.touch();
        lock(&self.worker.claimed).remove(&self.session);
    }
}

#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
struct Saved {
    worker_id: String,
    bucket: String,
    session: String,
    model: String,
    expected_messages_len: usize,
}

struct SessionStore {
    path: PathBuf,
    entries: Mutex<BTreeMap<String, Saved>>,
}

impl SessionStore {
    fn new(path: PathBuf) -> Self {
        let entries = fs::read(&path)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default();
        Self {
            path,
            entries: Mutex::new(entries),
        }
    }

    fn count(&self) -> usize {
        lock(&self.entries)
            .values()
            .map(|saved| (&saved.bucket, &saved.session))
            .collect::<HashSet<_>>()
            .len()
    }

    fn lookup(&self, request: &Request, length: usize, bucket: &str, model: &str) -> Option<Saved> {
        if length == 0 {
            return None;
        }
        let exact = request.key(length, bucket, Some(model), None);
        let any = request.key(length, bucket, None, None);
        let entries = lock(&self.entries);
        entries
            .get(&exact)
            .or_else(|| entries.get(&any))
            .filter(|saved| saved.bucket == bucket && saved.expected_messages_len == length)
            .cloned()
    }

    fn forget(&self, bucket: &str, session: &str) {
        let mut entries = lock(&self.entries);
        let before = entries.len();
        entries.retain(|_, saved| saved.bucket != bucket || saved.session != session);
        if entries.len() != before {
            self.persist(&entries);
        }
    }

    fn save(&self, request: &Request, claim: &Claim, model: &str, assistant: &[Value]) {
        let bucket = &claim.worker.catalog.key;
        let length = request.messages.len();
        let saved = Saved {
            worker_id: claim.worker.id.clone(),
            bucket: bucket.clone(),
            session: claim.session.clone(),
            model: model.to_owned(),
            expected_messages_len: length + 1,
        };
        let exact = request.key(length, bucket, Some(model), Some(assistant));
        let any = request.key(length, bucket, None, Some(assistant));
        let mut entries = lock(&self.entries);
        entries.insert(exact, saved.clone());
        entries.insert(any, saved);
        self.persist(&entries);
    }

    fn persist(&self, entries: &BTreeMap<String, Saved>) {
        let result = serde_json::to_vec(entries)
            .map_err(io::Error::other)
            .and_then(|bytes| atomic_write(&self.path, &bytes));
        if let Err(error) = result {
            tracing::warn!(%error, "failed to persist ACP session IDs");
        }
    }
}

pub struct Segment {
    pub meta: MessageMeta,
    pub events: mpsc::UnboundedReceiver<Event>,
}

struct Active {
    input_tokens: u64,
    events: mpsc::UnboundedSender<Event>,
    content: Content,
    bytes: usize,
}

impl Segment {
    fn new(request: &Request) -> Result<(Active, Self), Failure> {
        let id = format!(
            "msg_{}",
            random_hex().map_err(|_| Failure::api("cannot generate message ID"))?
        );
        let input_tokens = request.input_tokens();
        let (send, events) = mpsc::unbounded_channel();
        Ok((
            Active {
                input_tokens,
                events: send,
                content: Content::default(),
                bytes: 0,
            },
            Self {
                meta: MessageMeta {
                    id,
                    model: request.model.clone(),
                    input_tokens,
                },
                events,
            },
        ))
    }
}

struct Turn {
    commands: mpsc::UnboundedSender<TurnCommand>,
    worker: Weak<Worker>,
    attached: AtomicBool,
    log_start: AtomicU64,
}

enum TurnCommand {
    Tool {
        name: String,
        arguments: Value,
        attempt: ToolAttempt,
    },
    Delivered(String),
    Attach {
        request: Request,
        catalog: Catalog,
        model: String,
        results: BTreeMap<String, Value>,
        active: Active,
        ack: oneshot::Sender<Result<(), Failure>>,
    },
    Abort(Failure),
}

struct Parked {
    ids: BTreeSet<String>,
    lineage: String,
    expires: Deadline,
}

struct ToolSlot {
    order: usize,
    signature: String,
    piece: Piece,
    attempt: ToolAttempt,
    result: Option<Value>,
}

const CALL_WAITING: u8 = 0;
const CALL_KEEPALIVE: u8 = 1;
const CALL_ABANDONED: u8 = 2;
const CALL_DELIVERED: u8 = 3;

struct ControlAttempt(Arc<AtomicU8>);

impl Drop for ControlAttempt {
    fn drop(&mut self) {
        let _ = self.0.compare_exchange(
            CALL_WAITING,
            CALL_ABANDONED,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

struct ToolReply {
    id: Option<String>,
    value: Value,
}

struct ToolAttempt {
    state: Arc<AtomicU8>,
    sender: Option<oneshot::Sender<ToolReply>>,
}

impl ToolAttempt {
    fn reject(self, message: &str) {
        if let Some(sender) = self.sender {
            let _ = sender.send(ToolReply {
                id: None,
                value: tool_error(message),
            });
        }
    }
}

impl ToolSlot {
    fn retryable(&self) -> bool {
        match self.attempt.state.load(Ordering::Acquire) {
            CALL_KEEPALIVE => true,
            CALL_ABANDONED => self.result.is_some(),
            _ => false,
        }
    }

    fn deliver(&mut self, id: &str, value: Value) {
        self.result = Some(value);
        self.deliver_retained(id);
    }

    fn deliver_retained(&mut self, id: &str) {
        if let Some(value) = &self.result {
            if let Some(sender) = self.attempt.sender.take() {
                let _ = sender.send(ToolReply {
                    id: Some(id.to_owned()),
                    value: value.clone(),
                });
            }
        }
    }
}

struct Running {
    claim: Claim,
    turn: Arc<Turn>,
    receiver: mpsc::UnboundedReceiver<TurnCommand>,
    request: Request,
    model: String,
    thinking: bool,
    allow_thinking: bool,
    active: Option<Active>,
    parked: Option<Parked>,
    parked_index: Arc<Mutex<HashMap<String, Weak<Turn>>>>,
    store: Arc<SessionStore>,
    slots: HashMap<String, ToolSlot>,
    next_tool: usize,
    batch: Vec<String>,
    batch_due: Option<Deadline>,
    buffered: Vec<Piece>,
    buffered_bytes: usize,
    chunks: TextChunks,
    park_ttl: Duration,
}

impl Running {
    async fn run(mut self, plan: PromptPlan) {
        let worker = self.claim.worker.clone();
        let session = self.claim.session.clone();
        let mut worker_stop = worker.stop.subscribe();
        let result = match worker.acp.subscribe(&session) {
            Ok(mut updates) => {
                self.drive(
                    &worker,
                    &session,
                    &mut updates.receiver,
                    &mut worker_stop,
                    plan,
                )
                .await
            }
            Err(error) => Err(error.into()),
        };

        if result.is_err() {
            worker.acp.cancel(&session);
        }
        if self.parked.is_some() && !*worker_stop.borrow() {
            self.wait_for_continuation(&mut worker_stop).await;
        }
        match result {
            Ok(result) if self.active.is_some() => {
                if let Some(piece) = self.chunks.flush() {
                    if self.emit(piece).is_err() {
                        return;
                    }
                }
                if let Some(active) = self.active.take() {
                    let blocks = active.content.blocks();
                    if !blocks.is_empty() {
                        self.store
                            .save(&self.request, &self.claim, &self.model, &blocks);
                    }
                    let usage = result.usage.map_or_else(
                        || TokenUsage::estimate(active.input_tokens, active.content.tokens()),
                        Into::into,
                    );
                    let _ = active.events.send(Event::Finish(
                        anthropic::stop_reason(&result.stop_reason),
                        usage,
                    ));
                }
            }
            Err(error) => {
                if let Some(active) = self.active.take() {
                    let _ = active.events.send(Event::Fail(error));
                }
            }
            _ => {}
        }
    }

    async fn drive(
        &mut self,
        worker: &Worker,
        session: &str,
        updates: &mut mpsc::UnboundedReceiver<Update>,
        stop: &mut watch::Receiver<bool>,
        plan: PromptPlan,
    ) -> Result<PromptResult, Failure> {
        if *stop.borrow_and_update() {
            return Err(Failure::api("ACP worker was retired"));
        }
        self.turn
            .log_start
            .store(log_length(&worker.log), Ordering::Release);
        let expires = Deadline::now() + TURN_LIMIT;
        for seed in plan.seeds {
            self.seed(worker, session, updates, stop, seed, expires)
                .await?;
        }
        let prompt = worker.acp.prompt(session, plan.latest);
        tokio::pin!(prompt);
        loop {
            let batch = self.batch_due;
            let parked_until = self.parked.as_ref().map(|parked| parked.expires);
            let events = self.active.as_ref().map(|active| active.events.clone());
            tokio::select! {
                biased;
                _ = stop.changed() => return Err(Failure::api("ACP worker was retired")),
                _ = wait_until(parked_until) => return Err(Failure::api("parked ACP turn expired")),
                _ = time::sleep_until(expires) => return Err(Failure::api("ACP turn timed out")),
                _ = disconnected(events) => return Err(Failure::api("HTTP client disconnected")),
                _ = wait_until(batch) => self.flush_tools()?,
                command = self.receiver.recv() => match command {
                    Some(TurnCommand::Abort(error)) => return Err(error),
                    Some(TurnCommand::Tool { name, arguments, attempt }) => self.tool(name, arguments, attempt)?,
                    Some(TurnCommand::Delivered(id)) => { self.slots.remove(&id); }
                    Some(TurnCommand::Attach { request, catalog, model, results, active, ack }) => {
                        let outcome = self.attach(request, catalog, &model, results, active);
                        let _ = ack.send(outcome);
                    }
                    None => return Err(Failure::api("turn control channel closed")),
                },
                result = &mut prompt => {
                    while let Ok(update) = updates.try_recv() {
                        self.update(update)?;
                    }
                    return result.map_err(Failure::from);
                }
                update = updates.recv() => match update {
                    Some(update) => self.update(update)?,
                    None => return Err(worker.acp.closed_error().await.into()),
                },
            }
        }
    }

    async fn seed(
        &mut self,
        worker: &Worker,
        session: &str,
        updates: &mut mpsc::UnboundedReceiver<Update>,
        stop: &mut watch::Receiver<bool>,
        seed: Vec<Value>,
        expires: Deadline,
    ) -> Result<(), Failure> {
        let prompt = worker.acp.prompt(session, seed);
        tokio::pin!(prompt);
        let mut cancelled = None;
        loop {
            let events = self.active.as_ref().map(|active| active.events.clone());
            tokio::select! {
                biased;
                _ = stop.changed() => return Err(Failure::api("ACP worker was retired")),
                _ = time::sleep_until(expires) => return Err(Failure::api("ACP turn timed out")),
                _ = wait_until(cancelled) => return Err(Failure::api("ACP did not acknowledge history seed cancellation")),
                _ = disconnected(events) => return Err(Failure::api("HTTP client disconnected")),
                command = self.receiver.recv() => match command {
                    Some(TurnCommand::Abort(error)) => return Err(error),
                    Some(TurnCommand::Tool { attempt, .. }) => {
                        attempt.reject("Tool execution is disabled while loading history");
                        cancel_seed(worker, session, &mut cancelled);
                    }
                    Some(TurnCommand::Delivered(_)) => {}
                    Some(TurnCommand::Attach { ack, .. }) => {
                        let _ = ack.send(Err(Failure::invalid("no tool batch is parked")));
                    }
                    None => return Err(Failure::api("turn control channel closed")),
                },
                update = updates.recv() => {
                    if update.is_none() {
                        return Err(worker.acp.closed_error().await.into());
                    }
                    cancel_seed(worker, session, &mut cancelled);
                }
                result = &mut prompt => {
                    return match result {
                        Ok(_) => Ok(()),
                        Err(RpcError::Remote(error)) if cancelled.is_some()
                            && (error["code"].as_i64() == Some(-32800)
                            || error["message"].as_str().is_some_and(|message| message.to_ascii_lowercase().contains("cancel"))) => Ok(()),
                        Err(error) => Err(error.into()),
                    };
                }
            }
        }
    }

    fn update(&mut self, update: Update) -> Result<(), Failure> {
        let (kind, text) = match update {
            Update::Thinking(text) if self.thinking => (TextKind::Thinking, text),
            Update::Text(text) => (TextKind::Text, text),
            _ => return Ok(()),
        };
        // agy also writes an upstream quota/capacity failure into the reply
        // as a "⚠ …" notice; its log line can't always be tied to this turn
        // Its "resets in 97h" is not reliable (the same account answered right
        // after one), so the hint is capped: a long Retry-After makes clients
        // such as Magpie bench the whole provider for that long.
        if kind == TextKind::Text && quota_notice(&text) {
            let retry = retry_seconds(&text.to_ascii_lowercase()).map(|seconds| seconds.min(60));
            return Err(Failure::rate(retry.or(Some(60))));
        }
        // and an account Google has disabled answers every prompt with a notice
        if kind == TextKind::Text && account_disabled_notice(&text) {
            let notice: String = text.trim().trim_start_matches('⚠').trim().chars().take(400).collect();
            return Err(Failure::new(403, "permission_error", format!("agy account disabled: {notice}")));
        }
        for piece in self.chunks.push(kind, &text) {
            self.emit(piece)?;
        }
        Ok(())
    }

    fn emit(&mut self, piece: Piece) -> Result<(), Failure> {
        let bytes = match &piece {
            Piece::Text(_, text) => text.len(),
            Piece::Tool { input, .. } => input.to_string().len(),
        };
        if let Some(active) = self.active.as_mut() {
            active.bytes += bytes;
            if active.bytes > MAX_BUFFER {
                return Err(Failure::api("ACP response exceeded gateway's output limit"));
            }
            active.content.push(piece.clone());
            active
                .events
                .send(Event::Piece(piece))
                .map_err(|_| Failure::api("HTTP client disconnected"))
        } else {
            self.buffered_bytes += bytes;
            if self.buffered_bytes > MAX_BUFFER {
                return Err(Failure::api(
                    "buffered ACP response exceeded gateway's output limit",
                ));
            }
            self.buffered.push(piece);
            Ok(())
        }
    }

    fn tool(
        &mut self,
        name: String,
        arguments: Value,
        attempt: ToolAttempt,
    ) -> Result<(), Failure> {
        if attempt
            .sender
            .as_ref()
            .is_none_or(oneshot::Sender::is_closed)
        {
            return Ok(());
        }
        let input = cloak::restore_arguments(arguments);
        let signature = crate::config::fingerprint(json!([name, input]).to_string().as_bytes());
        if let Some((id, slot)) = self
            .slots
            .iter_mut()
            .filter(|(_, slot)| slot.signature == signature && slot.retryable())
            .min_by_key(|(_, slot)| slot.order)
        {
            slot.attempt = attempt;
            slot.deliver_retained(id);
            return Ok(());
        }
        if !self.claim.worker.has_tool(&self.claim.session, &name) {
            attempt.reject("Tool is not registered for this ACP turn");
            return Ok(());
        }
        self.slots
            .retain(|_, slot| slot.attempt.state.load(Ordering::Acquire) != CALL_DELIVERED);
        if self.slots.len() >= MAX_TOOLS_PER_TURN {
            attempt.reject("Too many pending tools");
            return Ok(());
        }
        let id = format!(
            "toolu_{}",
            random_hex().map_err(|_| Failure::api("cannot generate tool ID"))?
        );
        self.next_tool += 1;
        self.slots.insert(
            id.clone(),
            ToolSlot {
                order: self.next_tool,
                signature,
                piece: Piece::Tool {
                    id: id.clone(),
                    name,
                    input,
                },
                attempt,
                result: None,
            },
        );
        self.batch.push(id);
        if self.active.is_some() && self.batch_due.is_none() {
            self.batch_due = Some(Deadline::now() + TOOL_BATCH_WINDOW);
        }
        Ok(())
    }

    fn flush_tools(&mut self) -> Result<(), Failure> {
        self.batch_due = None;
        if self.active.is_none() || self.batch.is_empty() {
            return Ok(());
        }
        if let Some(piece) = self.chunks.flush() {
            self.emit(piece)?;
        }
        let mut ids = BTreeSet::new();
        for id in std::mem::take(&mut self.batch) {
            if let Some(slot) = self.slots.get(&id) {
                if slot.attempt.state.load(Ordering::Acquire) == CALL_ABANDONED {
                    self.slots.remove(&id);
                } else {
                    ids.insert(id);
                    self.emit(slot.piece.clone())?;
                }
            }
        }
        if ids.is_empty() {
            return Ok(());
        }
        if let Some(active) = self.active.take() {
            let lineage = self.request.key(
                self.request.messages.len(),
                &self.claim.worker.catalog.key,
                Some(&self.model),
                Some(&active.content.blocks()),
            );
            {
                let mut index = lock(&self.parked_index);
                for id in &ids {
                    index.insert(id.clone(), Arc::downgrade(&self.turn));
                }
            }
            self.parked = Some(Parked {
                ids,
                lineage,
                expires: Deadline::now() + self.park_ttl,
            });
            self.claim.worker.touch();
            self.turn.attached.store(false, Ordering::Release);
            let _ = active.events.send(Event::Finish(
                "tool_use",
                TokenUsage::estimate(active.input_tokens, active.content.tokens()),
            ));
        }
        Ok(())
    }

    fn attach(
        &mut self,
        request: Request,
        catalog: Catalog,
        model: &str,
        results: BTreeMap<String, Value>,
        active: Active,
    ) -> Result<(), Failure> {
        let parked = self
            .parked
            .as_ref()
            .ok_or_else(|| Failure::invalid("ACP turn is not parked"))?;
        if !parked.ids.iter().eq(results.keys()) {
            return Err(Failure::invalid(
                "send exactly one tool_result for each tool_use in the parked batch",
            ));
        }
        if request.key(
            request.messages.len() - 1,
            &self.claim.worker.catalog.key,
            Some(model),
            None,
        ) != parked.lineage
        {
            return Err(Failure::invalid(
                "tool results do not extend the parked conversation",
            ));
        }
        self.clear_parked();
        self.active = Some(active);
        self.request = request;
        self.thinking = self.request.show_thinking(self.allow_thinking);
        self.turn.attached.store(true, Ordering::Release);
        self.buffered_bytes = 0;
        for piece in std::mem::take(&mut self.buffered) {
            if !matches!(piece, Piece::Text(TextKind::Thinking, _)) || self.thinking {
                self.emit(piece)?;
            }
        }
        self.claim
            .worker
            .set_turn_catalog(&self.claim.session, Some(catalog));
        for (id, value) in results {
            if let Some(slot) = self.slots.get_mut(&id) {
                slot.deliver(&id, value);
            }
        }
        if !self.batch.is_empty() {
            self.batch_due = Some(Deadline::now() + TOOL_BATCH_WINDOW);
        }
        Ok(())
    }

    async fn wait_for_continuation(&mut self, stop: &mut watch::Receiver<bool>) {
        while let Some(parked) = &self.parked {
            tokio::select! {
                _ = stop.changed() => return,
                _ = time::sleep_until(parked.expires) => return,
                command = self.receiver.recv() => match command {
                    Some(TurnCommand::Attach { request, catalog, model, results, active, ack }) => {
                        let result = self.attach(request, catalog, &model, results, active);
                        let _ = ack.send(result);
                    }
                    Some(TurnCommand::Tool { attempt, .. }) => {
                        attempt.reject("ACP turn already finished");
                    }
                    Some(TurnCommand::Delivered(id)) => { self.slots.remove(&id); }
                    Some(TurnCommand::Abort(_)) => {}
                    None => return,
                }
            }
        }
    }

    fn clear_parked(&mut self) {
        if let Some(parked) = self.parked.take() {
            let mut index = lock(&self.parked_index);
            for id in &parked.ids {
                index.remove(id);
            }
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.clear_parked();
    }
}

fn cancel_seed(worker: &Worker, session: &str, cancelled: &mut Option<Deadline>) {
    if cancelled.is_none() {
        worker.acp.cancel(session);
        *cancelled = Some(Deadline::now() + Duration::from_secs(5));
    }
}

async fn wait_until(deadline: Option<Deadline>) {
    match deadline {
        Some(deadline) => time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

async fn disconnected(events: Option<mpsc::UnboundedSender<Event>>) {
    match events {
        Some(events) => events.closed().await,
        None => std::future::pending().await,
    }
}

async fn accept_control(pool: Weak<Pool>, listener: TcpListener, mut stop: watch::Receiver<bool>) {
    let limit = Arc::new(tokio::sync::Semaphore::new(2048));
    loop {
        tokio::select! {
            _ = stop.changed() => return,
            incoming = listener.accept() => match incoming {
                Ok((socket, _)) => {
                    if let Ok(permit) = limit.clone().try_acquire_owned() {
                        let pool = pool.clone();
                        tokio::spawn(async move {
                            let _permit = permit;
                            let _ = control(pool, socket).await;
                        });
                    }
                }
                Err(_) => time::sleep(Duration::from_millis(100)).await,
            }
        }
    }
}

#[derive(Deserialize)]
struct ControlRequest {
    token: String,
    #[serde(flatten)]
    kind: ControlKind,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
enum ControlKind {
    Watch,
    List,
    Call {
        session_id: Option<String>,
        name: String,
        arguments: Value,
    },
}

async fn control(weak: Weak<Pool>, socket: TcpStream) -> io::Result<()> {
    let (reader, mut writer) = socket.into_split();
    let mut reader = BufReader::new(reader);
    let line = time::timeout(Duration::from_secs(3), acp::read_line(&mut reader))
        .await
        .map_err(io::Error::other)??
        .ok_or_else(|| io::Error::other("empty control request"))?;
    let request: ControlRequest = serde_json::from_slice(&line)?;
    let Some(pool) = weak.upgrade() else {
        return Ok(());
    };
    let endpoint = lock(&pool.routes)
        .get(&request.token)
        .and_then(Weak::upgrade);
    let deadline = pool.config.call_deadline;
    drop(pool);
    let Some(worker) = endpoint else {
        return Ok(());
    };
    let mut stop = worker.stop.subscribe();
    if *stop.borrow_and_update() {
        return Ok(());
    }
    let response = match request.kind {
        ControlKind::Watch => {
            let mut version = worker.tools_version.subscribe();
            drop(worker);
            let event = json!({"event":"tools_changed"});
            let mut byte = [0];
            loop {
                tokio::select! {
                    _ = stop.changed() => return Ok(()),
                    _ = reader.read(&mut byte) => return Ok(()),
                    result = send_line(&mut writer, &event) => result?,
                }
                tokio::select! {
                    _ = stop.changed() => return Ok(()),
                    _ = reader.read(&mut byte) => return Ok(()),
                    updated = version.changed() => {
                        if updated.is_err() {
                            return Ok(());
                        }
                    }
                }
            }
        }
        ControlKind::List => json!({"tools":&*lock(&worker.tools)}),
        ControlKind::Call {
            session_id,
            name,
            arguments,
        } => {
            if !arguments.is_object() {
                tool_error("Tool arguments must be an object")
            } else if let Some(turn) = worker.turn(session_id.as_deref()) {
                drop(worker);
                let (reply, mut result) = oneshot::channel();
                let disposition = ControlAttempt(Arc::new(AtomicU8::new(CALL_WAITING)));
                let commands = turn.commands.clone();
                if turn
                    .commands
                    .send(TurnCommand::Tool {
                        name,
                        arguments,
                        attempt: ToolAttempt {
                            state: disposition.0.clone(),
                            sender: Some(reply),
                        },
                    })
                    .is_err()
                {
                    return send_line(&mut writer, &tool_error("ACP turn is no longer open")).await;
                }
                drop(turn);
                let mut byte = [0];
                tokio::select! {
                    biased;
                    _ = stop.changed() => return Ok(()),
                    _ = reader.read(&mut byte) => return Ok(()),
                    result = &mut result => match result {
                        Ok(reply) => {
                            send_line(&mut writer, &reply.value).await?;
                            disposition.0.store(CALL_DELIVERED, Ordering::Release);
                            if let Some(id) = reply.id {
                                let _ = commands.send(TurnCommand::Delivered(id));
                            }
                            return Ok(());
                        }
                        Err(_) => tool_error("ACP turn is no longer open"),
                    },
                    _ = time::sleep(deadline) => {
                        disposition.0.store(CALL_KEEPALIVE, Ordering::Release);
                        json!({"content":[anthropic::text_block("Tool is still running in the client; wait or poll again.")],"isError":false})
                    }
                }
            } else {
                tool_error("No unambiguous ACP turn for this tool call")
            }
        }
    };
    send_line(&mut writer, &response).await
}

async fn send_line(writer: &mut (impl AsyncWriteExt + Unpin), message: &Value) -> io::Result<()> {
    let mut bytes = serde_json::to_vec(message)?;
    bytes.push(b'\n');
    time::timeout(Duration::from_secs(3), writer.write_all(&bytes))
        .await
        .map_err(io::Error::other)?
}

fn tool_error(message: &str) -> Value {
    json!({"content":[anthropic::text_block(message)],"isError":true})
}

fn log_length(path: &Path) -> u64 {
    fs::metadata(path).map_or(0, |meta| meta.len())
}

async fn tail_log(
    worker: Weak<Worker>,
    path: PathBuf,
    mut offset: u64,
    mut stop: watch::Receiver<bool>,
) {
    let mut timer = time::interval(Duration::from_millis(40));
    let mut file = None;
    let mut buffer = Vec::new();
    let mut bytes = [0; 8192];
    loop {
        tokio::select! {
            _ = stop.changed() => return,
            _ = timer.tick() => {}
        }
        if file.is_none() {
            if let Ok(mut opened) = tokio::fs::File::open(&path).await {
                if opened.seek(io::SeekFrom::Start(offset)).await.is_ok() {
                    file = Some(opened);
                }
            }
        }
        let Some(reader) = file.as_mut() else {
            continue;
        };
        for _ in 0..32 {
            let count = match reader.read(&mut bytes).await {
                Ok(0) | Err(_) => break,
                Ok(count) => count,
            };
            buffer.extend_from_slice(&bytes[..count]);
            if let Some(last) = buffer.iter().rposition(|byte| *byte == b'\n') {
                let Some(worker) = worker.upgrade() else {
                    return;
                };
                for line in buffer[..=last].split_inclusive(|byte| *byte == b'\n') {
                    if let Ok(line) = std::str::from_utf8(line) {
                        rate_limit_line(&worker, line, offset);
                    }
                    offset = offset.saturating_add(line.len() as u64);
                }
                buffer.drain(..=last);
            } else if buffer.len() > 256 * 1024 {
                offset = offset.saturating_add(buffer.len() as u64);
                buffer.clear();
            }
        }
    }
}

fn rate_limit_line(worker: &Worker, line: &str, offset: u64) {
    let lower = line.to_ascii_lowercase();
    if !(lower.contains("429") || lower.contains("resource_exhausted"))
        || !(lower.contains("sir_flash_lite")
            || lower.contains("retry")
            || lower.contains("resets in"))
    {
        return;
    }
    let identified = serde_json::from_str::<Value>(line).ok().and_then(|value| {
        ["sessionId", "session_id", "conversation_id"]
            .into_iter()
            .find_map(|key| value[key].as_str().map(str::to_owned))
    });
    let turn = if let Some(session) = identified {
        worker.turn(Some(&session))
    } else {
        let turns = lock(&worker.turns);
        let mut candidates = turns
            .iter()
            .filter_map(|(session, turn)| turn.upgrade().map(|turn| (session, turn)));
        let explicit: Vec<_> = candidates
            .by_ref()
            .filter(|(session, _)| {
                line.match_indices(session.as_str()).any(|(start, _)| {
                    let token = |character: char| {
                        character.is_ascii_alphanumeric() || character == '_' || character == '-'
                    };
                    !line[..start].chars().next_back().is_some_and(token)
                        && !line[start + session.len()..]
                            .chars()
                            .next()
                            .is_some_and(token)
                })
            })
            .map(|(_, turn)| turn)
            .collect();
        drop(turns);
        match explicit.as_slice() {
            [turn] => Some(turn.clone()),
            [] => worker.turn(None),
            _ => None,
        }
    };
    if let Some(turn) = turn.filter(|turn| offset >= turn.log_start.load(Ordering::Acquire)) {
        let _ = turn
            .commands
            .send(TurnCommand::Abort(Failure::rate(retry_seconds(&lower))));
    }
}

/// A reply chunk that is agy's own notice of an upstream quota or capacity
/// failure ("⚠ Individual quota reached. … Resets in 97h25m37s."), not text
/// from the model.
fn quota_notice(text: &str) -> bool {
    let Some(rest) = text.trim_start().strip_prefix('⚠') else {
        return false;
    };
    let lower = rest.to_ascii_lowercase();
    ["quota reached", "exhausted your capacity", "resource_exhausted"]
        .iter()
        .any(|needle| lower.contains(needle))
}

/// agy's notice that Google disabled the service for this account
/// ("⚠ This service has been disabled in this account for violation of
/// Terms of Service. …").
fn account_disabled_notice(text: &str) -> bool {
    let Some(rest) = text.trim_start().strip_prefix('⚠') else {
        return false;
    };
    let lower = rest.to_ascii_lowercase();
    lower.contains("disabled in this account") || lower.contains("violation of terms of service")
}

fn retry_seconds(lower: &str) -> Option<u64> {
    // agy's "resets in 97h25m37s" / "resets in 0s"
    static RESETS: OnceLock<Option<Regex>> = OnceLock::new();
    if let Some(found) = RESETS
        .get_or_init(|| Regex::new(r"resets in (?:(\d+)h)?(?:(\d+)m)?(?:(\d+(?:\.\d+)?)s)?").ok())
        .as_ref()
        .and_then(|matcher| matcher.captures(lower))
        .filter(|found| found.get(1).or(found.get(2)).or(found.get(3)).is_some())
    {
        let part = |index: usize| {
            found
                .get(index)
                .and_then(|value| value.as_str().parse::<f64>().ok())
                .unwrap_or(0.0)
        };
        let seconds = part(1) * 3600.0 + part(2) * 60.0 + part(3);
        return Some((seconds.ceil() as u64).clamp(1, 86400));
    }
    static RETRY: OnceLock<Option<Regex>> = OnceLock::new();
    let matcher = RETRY.get_or_init(|| Regex::new(r#"(?:retry[-_ ]?after|retry[-_ ]?delay|retry\s+in|reset(?:\s+in)?)["'\s:=]+(\d+(?:\.\d+)?)\s*(milliseconds?|ms|seconds?|secs?|s|minutes?|mins?|m)?"#).ok()).as_ref()?;
    let duration = matcher.captures(lower)?;
    let number = duration.get(1)?.as_str().parse::<f64>().ok()?;
    let multiplier = match duration.get(2).map(|unit| unit.as_str()) {
        Some("ms" | "millisecond" | "milliseconds") => 0.001,
        Some(unit) if unit.starts_with('m') => 60.0,
        _ => 1.0,
    };
    Some((number * multiplier).ceil().min(86400.0) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_retry_duration_with_units_and_rounds_up() {
        assert_eq!(retry_seconds("(code 429) retry after 2.1s"), Some(3));
        assert_eq!(retry_seconds(r#"{"retrydelay":"1500ms"}"#), Some(2));
        assert_eq!(retry_seconds("reset in 2 minutes"), Some(120));
        assert_eq!(retry_seconds("rate limit with no reset"), None);
        assert_eq!(retry_seconds("limits. resets in 97h25m37s."), Some(86400));
        assert_eq!(retry_seconds("resets in 2m5s"), Some(125));
        assert_eq!(retry_seconds("resets in 0s."), Some(1));
    }

    #[test]
    fn recognises_agy_quota_notices_only() {
        assert!(quota_notice("\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 97h25m37s."));
        assert!(quota_notice("⚠ You have exhausted your capacity on this model. Resets in 0s."));
        assert!(!quota_notice("The quota reached its limit, said the model."));
        assert!(!quota_notice("⚠ Careful: this deletes files."));
        assert!(account_disabled_notice("\n⚠ This service has been disabled in this account for violation of Terms of Service. Please submit an appeal to continue using this product.\n"));
        assert!(!account_disabled_notice("Sound is disabled in this account settings."));
    }
}
