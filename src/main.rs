mod acp;
mod anthropic;
mod cloak;
mod config;
mod gate;
mod nc_shim;
mod pool;
mod server;

use std::{env, ffi::OsStr, path::Path, process::ExitCode};

fn main() -> ExitCode {
    let mut args = env::args_os();
    let executable = args.next().unwrap_or_default();
    if Path::new(&executable).file_name() == Some(OsStr::new("nc")) {
        return report(nc_shim::run().map_err(Into::into));
    }
    match args.next().as_deref().and_then(OsStr::to_str) {
        Some("nc") => report(nc_shim::run().map_err(Into::into)),
        Some("gate") => report(gate::run(&args.collect::<Vec<_>>()).map_err(Into::into)),
        Some(command @ ("serve" | "models")) => {
            let args: Vec<_> = args.collect();
            if args.iter().any(|arg| arg == "--help" || arg == "-h") {
                println!("{}", config::USAGE);
                return ExitCode::SUCCESS;
            }
            report(run(command, &args))
        }
        None | Some("--help" | "-h" | "help") => {
            println!("{}", config::USAGE);
            ExitCode::SUCCESS
        }
        Some("--version" | "-V") => {
            println!("agy-gw {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        Some(command) => report(Err(format!(
            "unknown command: {command}\n{}",
            config::USAGE
        )
        .into())),
    }
}

fn report(result: Result<(), config::AnyError>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("agy-gw: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run(command: &str, args: &[std::ffi::OsString]) -> Result<(), config::AnyError> {
    let config = config::Config::parse(args)?;
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stderr()))
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "agy_gw=info".into()),
        )
        .init();
    let threads = std::thread::available_parallelism().map_or(2, |count| count.get().min(4));
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()?
        .block_on(async move {
            if command == "models" {
                let pool = pool::Pool::new(config).await?;
                let models = pool.models(false).await;
                pool.shutdown().await;
                for model in models.map_err(|error| error.message)? {
                    println!("{}\t{}", model.model_id, model.name);
                }
                Ok(())
            } else {
                server::serve(config).await
            }
        })
}
