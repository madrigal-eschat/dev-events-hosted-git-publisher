use std::{env, error::Error, ffi::OsStr, process::ExitCode};

use dev_events_hosted_git_publisher::{config::Config, worker};
use tokio_util::sync::CancellationToken;

const USAGE: &str = "usage: dev-events-hosted-git-publisher --config PATH";

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(std::io::stderr)
        .init();
    if let Err(error) = run().await {
        eprintln!("{error}");
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

async fn run() -> Result<(), Box<dyn Error>> {
    let mut args = env::args_os().skip(1);
    let flag = args.next();
    let path = args.next();
    let Some(path) =
        path.filter(|_| flag.as_deref() == Some(OsStr::new("--config")) && args.next().is_none())
    else {
        return Err(USAGE.into());
    };
    let config = Config::parse(&std::fs::read_to_string(path)?, |name| env::var(name).ok())?;
    if config.http.enabled {
        return Err("HTTP listener is unavailable".into());
    }
    let token = CancellationToken::new();
    let signal = shutdown_signal(token.clone())?;
    let result = worker::start(config, token).await;
    let result = match result {
        Ok(running) => running.wait().await,
        Err(worker::Error::Shutdown) => Ok(()),
        Err(error) => Err(error),
    };
    signal.abort();
    result?;
    Ok(())
}

fn shutdown_signal(token: CancellationToken) -> std::io::Result<tokio::task::JoinHandle<()>> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        Ok(tokio::spawn(async move {
            tokio::select! {
                _ = terminate.recv() => {},
                _ = interrupt.recv() => {},
            }
            token.cancel();
        }))
    }
    #[cfg(not(unix))]
    {
        Ok(tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            token.cancel();
        }))
    }
}
