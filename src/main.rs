use std::{env, error::Error, ffi::OsStr, future::IntoFuture, process::ExitCode, time::Duration};

use dev_events_hosted_git_publisher::{config::Config, webhooks, worker};
use tokio::net::TcpListener;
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
    let listener = if config.http.enabled {
        Some(TcpListener::bind(config.http.bind).await?)
    } else {
        None
    };
    let token = CancellationToken::new();
    let signal = shutdown_signal(token.clone())?;
    let result = match worker::start(config, token.clone()).await {
        Ok(running) => match listener {
            Some(listener) => run_with_http(running, listener, token).await,
            None => running.wait().await.map_err(Into::into),
        },
        Err(worker::Error::Shutdown) => Ok(()),
        Err(error) => Err(error.into()),
    };
    signal.abort();
    result
}

async fn run_with_http(
    running: worker::Running,
    listener: TcpListener,
    token: CancellationToken,
) -> Result<(), Box<dyn Error>> {
    let server = axum::serve(listener, webhooks::router(&running))
        .with_graceful_shutdown(token.clone().cancelled_owned())
        .into_future();
    let mut server = std::pin::pin!(server);
    let mut worker = std::pin::pin!(running.wait());
    tokio::select! {
        result = &mut worker => {
            token.cancel();
            // In-flight clients may never finish sending their request bodies.
            if let Ok(server_result) = tokio::time::timeout(Duration::from_secs(5), server).await {
                server_result?;
            }
            result?;
        }
        result = &mut server => {
            token.cancel();
            worker.await?;
            result?;
        }
    }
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
