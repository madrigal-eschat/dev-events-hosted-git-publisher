use std::{
    env,
    error::Error,
    ffi::{OsStr, OsString},
    future::IntoFuture,
    io,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use dev_events_hosted_git_publisher::{config::Config, webhooks, worker};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

const USAGE: &str = "usage: dev-events-hosted-git-publisher [--config PATH]\n\n\
Without --config, reads $XDG_CONFIG_HOME/dev-events/hosted-git-publisher.toml,\n\
or ~/.config/dev-events/hosted-git-publisher.toml when XDG_CONFIG_HOME is unset.";

/// Path of the configuration file below the user configuration directory.
const DEFAULT_CONFIG: &str = "dev-events/hosted-git-publisher.toml";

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
    let path = config_path(env::args_os().skip(1), |name| env::var_os(name))?;
    let config = Config::parse(&read_config(&path)?, |name| env::var(name).ok())?;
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

/// Returns the `--config` path if given, else the default under the XDG
/// configuration directory.
fn config_path(
    mut args: impl Iterator<Item = OsString>,
    var: impl Fn(&str) -> Option<OsString>,
) -> Result<PathBuf, String> {
    match (args.next(), args.next(), args.next()) {
        (None, _, _) => default_config_path(var),
        (Some(flag), Some(path), None) if flag == OsStr::new("--config") => Ok(path.into()),
        _ => Err(USAGE.into()),
    }
}

fn default_config_path(var: impl Fn(&str) -> Option<OsString>) -> Result<PathBuf, String> {
    // The XDG Base Directory spec says to ignore relative values.
    let config_home = var("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .or_else(|| {
            var("HOME")
                .filter(|home| !home.is_empty())
                .map(|home| Path::new(&home).join(".config"))
        })
        .ok_or_else(|| {
            "cannot locate the default config file: set XDG_CONFIG_HOME or HOME, \
             or pass --config PATH"
                .to_owned()
        })?;
    Ok(config_home.join(DEFAULT_CONFIG))
}

fn read_config(path: &Path) -> Result<String, String> {
    std::fs::read_to_string(path).map_err(|error| {
        let path = path.display();
        if error.kind() == io::ErrorKind::NotFound {
            format!("config file not found at {path}; create it or pass --config PATH")
        } else {
            format!("cannot read config file {path}: {error}")
        }
    })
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

#[cfg(test)]
mod tests {
    use std::{ffi::OsString, path::PathBuf};

    use super::{config_path, read_config};

    fn args(values: &[&str]) -> impl Iterator<Item = OsString> {
        values
            .iter()
            .map(OsString::from)
            .collect::<Vec<_>>()
            .into_iter()
    }

    fn vars(pairs: &[(&'static str, &'static str)]) -> impl Fn(&str) -> Option<OsString> {
        let pairs = pairs.to_vec();
        move |name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| OsString::from(value))
        }
    }

    #[test]
    fn explicit_config_wins_over_default() {
        let path = config_path(
            args(&["--config", "custom.toml"]),
            vars(&[("HOME", "/home/u"), ("XDG_CONFIG_HOME", "/xdg")]),
        )
        .unwrap();
        assert_eq!(path, PathBuf::from("custom.toml"));
    }

    #[test]
    fn default_uses_xdg_config_home_when_set() {
        let path = config_path(
            args(&[]),
            vars(&[("HOME", "/home/u"), ("XDG_CONFIG_HOME", "/xdg")]),
        )
        .unwrap();
        assert_eq!(
            path,
            PathBuf::from("/xdg/dev-events/hosted-git-publisher.toml")
        );
    }

    #[test]
    fn default_falls_back_to_home_dot_config() {
        let path = config_path(args(&[]), vars(&[("HOME", "/home/u")])).unwrap();
        assert_eq!(
            path,
            PathBuf::from("/home/u/.config/dev-events/hosted-git-publisher.toml")
        );
    }

    #[test]
    fn empty_or_relative_xdg_config_home_is_ignored() {
        for xdg in ["", "relative/dir"] {
            let path = config_path(
                args(&[]),
                vars(&[("HOME", "/home/u"), ("XDG_CONFIG_HOME", xdg)]),
            )
            .unwrap();
            assert_eq!(
                path,
                PathBuf::from("/home/u/.config/dev-events/hosted-git-publisher.toml")
            );
        }
    }

    #[test]
    fn default_without_home_or_xdg_is_an_error() {
        let error = config_path(args(&[]), vars(&[])).unwrap_err();
        assert!(error.contains("--config"), "{error}");
    }

    #[test]
    fn malformed_arguments_print_usage() {
        for bad in [
            &["--config"][..],
            &["--other", "x"],
            &["--config", "a", "b"],
            &["a"],
        ] {
            let error = config_path(args(bad), vars(&[("HOME", "/home/u")])).unwrap_err();
            assert!(error.starts_with("usage:"), "{error}");
        }
    }

    #[test]
    fn missing_config_file_error_names_the_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dev-events/hosted-git-publisher.toml");
        let error = read_config(&path).unwrap_err().to_string();
        assert!(error.contains(&path.display().to_string()), "{error}");
        assert!(error.contains("not found"), "{error}");
    }

    #[test]
    fn existing_config_file_is_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, "database = \"x\"").unwrap();
        assert_eq!(read_config(&path).unwrap(), "database = \"x\"");
    }
}
