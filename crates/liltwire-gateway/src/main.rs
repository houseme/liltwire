//! Loopback runner for the single-owner gateway. Administrative commands are
//! read from the operator's stdin. No control socket is exposed to clients.

mod frontends;
mod metrics;
use liltwire::{Tcp, TcpConfig};
use liltwire_gateway::{Config, Gateway, GatewayLimits, discovery::Discovery};
use serde::Deserialize;
use std::{
    io::{self, BufRead},
    net::SocketAddr,
    path::PathBuf,
    time::Duration,
};
use tokio::{sync::mpsc, task::JoinSet};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(default)]
    limits: GatewayLimits,
    discovery: Option<Discovery>,
    metrics: Option<SocketAddr>,
    shutdown_timeout_secs: Option<u32>,
    #[serde(default)]
    transports: frontends::Ports,
    listen: SocketAddr,
    routes: Config,
    #[serde(default)]
    watch: std::collections::BTreeMap<String, String>,
}

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, reason.to_owned())
}

fn load(path: &std::path::Path) -> io::Result<Settings> {
    let data = std::fs::read_to_string(path)?;
    let file: Settings = toml::from_str(&data).map_err(|e| invalid(&e.to_string()))?;
    file.routes.validate()?;
    file.limits.validate()?;
    if let Some(discovery) = &file.discovery {
        discovery.validate(&file.routes)?;
    }
    if let Some(addr) = file.metrics
        && (!addr.ip().is_loopback()
            || addr == file.listen
            || Some(addr) == file.transports.websocket
            || file
                .routes
                .backends
                .values()
                .any(|backend| backend.addr == addr))
    {
        return Err(invalid("metrics requires a separate loopback TCP address"));
    }
    if file.shutdown_timeout_secs == Some(0) {
        return Err(invalid("shutdown_timeout_secs must be positive"));
    }
    file.transports.validate(file.listen)?;
    if !file.listen.ip().is_loopback()
        || file.routes.backends.values().any(|b| {
            !b.addr.ip().is_loopback()
                || b.addr == file.listen
                || Some(b.addr) == file.transports.websocket
        })
    {
        return Err(invalid(
            "the plain development runner requires separate loopback endpoints",
        ));
    }
    for (source, target) in &file.watch {
        if source == target
            || !file.routes.backends.contains_key(source)
            || !file.routes.backends.contains_key(target)
        {
            return Err(invalid("invalid watch mapping"));
        }
    }
    Ok(file)
}

async fn admin(gateway: Gateway, line: String) -> io::Result<()> {
    match line.split_whitespace().collect::<Vec<_>>().as_slice() {
        ["move", id, epoch, target] => {
            gateway
                .move_session(
                    id.parse().map_err(|_| invalid("invalid session"))?,
                    epoch.parse().map_err(|_| invalid("invalid epoch"))?,
                    target,
                )
                .await?;
            eprintln!("moved session {id} to {target}");
        }
        ["drain", source, target] => {
            let count = gateway.drain(source, target).await?;
            eprintln!("drained {count} sessions from {source} to {target}");
        }
        _ => {
            return Err(invalid(
                "commands: status | stats | reload | move ID EPOCH TARGET | drain SOURCE TARGET",
            ));
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let usage = "usage: liltwire-gateway <check|serve> gateway.toml";
    let Some(action) = args.next() else {
        return Err(invalid(usage));
    };
    let Some(path) = args.next().map(PathBuf::from) else {
        return Err(invalid(usage));
    };
    if args.next().is_some() || (action != "check" && action != "serve") {
        return Err(invalid(usage));
    }
    let settings = load(&path)?;
    if action == "check" {
        println!(
            "valid service={} revision={} target={}",
            settings.routes.service, settings.routes.revision, settings.routes.target
        );
        return Ok(());
    }
    let gateway = match settings.discovery.clone() {
        Some(discovery) => Gateway::with_discovery(settings.routes, settings.limits, discovery)?,
        None => Gateway::with_limits(settings.routes, settings.limits)?,
    };
    let mut tasks = JoinSet::new();
    if let Some(addr) = settings.metrics {
        let listener = tokio::net::TcpListener::bind(addr).await?;
        eprintln!("metrics listening on {}", listener.local_addr()?);
        tasks.spawn(metrics::serve(listener, gateway.clone()));
    }
    let listener = Tcp::bind(settings.listen, TcpConfig::plain()).await?;
    let extra = frontends::Listeners::bind(&settings.transports).await?;
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let mut frontends = tokio::spawn(extra.run(
        gateway.clone(),
        settings.transports.origin.clone(),
        shutdown,
    ));
    eprintln!("listening on {}", listener.local_addr()?);
    let mut sessions = JoinSet::new();
    for (source, target) in settings.watch.clone() {
        let gateway = gateway.clone();
        tasks.spawn(async move {
            let count = gateway.watch_backend(&source, &target).await?;
            eprintln!("stop confirmed for {source} after moving {count} sessions to {target}");
            io::Result::Ok(())
        });
    }
    let (input, mut commands) = mpsc::channel(16);
    std::thread::spawn(move || {
        for line in io::stdin().lock().lines().map_while(Result::ok) {
            if input.blocking_send(line).is_err() {
                break;
            }
        }
    });
    let interrupt = tokio::signal::ctrl_c();
    tokio::pin!(interrupt);
    loop {
        tokio::select! {
            signal=&mut interrupt=>{signal?;break},
            result=&mut frontends=>return result.map_err(io::Error::other)?,
            result=listener.accept()=>match result {
                Ok(front)=>{
                    let gateway=gateway.clone();
                    sessions.spawn(async move{gateway.serve_session(front).await});
                }
                Err(e)=>{eprintln!("accept: {e}");tokio::time::sleep(Duration::from_millis(20)).await;}
            },
            Some(command)=commands.recv()=>match command.trim(){
                "stats"=>eprintln!("{:?}",gateway.stats()),
                "status"=>eprintln!("revision={} target={} sessions={:?}",gateway.config().revision,gateway.config().target,gateway.sessions()),
                "reload"=>{
                    let path=path.clone();
                    let candidate=tokio::task::spawn_blocking(move||load(&path)).await.map_err(io::Error::other)?;
                    let result=candidate.and_then(|next|{
                        if next.transports!=settings.transports || next.listen!=settings.listen || next.watch!=settings.watch
                            || next.limits!=settings.limits || next.shutdown_timeout_secs!=settings.shutdown_timeout_secs
                            || next.metrics != settings.metrics || next.discovery.is_some()!=settings.discovery.is_some() {
                            return Err(invalid("reload only changes routes and existing discovery settings"));
                        }
                        match next.discovery {
                            Some(discovery) => gateway.reload_discovery(next.routes,discovery),
                            None => gateway.reload(next.routes),
                        }
                    });
                    match result{
                        Ok(())=>eprintln!("applied revision {}",gateway.config().revision),
                        Err(e)=>eprintln!("reload rejected: {e}"),
                    }
                }
                _ if tasks.len() >= settings.watch.len() + 16 => eprintln!("control queue full"),
                _=>{tasks.spawn(admin(gateway.clone(),command));}
            },
            Some(result)=tasks.join_next()=>report("control",result),
            Some(result)=sessions.join_next()=>report("session",result),
        }
    }
    gateway.close_admissions();
    drop(listener);
    let _ = stop.send(());
    // Stopping the frontend process is distinct from draining one backend.
    eprintln!(
        "admissions closed. Waiting for {} sessions",
        gateway.stats().active_sessions
    );
    finish_sessions(sessions, frontends, settings.shutdown_timeout_secs).await
}

async fn finish_sessions(
    mut sessions: JoinSet<io::Result<()>>,
    mut frontends: tokio::task::JoinHandle<io::Result<()>>,
    timeout_secs: Option<u32>,
) -> io::Result<()> {
    let wait = async {
        while let Some(result) = sessions.join_next().await {
            report("session", result)
        }
        (&mut frontends).await.map_err(io::Error::other)?
    };
    if let Some(seconds) = timeout_secs {
        match tokio::time::timeout(Duration::from_secs(seconds.into()), wait).await {
            Ok(result) => result,
            Err(_) => {
                frontends.abort();
                sessions.abort_all();
                let _ = frontends.await;
                while sessions.join_next().await.is_some() {}
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "shutdown deadline reached, closing remaining sessions",
                ))
            }
        }
    } else {
        wait.await
    }
}

fn report(label: &str, result: Result<io::Result<()>, tokio::task::JoinError>) {
    if let Err(e) = result.map_err(io::Error::other).and_then(|r| r) {
        eprintln!("{label}: {e}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn shutdown_uses_one_deadline_for_all_transports() {
        let mut tcp = JoinSet::new();
        let a = tcp.spawn(std::future::pending());
        let extra = tokio::spawn(std::future::pending());
        let b = extra.abort_handle();
        let start = tokio::time::Instant::now();
        let error = finish_sessions(tcp, extra, Some(3)).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(start.elapsed(), Duration::from_secs(3));
        assert!(a.is_finished() && b.is_finished());
        finish_sessions(JoinSet::new(), tokio::spawn(async { Ok(()) }), None)
            .await
            .unwrap();
    }
}
