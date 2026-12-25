//! TLS or loopback runner for the single-owner gateway. Administrative commands are
//! read from the operator's stdin. No control socket is exposed to clients.

mod frontends;
mod metrics;
use liltwire::{Tcp, TcpConfig};
use liltwire_gateway::{
    Config, Gateway, GatewayLimits,
    admin::AdminTls,
    discovery::{CircuitState, Discovery},
    rollout::{Rollout, SplitBy, Variant},
    tls::{ClientTls, ServerTls},
};
use serde::Deserialize;
use std::{
    fmt::Write,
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
    rollout: Option<Rollout>,
    metrics: Option<SocketAddr>,
    tls: Option<ServerTls>,
    backend_tls: Option<ClientTls>,
    admin_tls: Option<ServerTls>,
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

struct Policies {
    legacy: Option<rustls::ServerConfig>,
    front: Option<std::sync::Arc<rustls::ServerConfig>>,
    backend: Option<liltwire::tls::TlsClient>,
    admin: Option<AdminTls>,
}

fn load(path: &std::path::Path) -> io::Result<(Settings, Policies)> {
    let data = std::fs::read_to_string(path)?;
    let mut file: Settings = toml::from_str(&data).map_err(|e| invalid(e.message()))?;
    for profile in [&mut file.tls, &mut file.admin_tls].into_iter().flatten() {
        profile.resolve_paths(path);
    }
    if let Some(client) = &mut file.backend_tls {
        client.resolve_paths(path);
    }
    if file.admin_tls.is_some() && file.metrics.is_none() {
        return Err(invalid("admin_tls requires a metrics address"));
    }
    let policies = Policies {
        legacy: file.transports.validate(file.listen, file.tls.is_some())?,
        front: file
            .tls
            .as_ref()
            .map(ServerTls::build)
            .transpose()?
            .map(std::sync::Arc::new),
        backend: file
            .backend_tls
            .as_ref()
            .map(ClientTls::build)
            .transpose()?,
        admin: file.admin_tls.as_ref().map(AdminTls::new).transpose()?,
    };
    file.routes.validate()?;
    file.limits.validate()?;
    if let Some(discovery) = &file.discovery {
        discovery.validate(&file.routes)?;
    }
    if let Some(policy) = &file.rollout {
        if policy.by != SplitBy::Connection {
            return Err(invalid(
                "standalone gateway has no account verifier, set rollout.by to connection",
            ));
        }
        policy.validate(&file.routes, file.discovery.is_some())?;
    }
    if let Some(addr) = file.metrics
        && (!addr.ip().is_loopback()
            || frontends::conflict(addr, file.listen)
            || file
                .transports
                .websocket
                .is_some_and(|ws| frontends::conflict(addr, ws))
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
    if file.routes.backends.values().any(|b| {
        (!b.addr.ip().is_loopback() && policies.backend.is_none())
            || frontends::conflict(b.addr, file.listen)
            || file
                .transports
                .websocket
                .is_some_and(|ws| frontends::conflict(b.addr, ws))
    }) {
        return Err(invalid(
            "backends require separate endpoints and backend_tls outside loopback",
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
    Ok((file, policies))
}

fn backend_report(gateway: &Gateway, args: &[&str]) -> io::Result<String> {
    let name = match args {
        [] => None,
        [name] => Some(*name),
        _ => return Err(invalid("usage: backends [NAME]")),
    };
    let rows = gateway.backend_stats(name);
    if rows.is_empty() {
        return Err(invalid("unknown backend"));
    }
    let mut report = String::new();
    for b in rows {
        let route = match b.healthy {
            Some(true) => "healthy",
            Some(false) => "unhealthy",
            None if b.target => "target",
            None => "standby",
        };
        let circuit = match b.circuit {
            CircuitState::Disabled => "disabled",
            CircuitState::Closed => "closed",
            CircuitState::Open => "open",
            CircuitState::HalfOpen => "half_open",
            CircuitState::Probing => "probing",
        };
        writeln!(report,
            "backend={:?} revision={} route={route} capacity={} occupied={} free={} eligible={} \
             sealed={} uncertain={} circuit={circuit} attach_failures_total={} circuit_trips_total={} admitted_sessions_total={}",
            b.name, b.revision, b.capacity, b.occupied, b.capacity - b.occupied, b.eligible,
            b.sealed, b.uncertain, b.attach_failures, b.circuit_trips, b.admitted_sessions
        ).expect("writing to a String cannot fail");
    }
    Ok(report)
}

// Process traffic edits in stdin order. File reloads and operator changes
// share a single monotonic revision, including during a rollback.
fn rollout_command(gateway: &Gateway, args: &[&str]) -> io::Result<String> {
    let revision = |raw: &str| raw.parse().map_err(|_| invalid("invalid revision"));
    match args {
        ["rollout"] => {}
        ["split", rev, bps] => {
            gateway.set_share(
                revision(rev)?,
                bps.parse().map_err(|_| invalid("invalid basis points"))?,
            )?;
        }
        ["cutover", rev, side] => {
            let target = match *side {
                "stable" => Variant::Stable,
                "candidate" => Variant::Candidate,
                _ => return Err(invalid("expected stable or candidate")),
            };
            gateway.cutover(revision(rev)?, target)?;
        }
        _ => {
            return Err(invalid(
                "usage: rollout | split REV BPS | cutover REV stable|candidate",
            ));
        }
    }
    let (rev, policy) = gateway
        .rollout()
        .ok_or_else(|| invalid("no rollout configured"))?;
    Ok(format!(
        "revision={rev} experiment={} by=connection candidate_bps={} stable={:?} candidate={:?}",
        policy.experiment, policy.candidate_bps, policy.stable, policy.candidate
    ))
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
            tracing::info!("moved session {id} to {target}");
        }
        ["drain", source, target] => {
            let count = gateway.drain(source, target).await?;
            tracing::info!("drained {count} sessions from {source} to {target}");
        }
        _ => {
            return Err(invalid(
                "commands: status | stats | backends [NAME] | rollout | split REV BPS | cutover REV stable|candidate | reload | reload-tls | move ID EPOCH TARGET | drain SOURCE TARGET",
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
    let (settings, policies) = load(&path)?;
    if action == "check" {
        println!(
            "valid service={} revision={} target={}",
            settings.routes.service, settings.routes.revision, settings.routes.target
        );
        return Ok(());
    }
    liltwire_observability::run("liltwire-gateway", serve(settings, policies, path)).await
}

async fn serve(settings: Settings, policies: Policies, path: PathBuf) -> io::Result<()> {
    let gateway = match settings.discovery.clone() {
        Some(discovery) => Gateway::with_discovery(settings.routes, settings.limits, discovery)?,
        None => Gateway::with_limits(settings.routes, settings.limits)?,
    };
    let gateway = match settings.rollout {
        Some(policy) => gateway.with_rollout(policy)?,
        None => gateway,
    };
    if let Some(tls) = policies.backend {
        gateway.set_backend_tls(tls);
    }
    let mut tasks = JoinSet::new();
    if let Some(addr) = settings.metrics {
        let listener = tokio::net::TcpListener::bind(addr).await?;
        tracing::info!("metrics listening on {}", listener.local_addr()?);
        tasks.spawn(metrics::serve(
            listener,
            gateway.clone(),
            policies.admin.clone(),
        ));
    }
    let mut listener = Tcp::bind(settings.listen, TcpConfig::plain()).await?;
    let handshakes = std::num::NonZeroUsize::new(settings.limits.max_sessions.min(64))
        .ok_or_else(|| invalid("empty handshake limit"))?;
    let handshake = Duration::from_secs(5);
    if let Some(config) = &policies.front {
        listener.set_tls(config.clone(), handshakes, handshake)?;
    }
    let extra =
        frontends::Listeners::bind(&settings.transports, policies.front, policies.legacy).await?;
    let datagrams = extra.datagrams.clone();
    let ws_tls = extra.ws_tls.clone();
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let mut frontends = tokio::spawn(extra.run(
        gateway.clone(),
        settings.transports.origin.clone(),
        shutdown,
    ));
    tracing::info!(
        tls = settings.tls.is_some(),
        mtls = settings.tls.as_ref().is_some_and(|p| p.client_ca.is_some()),
        backend_tls = settings.backend_tls.is_some(),
        "listening on {}",
        listener.local_addr()?
    );
    let mut sessions = JoinSet::new();
    for (source, target) in settings.watch.clone() {
        let gateway = gateway.clone();
        tasks.spawn(async move {
            let count = gateway.watch_backend(&source, &target).await?;
            tracing::info!("stop confirmed for {source} after moving {count} sessions to {target}");
            io::Result::Ok(())
        });
    }
    // Keep blocking terminal reads outside Tokio and bound the backlog of operator commands.
    let (input, mut commands) = mpsc::channel(16);
    std::thread::spawn(move || {
        for line in io::stdin().lock().lines().map_while(Result::ok) {
            if input.blocking_send(line).is_err() {
                break;
            }
        }
    });
    let interrupt = liltwire_gateway::shutdown_signal();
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
                Err(e) if listener.requires_tls() && matches!(e.kind(),
                    io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof |
                    io::ErrorKind::ConnectionReset | io::ErrorKind::TimedOut
                ) => tracing::debug!(kind=?e.kind(), "TLS connection rejected"),
                Err(e) => {
                    tracing::warn!(kind=?e.kind(), "gateway accept failed");
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            },
            Some(command)=commands.recv()=>match command.split_whitespace().collect::<Vec<_>>().as_slice(){
                ["stats"]=>eprintln!("{:?}",gateway.stats()),
                ["status"]=>eprintln!("revision={} target={} sessions={:?}",gateway.config().revision,gateway.config().target,gateway.sessions()),
                args @ ["rollout" | "split" | "cutover", ..] => match rollout_command(&gateway, args) {
                    Ok(report)=>eprintln!("{report}"),
                    Err(e)=>eprintln!("control: {e}"),
                },
                ["backends", args @ ..]=>match backend_report(&gateway,args) {
                    Ok(report)=>eprint!("{report}"),
                    Err(e)=>eprintln!("control: {e}"),
                },
                [action @ ("reload" | "reload-tls")] => {
                    // Parse all identities and routing constraints before applying either change.
                    let path = path.clone();
                    let candidate = tokio::task::spawn_blocking(move || load(&path))
                        .await.map_err(io::Error::other)?;
                    let rotate = *action == "reload-tls";
                    let result = candidate.and_then(|(next, fresh)| {
                        if next.tls != settings.tls || next.backend_tls != settings.backend_tls
                            || next.admin_tls != settings.admin_tls || next.transports != settings.transports
                            || next.listen != settings.listen || next.metrics != settings.metrics
                            || next.watch != settings.watch || next.limits != settings.limits
                            || next.shutdown_timeout_secs != settings.shutdown_timeout_secs
                            || next.discovery.is_some() != settings.discovery.is_some() {
                            return Err(invalid("restart to change listeners, limits, watch or TLS paths"));
                        }
                        // Routes and identities have separate publication paths. Never
                        // switch routing as a side effect of refreshing trust roots.
                        if rotate {
                            if let Some(config)=fresh.front.as_deref().or(fresh.legacy.as_ref()) {
                                datagrams.reload(config)?;
                            }
                            if fresh.legacy.is_none() && fresh.front.is_none() && fresh.backend.is_none() && fresh.admin.is_none() {
                                return Err(invalid("no TLS policy configured"));
                            }
                            if let Some(config) = fresh.front {
                                listener.set_tls(config.clone(), handshakes, handshake)?;
                                if let Some(ws) = &ws_tls {
                                    ws.send_replace(tokio_rustls::TlsAcceptor::from(config));
                                }
                            }
                            if let Some(client) = fresh.backend {
                                gateway.set_backend_tls(client);
                            }
                            if let (Some(admin), Some(new)) = (&policies.admin, fresh.admin) {
                                admin.replace(new);
                            }
                            return Ok(());
                        }
                        if let Some(policy) = next.rollout {
                            return gateway.reload_rollout(next.routes, next.discovery, policy);
                        }
                        if gateway.split_by().is_some() {
                            return Err(invalid("retain the rollout section and use cutover to select a single version"));
                        }
                        match next.discovery {
                            Some(discovery) => gateway.reload_discovery(next.routes,discovery),
                            None => gateway.reload(next.routes),
                        }
                    });
                    match result{
                        Ok(()) if rotate => tracing::info!("reloaded TLS material for new connections"),
                        Ok(()) => tracing::info!("applied revision {}", gateway.config().revision),
                        Err(e)=>tracing::warn!(kind=?e.kind(),"reload rejected"),
                    }
                }
                _ if tasks.len() >= settings.watch.len() + 16 => tracing::warn!("control queue full"),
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
    tracing::info!(
        "admissions closed. Waiting for {} sessions",
        gateway.stats().active_sessions
    );
    let result = finish_sessions(sessions, frontends, settings.shutdown_timeout_secs).await;
    tasks.shutdown().await;
    result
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
        tracing::warn!(task=label, kind=?e.kind(), "gateway task failed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rollout_requires_explicit_connection_sampling_and_versioned_edits() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("gateway.toml");
        let config = include_str!("../../../gateway.toml");
        let policy = r#"
[rollout]
experiment = "counter-v2"
stable = ["blue"]
candidate = ["green"]
candidate_bps = 500
"#;
        std::fs::write(&file, format!("{config}{policy}"))?;
        assert!(load(&file).is_err());
        std::fs::write(&file, format!("{config}{policy}by = 'connection'\n"))?;
        let (settings, _) = load(&file)?;
        let gateway = Gateway::new(settings.routes)?.with_rollout(settings.rollout.unwrap())?;
        assert!(rollout_command(&gateway, &["rollout"])?.contains("candidate_bps=500 "));
        assert!(rollout_command(&gateway, &["split", "1", "5000"])?.contains("revision=2 "));
        for args in [
            ["cutover", "1", "stable"],
            ["cutover", "2", "unknown"],
            ["split", "2", "10001"],
        ] {
            assert!(rollout_command(&gateway, &args).is_err());
            assert_eq!(gateway.revision(), 2);
        }
        assert!(
            rollout_command(&gateway, &["cutover", "2", "candidate"])?
                .contains("candidate_bps=10000 ")
        );
        assert!(
            rollout_command(&gateway, &["cutover", "3", "stable"])?.contains("candidate_bps=0 ")
        );
        Ok(())
    }

    #[test]
    fn metrics_listener_must_be_local_and_separate_from_every_tcp_role() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("gateway.toml");
        let config = include_str!("../../../room.toml");
        for addr in [
            "0.0.0.0:7090",
            "127.0.0.1:7100",
            "127.0.0.1:7101",
            "127.0.0.1:7102",
        ] {
            std::fs::write(&file, format!("metrics = \"{addr}\"\n{config}"))?;
            assert!(
                matches!(load(&file), Err(e) if e.kind() == io::ErrorKind::InvalidInput),
                "{addr}"
            );
        }
        std::fs::write(&file, format!("metrics = \"127.0.0.1:7090\"\n{config}"))?;
        assert_eq!(load(&file)?.0.metrics, Some(([127, 0, 0, 1], 7090).into()));
        Ok(())
    }

    #[tokio::test]
    async fn backends_reports_static_routes_and_rejects_invalid_queries() -> io::Result<()> {
        let settings: Settings = toml::from_str(include_str!("../../../gateway.toml")).unwrap();
        let g = Gateway::new(settings.routes)?;
        let before = g.prometheus();
        let all = backend_report(&g, &[])?;
        let mut lines = all.lines();
        let blue = lines.next().unwrap();
        assert!(blue.starts_with("backend=\"blue\" revision=1 route=target "));
        assert!(blue.contains("capacity=100 occupied=0 free=100 eligible=true"));
        assert!(blue.contains("circuit=disabled"));
        let green = lines.next().unwrap();
        assert!(green.starts_with("backend=\"green\" revision=1 route=standby "));
        assert!(green.contains("eligible=false"));
        assert!(lines.next().is_none());
        assert_eq!(backend_report(&g, &["green"])?.trim(), green);
        for args in [&["missing"][..], &["blue", "green"]] {
            let error = backend_report(&g, args).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        }
        assert_eq!(before, g.prometheus());
        g.drain("blue", "green").await?;
        assert!(backend_report(&g, &["blue"])?.contains("eligible=false sealed=true"));
        assert!(backend_report(&g, &["green"])?.contains("route=target"));
        Ok(())
    }

    #[test]
    fn backends_distinguishes_health_from_admission() -> io::Result<()> {
        let settings: Settings = toml::from_str(include_str!("../../../gateway.toml")).unwrap();
        let discovery = toml::from_str("healthy = ['green']").unwrap();
        let g = Gateway::with_discovery(settings.routes, GatewayLimits::default(), discovery)?;
        let blue = backend_report(&g, &["blue"])?;
        assert!(blue.contains("route=unhealthy") && blue.contains("eligible=false"));
        let green = backend_report(&g, &["green"])?;
        assert!(green.contains("route=healthy") && green.contains("eligible=true"));
        assert!(green.contains("circuit=closed"));
        g.close_admissions();
        let green = backend_report(&g, &["green"])?;
        assert!(green.contains("route=healthy") && green.contains("eligible=false"));
        Ok(())
    }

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
