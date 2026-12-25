//! Forward local clients to the configured World or to a trusted discovery source.
use liltwire_app::prelude::*;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    liltwire_app::observability::run("gateway", serve()).await
}

async fn serve() -> std::io::Result<()> {
    let config = AppConfig::load("game.toml")?;
    let server = match std::env::var_os("LILTWIRE_DISCOVERY") {
        Some(path) => {
            Server::gateway_with_source(&config, liltwire_app::providers::Source::file(path))
                .await?
        }
        None => Server::gateway(&config).await?,
    };
    let mut server = coop_game::configure_listeners(server)?;
    if let Some(path) = std::env::var_os("LILTWIRE_BACKEND_TLS") {
        let client = liltwire_app::gateway::tls::ClientTls::load(path)?.build()?;
        server = server.with_backend_tls(client)?;
    }
    tracing::info!(
        "gateway={} admin={}",
        server.local_addr()?,
        server.admin_addr()?
    );
    server.run_until(liltwire_app::gateway::shutdown_signal()).await
}
