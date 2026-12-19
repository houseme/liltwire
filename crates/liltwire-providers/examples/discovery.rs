//! Monitor gateway placement decisions without opening any game sockets.
use liltwire_gateway::GatewayLimits;
use liltwire_providers::{CancellationToken, Source, Update};
use std::{io, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let path = std::env::args_os().nth(1).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a discovery TOML path",
        )
    })?;
    let source = Source::file(path);
    let timeout = Duration::from_secs(2);
    let gateway = source
        .load(timeout)
        .await?
        .gateway(GatewayLimits::default())?;
    println!("initial backends: {:?}", gateway.backend_stats(None));
    let stop = CancellationToken::new();
    // Clone this very gateway into the listener tasks in a serving application.
    let watcher = source.watch(
        gateway.clone(),
        Duration::from_secs(1),
        timeout,
        stop.clone(),
        |result| match result {
            Ok(Update::Applied(rev)) => {
                println!("revision {rev}: {:?}", gateway.backend_stats(None))
            }
            Ok(Update::Unchanged(_)) => {}
            Err(error) => eprintln!("discovery refresh failed: {error}"),
        },
    );
    tokio::pin!(watcher);
    tokio::select! {
        done = &mut watcher => done,
        signal = tokio::signal::ctrl_c() => {
            signal?;
            stop.cancel();
            watcher.await
        }
    }
}
