//! A ticketed session with one successful and one rejected command.
//! Set LILTWIRE_OTLP_ENDPOINT to export the three signals to a local collector.
use liltwire_app::{
    observability::{self, metrics},
    prelude::*,
};
use std::{io, time::Duration};

struct Ready;
impl Route for Ready {
    const ID: u16 = 40;
    const NAME: &'static str = "party.ready";
    type Request = bool;
    type Response = ();
}

struct Party(metrics::Counter);

impl Module for Party {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Ready, _, _>(move |_, ready| {
            if ready {
                self.0.increment(1);
                tracing::info!("ready accepted");
            }
            std::future::ready(if ready { Ok(()) } else { Err(Failure::Invalid) })
        })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    observability::run("example-world", async {
        // Bind after initialization. Keep stable, low-cardinality labels.
        let party = Party(metrics::counter!("game.ready","mode"=>"duo"));
        let world = World::ticketed(1, TicketPolicy::default())
            .mount(party)?
            .build(2, Duration::from_secs(5))?;
        let identity = Identity {
            region_id: 1,
            realm_id: 1,
            user_id: 7,
            account_id: 8,
            generation: 1,
        };
        let ticket = world.issue_login(identity, 0)?;
        let mut client = world.local_client(ticket.as_bytes()).await?;
        client.call::<Ready>(true).await?;
        assert!(client.call::<Ready>(false).await.is_err());
        client.logout().await?;
        world.stop().await?;
        let mut output = String::new();
        observability::append_metrics(&mut output);
        print!("{output}");
        Ok(())
    })
    .await
}
