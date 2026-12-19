//! Run only the simulation and the trusted backend listener for a split deployment.
#[tokio::main]
async fn main() -> std::io::Result<()> {
    liltwire_app::observability::run("world", coop_game::run(false)).await
}
