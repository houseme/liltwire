//! Accept local clients directly in the process that owns the encounter.
#[tokio::main]
async fn main() -> std::io::Result<()> {
    liltwire_app::observability::run("monolith", coop_game::run(true)).await
}
