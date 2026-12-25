// Liltwire v1 • BLAKE3 bb62e7ea95a97ddff7f841e696db2448881f65f01a16f01bf8c16e68f7093308
pub use liltwire_app::Client;
pub mod route_1 {
#[derive(serde::Serialize, serde::Deserialize)]
pub struct Output { pub tick: u64, pub health: u16 }
pub struct Command;
impl liltwire_app::Route for Command {
const ID: u16 = 1;
const NAME: &'static str = "encounter.inspect";
type Request = ();
type Response = Output;
}
}
pub mod route_2 {
#[derive(serde::Serialize, serde::Deserialize)]
pub struct Output { pub tick: u64, pub health: u16 }
pub struct Command;
impl liltwire_app::Route for Command {
const ID: u16 = 2;
const NAME: &'static str = "encounter.hit";
type Request = ();
type Response = Output;
}
}
