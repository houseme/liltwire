// Frozen public wire declarations for the original encounter client.
#[derive(Serialize, Deserialize)]
struct Score {
    tick: u64,
    health: u16,
}
impl Route for Inspect {
    const ID: u16 = 1;
    const NAME: &'static str = "encounter.inspect";
    type Request = ();
    type Response = Score;
}
impl Route for Hit {
    const ID: u16 = 2;
    const NAME: &'static str = "encounter.hit";
    type Request = ();
    type Response = Score;
}
