// Version-one declarations are intentionally independent of today's World.
impl Route for Inspect {
    const ID: u16 = 1;
    const NAME: &'static str = "room.inspect";
    type Request = ();
    type Response = u64;
}
#[derive(Serialize, Deserialize)]
struct Notice {
    value: u32,
}
impl Event for Notice {
    const ID: u16 = 2;
}
