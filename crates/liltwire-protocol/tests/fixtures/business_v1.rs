// Last released declarations before the addition of inbox management.
#[derive(Serialize, Deserialize)]
struct ProfileView {
    player: u64,
    revision: u64,
}
#[derive(Serialize, Deserialize)]
struct ScoreView {
    player: (u32,u32,u64),
    score:i64,
}
impl Route for GetProfile {
    const ID: u16 = 60001;
    const NAME: &'static str = "profile.get";
    type Request = ();
    type Response = ProfileView;
}
impl Route for ClaimMail {
    const ID: u16 = 60002;
    const NAME: &'static str = "mail.claim";
    type Request = u64;
    type Response = u64;
}
impl Route for Scores {
    const ID: u16 = 60003;
    const NAME: &'static str = "leaderboard.page";
    type Request = (u64, u32, u16);
    type Response = Vec<ScoreView>;
}
