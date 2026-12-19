use liltwire_app::prelude::*;
use serde::{Deserialize, Serialize};

/// Stable wire identity for the request and response pair below.
pub struct Command;

/// Replace the example payload with the fields your caller can supply.
#[derive(Serialize, Deserialize)]
pub struct Request {
    /// Example input echoed back by the generated handler.
    pub value: u32,
}

/// Successful reply attributed to the authenticated account.
#[derive(Serialize, Deserialize)]
pub struct Response {
    /// Player verified by the World, independent of the request body.
    pub player: u64,
    /// Value returned by the example handler.
    pub value: u32,
}

impl Route for Command {
    const ID: u16 = __ID__;
    const NAME: &'static str = "__MODULE__.__ROUTE__";
    type Request = Request;
    type Response = Response;
}

pub(super) fn register(routes: &mut Routes) -> std::io::Result<()> {
    routes.register::<Command, _, _>(|ctx, request| async move {
        // Replace this echo with your game logic. Trust the verified context for identity.
        Ok(Response {
            player: ctx.player,
            value: request.value,
        })
    })
}

#[tokio::test]
async fn registered_command() -> std::io::Result<()> {
    let (room, owner) = Room::spawn(crate::encounter(), RoomConfig::default())?;
    let world = crate::game(room.clone(), 2)?;
    let keys = crate::keys()?;
    let mut client = world.local_client(&keys[..32]).await?;
    let response = client.call::<Command>(Request { value: 42 }).await?;
    assert_eq!(response.player, client.player());
    assert_eq!(response.value, 42);
    client.logout().await?;
    room.shutdown();
    owner.await.map_err(std::io::Error::other)?;
    Ok(())
}
