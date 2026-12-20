//! Serve a loopback profile request.
use liltwire_api::{ApiError, ApiResponse, ApiServer, Authorize, Router, Session};
use liltwire_gateway::identity::{Identity, LoginTicket};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
// This process-local fixture exposes only GET /profile.
struct Local;
#[async_trait::async_trait]
impl Authorize for Local {
    async fn authorize(&self, bearer: &str) -> Result<Session, ApiError> {
        if bearer != "local-example" {
            return Err(ApiError::Unauthorized);
        }
        Ok(Session {
            identity: Identity {
                user_id: 7,
                region_id: 1,
                realm_id: 2,
                account_id: 9,
                generation: 1,
            },
            last_sequence: 0,
        })
    }
}
#[async_trait::async_trait]
impl Router for Local {
    async fn profile(&self, id: Identity) -> ApiResponse {
        Ok(serde_json::json!({"player":id.user_id}))
    }
    async fn login(&self, _: Session) -> Result<LoginTicket, ApiError> {
        Err(ApiError::Denied)
    }
    async fn leaderboard(&self, _: Identity, _: u64, _: usize, _: usize) -> ApiResponse {
        Err(ApiError::Denied)
    }
    async fn claim(&self, _: Identity, _: u64) -> ApiResponse {
        Err(ApiError::Denied)
    }
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(ApiServer::default().serve(listener, Arc::new(Local)));
    let mut client = TcpStream::connect(addr).await?;
    client.write_all(b"GET /profile HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer local-example\r\n\r\n").await?;
    let mut reply = String::new();
    tokio::time::timeout(Duration::from_secs(6), client.read_to_string(&mut reply)).await??;
    assert!(reply.starts_with("HTTP/1.1 200 "));
    assert_eq!(reply.split_once("\r\n\r\n").unwrap().1, r#"{"player":7}"#);
    server.abort();
    println!("GET /profile 200");
    Ok(())
}
