use async_trait::async_trait;
use liltwire_api::*;
use liltwire_gateway::identity::{Identity, LoginTicket, SessionRegistry, TicketPolicy};
use serde_json::json;
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

struct TestHost(SessionRegistry);
#[async_trait]
impl Authorize for TestHost {
    async fn authorize(&self, bearer: &str) -> Result<Session, ApiError> {
        if bearer != "fixture" {
            return Err(ApiError::Unauthorized);
        }
        Ok(Session {
            identity: Identity {
                region_id: 1,
                realm_id: 1,
                user_id: 7,
                account_id: 5,
                generation: 1,
            },
            last_sequence: 8,
        })
    }
}
#[async_trait]
impl Router for TestHost {
    async fn login(&self, s: Session) -> Result<LoginTicket, ApiError> {
        self.0
            .issue_login(s.identity, 1, s.last_sequence)
            .map_err(|_| ApiError::Unavailable)
    }
    async fn profile(&self, i: Identity) -> ApiResponse {
        Ok(json!(i.user_id))
    }
    async fn leaderboard(&self, _: Identity, _: u64, _: usize, _: usize) -> ApiResponse {
        Err(ApiError::Unavailable)
    }
    async fn claim(&self, id: Identity, mail: u64) -> ApiResponse {
        if mail != id.user_id {
            return Err(ApiError::Denied);
        }
        Ok(json!(mail))
    }
}

async fn serve(rate: u32) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = ApiServer {
        requests_per_second: rate,
        ..Default::default()
    };
    tokio::spawn(server.serve(
        listener,
        Arc::new(TestHost(
            SessionRegistry::ticketed(2, Duration::from_secs(10), TicketPolicy::default()).unwrap(),
        )),
    ));
    addr
}

async fn request(addr: SocketAddr, path: &str, headers: &str, body: &str, status: u16) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let packet = format!(
        "{path} HTTP/1.1\r\nHost: localhost\r\n{headers}\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(packet.as_bytes()).await.unwrap();
    let mut r = String::new();
    stream.read_to_string(&mut r).await.unwrap();
    assert!(
        r.starts_with(&format!("HTTP/1.1 {status} ")),
        "unexpected status {:?}",
        r.lines().next()
    );
    assert!(r.contains("cache-control: no-store"));
    assert!(!r.contains("fixture"));
    r.split_once("\r\n\r\n").unwrap().1.to_owned()
}
const AUTH: &str = "Authorization: Bearer fixture";
#[tokio::test]
async fn authenticates_before_dispatch_and_rejects_extra_fields() {
    let addr = serve(100).await;
    request(
        addr,
        "GET /profile",
        "Authorization: Bearer unknown",
        "",
        401,
    )
    .await;
    request(
        addr,
        "GET /profile",
        &format!("{AUTH}\r\nOrigin: https://example.com"),
        "",
        403,
    )
    .await;
    request(addr, "GET /profile?player=9", AUTH, "", 403).await;
    assert_eq!(request(addr, "GET /profile", AUTH, "", 200).await, "7");
    let result = request(addr, "POST /login", AUTH, "", 200).await;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&result).unwrap()["ticket"]
            .as_array()
            .unwrap()
            .len(),
        32
    );
    let claim = format!("{AUTH}\r\nX-Request-Id: 8");
    request(addr, "POST /mail/claim", &claim, r#"{"mail_id":8}"#, 403).await;
    request(
        addr,
        "POST /mail/claim",
        &claim,
        r#"{"mail_id":8,"player":8}"#,
        400,
    )
    .await;
    request(addr, "POST /mail/claim", &claim, r#"{"mail_id":7}"#, 400).await;
    request(addr, "POST /leaderboard", AUTH, &"x".repeat(32769), 413).await;
    let result = request(
        addr,
        "POST /leaderboard",
        AUTH,
        r#"{"season":1,"offset":0,"limit":5}"#,
        503,
    )
    .await;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&result).unwrap()["code"],
        "unavailable"
    );
}

#[tokio::test(start_paused = true)]
async fn admission_is_bounded() {
    let addr = serve(1).await;
    request(addr, "GET /profile", AUTH, "", 200).await;
    request(addr, "GET /profile", AUTH, "", 429).await;
}

#[tokio::test]
async fn pagination_and_request_ids_are_checked_before_domain_dispatch() {
    let addr = serve(20).await;
    for body in [
        r#"{"season":1,"offset":0,"limit":0}"#,
        r#"{"season":1,"offset":0,"limit":101}"#,
        r#"{"season":0,"offset":0,"limit":10}"#,
    ] {
        request(addr, "POST /leaderboard", AUTH, body, 400).await;
    }
    let headers = format!("{AUTH}\r\nX-Request-Id: 7\r\nX-Request-Id: 7");
    request(addr, "POST /mail/claim", &headers, r#"{"mail_id":7}"#, 400).await;
    request(
        addr,
        "POST /mail/claim",
        &format!("{AUTH}\r\nX-Request-Id: 7"),
        r#"{"mail_id":7}"#,
        200,
    )
    .await;
    request(addr, "GET /profile", &format!("{AUTH}\r\n{AUTH}"), "", 401).await;
}

#[tokio::test]
async fn inbox_contract_checks_paging_and_writes_even_on_legacy_routers() {
    let addr = serve(50).await;
    for body in [
        r#"{"after":0,"limit":0}"#,
        r#"{"after":0,"limit":5}"#,
        r#"{"after":0,"limit":1,"player":7}"#,
    ] {
        request(addr, "POST /mail/list", AUTH, body, 400).await;
    }
    request(
        addr,
        "POST /mail/list",
        AUTH,
        r#"{"after":0,"limit":1}"#,
        404,
    )
    .await;
    let ok = format!("{AUTH}\r\nX-Request-Id: 7");
    for path in ["POST /mail/read", "POST /mail/delete"] {
        request(addr, path, AUTH, r#"{"mail_id":7}"#, 400).await;
        request(addr, path, &ok, r#"{"mail_id":8}"#, 400).await;
        request(addr, path, &ok, r#"{"mail_id":7,"account":7}"#, 400).await;
        request(addr, path, &ok, r#"{"mail_id":7}"#, 404).await;
    }
}
