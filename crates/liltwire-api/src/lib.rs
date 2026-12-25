//! Bounded HTTP/1 business endpoints for a trusted local reverse proxy.
//! Authentication is delegated to the host for every request. World tickets
//! are response-only and must never be treated as HTTP session credentials.
use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Method, Request, Response, StatusCode, body::Incoming, header, server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use liltwire_gateway::identity::{Identity, LoginTicket};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{convert::Infallible, io, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    task::JoinSet,
    time::{Instant, timeout},
};

/// Stable public errors. Internal diagnostics stay within domain handlers.
#[derive(Debug, Clone, Copy)]
pub enum ApiError {
    /// Malformed input or invalid pagination.
    Invalid,
    /// Missing or invalid host session.
    Unauthorized,
    /// Operation outside the verified scope.
    Denied,
    /// Unknown route or missing resource.
    Missing,
    /// Request conflicts with persisted state.
    Conflict,
    /// Body exceeded 32 KiB.
    TooLarge,
    /// Connection admission quota exhausted.
    RateLimited,
    /// Dispatch deadline elapsed, reconcile writes before retry.
    Timeout,
    /// Dependency temporarily unavailable.
    Unavailable,
}

/// A JSON result or a stable public error.
pub type ApiResponse = Result<Value, ApiError>;

/// Identity resolved by the host for a selected character and room.
#[derive(Clone, Copy)]
pub struct Session {
    /// Verified account, scope, character and revocation generation.
    pub identity: Identity,
    /// Last applied command from authoritative game state.
    pub last_sequence: u64,
}

/// Validate the protected host session, current account generation, character
/// ownership, room membership and penalties on every call. Deny on failure.
#[async_trait]
pub trait Authorize: Send + Sync {
    /// Resolve a host session without consuming a World login grant.
    async fn authorize(&self, bearer: &str) -> Result<Session, ApiError>;
}

/// Implement using the same services as the corresponding World routes.
#[async_trait]
pub trait Router: Authorize {
    /// Issue a fresh, single-use ticket for the authorized World.
    async fn login(&self, session: Session) -> Result<LoginTicket, ApiError>;
    /// Return the public fields of the selected character.
    async fn profile(&self, identity: Identity) -> ApiResponse;
    /// Read a bounded, zero-based page from an authorized season.
    async fn leaderboard(
        &self,
        identity: Identity,
        season: u64,
        offset: usize,
        limit: usize,
    ) -> ApiResponse;
    /// The immutable mail ID doubles as an idempotency key within the player's inbox.
    async fn claim(&self, identity: Identity, mail_id: u64) -> ApiResponse;
    /// List up to four visible messages after an exclusive ID cursor.
    /// Inbox management is opt-in for existing routers.
    async fn list_mail(&self, _identity: Identity, _after: u64, _limit: u8) -> ApiResponse {
        Err(ApiError::Missing)
    }
    /// Mark one message as read and return its current view.
    async fn read_mail(&self, _identity: Identity, _mail_id: u64) -> ApiResponse {
        Err(ApiError::Missing)
    }
    /// Delete a message only after any attached reward is confirmed.
    async fn delete_mail(&self, _identity: Identity, _mail_id: u64) -> ApiResponse {
        Err(ApiError::Missing)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    season: u64,
    offset: usize,
    limit: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MailPage {
    after: u64,
    limit: u8,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MailRequest {
    mail_id: u64,
}

async fn dispatch(service: &dyn Router, request: Request<Incoming>) -> ApiResponse {
    use ApiError::*;
    let (parts, body) = request.into_parts();
    if parts.uri.query().is_some() || parts.headers.contains_key(header::ORIGIN) {
        return Err(Denied);
    }
    let auth = parts.headers.get_all(header::AUTHORIZATION);
    let token = auth
        .iter()
        .next()
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .filter(|s| {
            !s.is_empty()
                && s.len() <= 4096
                && s.bytes().all(|c| c.is_ascii_graphic())
                && auth.iter().count() == 1
        })
        .ok_or(Unauthorized)?;
    let session = service.authorize(token).await?;
    let id = session.identity;
    id.validate().map_err(|_| Denied)?;
    let bytes = Limited::new(body, 32 * 1024)
        .collect()
        .await
        .map_err(|e| {
            if e.is::<http_body_util::LengthLimitError>() {
                TooLarge
            } else {
                Invalid
            }
        })?
        .to_bytes();
    match (parts.method, parts.uri.path()) {
        (Method::POST, "/login") if bytes.is_empty() => {
            let ticket = service.login(session).await?;
            Ok(json!({"ticket":ticket.as_bytes()}))
        }
        (Method::GET, "/profile") if bytes.is_empty() => service.profile(id).await,
        (Method::POST, "/leaderboard") => {
            let p: Page = serde_json::from_slice(&bytes).map_err(|_| Invalid)?;
            if p.season == 0
                || !(1..=100).contains(&p.limit)
                || p.offset.checked_add(p.limit).is_none()
            {
                return Err(Invalid);
            }
            service.leaderboard(id, p.season, p.offset, p.limit).await
        }
        (Method::POST, "/mail/list") => {
            let p: MailPage = serde_json::from_slice(&bytes).map_err(|_| Invalid)?;
            if !(1..=4).contains(&p.limit) {
                return Err(Invalid);
            }
            service.list_mail(id, p.after, p.limit).await
        }
        (Method::POST, "/mail/claim") => service.claim(id, mail_id(&bytes, &parts.headers)?).await,
        (Method::POST, "/mail/read") => {
            service
                .read_mail(id, mail_id(&bytes, &parts.headers)?)
                .await
        }
        (Method::POST, "/mail/delete") => {
            service
                .delete_mail(id, mail_id(&bytes, &parts.headers)?)
                .await
        }
        (Method::GET, "/profile") | (Method::POST, "/login") => Err(Invalid),
        _ => Err(Missing),
    }
}

fn mail_id(bytes: &[u8], headers: &hyper::HeaderMap) -> Result<u64, ApiError> {
    let MailRequest { mail_id } = serde_json::from_slice(bytes).map_err(|_| ApiError::Invalid)?;
    let mut ids = headers.get_all("x-request-id").iter();
    if mail_id == 0
        || ids.next().and_then(|v| v.to_str().ok()) != Some(mail_id.to_string().as_str())
        || ids.next().is_some()
    {
        return Err(ApiError::Invalid);
    }
    Ok(mail_id)
}

fn response(result: ApiResponse) -> Response<Full<Bytes>> {
    use ApiError::*;
    let (status, body) = match result {
        Ok(value) => (StatusCode::OK, value),
        Err(err) => {
            let (status, code) = match err {
                Invalid => (StatusCode::BAD_REQUEST, "invalid"),
                Unauthorized => (StatusCode::UNAUTHORIZED, "unauthorized"),
                Denied => (StatusCode::FORBIDDEN, "denied"),
                Missing => (StatusCode::NOT_FOUND, "not_found"),
                Conflict => (StatusCode::CONFLICT, "conflict"),
                TooLarge => (StatusCode::PAYLOAD_TOO_LARGE, "too_large"),
                RateLimited => (StatusCode::TOO_MANY_REQUESTS, "rate_limited"),
                Timeout => (StatusCode::GATEWAY_TIMEOUT, "timeout"),
                Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
            };
            (
                status,
                json!({"code":code,"message":status.canonical_reason().unwrap_or("Error")}),
            )
        }
    };
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Full::new(Bytes::from(body.to_string())))
        .expect("static headers")
}

/// Fixed one-second global admission window and a hard connection limit.
/// Apply per-client quotas at the trusted proxy before forwarding.
pub struct ApiServer {
    /// Maximum simultaneous connections, including slow readers.
    pub max_connections: usize,
    /// Global accepts per fixed one-second window.
    pub requests_per_second: u32,
}

impl Default for ApiServer {
    fn default() -> Self {
        Self {
            max_connections: 64,
            requests_per_second: 256,
        }
    }
}

impl ApiServer {
    /// Drop this future to close the listener and cancel outstanding requests.
    pub async fn serve(self, listener: TcpListener, service: Arc<dyn Router>) -> io::Result<()> {
        if self.max_connections == 0
            || self.requests_per_second == 0
            || !listener.local_addr()?.ip().is_loopback()
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut workers = JoinSet::new();
        let mut start = Instant::now();
        let mut left = self.requests_per_second;
        loop {
            let (stream, _) = tokio::select! {
                Some(_) = workers.join_next() => continue,
                accepted = listener.accept(), if workers.len() < self.max_connections => accepted?,
            };
            let now = Instant::now();
            if now.duration_since(start) >= Duration::from_secs(1) {
                start = now;
                left = self.requests_per_second;
            }
            let allowed = left > 0;
            left = left.saturating_sub(1);
            let service = service.clone();
            workers.spawn(async move {
                let handler = service_fn(move |req| {
                    let service = service.clone();
                    async move {
                        let result = if allowed {
                            tokio::time::timeout_at(
                                now + Duration::from_millis(4900),
                                dispatch(&*service, req),
                            )
                            .await
                            .unwrap_or(Err(ApiError::Timeout))
                        } else {
                            Err(ApiError::RateLimited)
                        };
                        Ok::<_, Infallible>(response(result))
                    }
                });
                let conn = http1::Builder::new()
                    .keep_alive(false)
                    .max_buf_size(8192)
                    .serve_connection(TokioIo::new(stream), handler);
                let _ = timeout(Duration::from_secs(5), conn).await;
            });
        }
    }
}
