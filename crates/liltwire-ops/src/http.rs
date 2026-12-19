use super::*;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Method, Request, Response, StatusCode, body::Incoming, server::conn::http1, service::service_fn,
};
use hyper_util::rt::TokioIo;
use std::{convert::Infallible, time::Duration};
use tokio::{net::TcpListener, sync::Semaphore, time::timeout};

type HttpReply = Response<Full<Bytes>>;
fn error(code: StatusCode) -> HttpReply {
    let mut response = Response::new(Full::default());
    *response.status_mut() = code;
    response
}
async fn handle(
    request: Request<Incoming>,
    plane: &ControlPlane,
    auth: &(dyn Fn(&str) -> Option<OperatorIdentity> + Send + Sync),
) -> HttpReply {
    if request.method() != Method::POST || request.uri().path() != "/ops" {
        return error(StatusCode::NOT_FOUND);
    }
    let mut headers = request.headers().get_all("authorization").iter();
    let Some(identity) = headers
        .next()
        .and_then(|v| v.to_str().ok())
        .and_then(auth)
        .filter(|_| headers.next().is_none())
    else {
        return error(StatusCode::UNAUTHORIZED);
    };
    let Ok(body) = Limited::new(request.into_body(), 32 * 1024).collect().await else {
        return error(StatusCode::PAYLOAD_TOO_LARGE);
    };
    let Ok(cmd) = serde_json::from_slice(&body.to_bytes()) else {
        return error(StatusCode::BAD_REQUEST);
    };
    match plane.execute(identity, cmd).await {
        Ok(reply) => match serde_json::to_vec(&reply) {
            Ok(body) => {
                let mut response = Response::new(Full::new(Bytes::from(body)));
                response.headers_mut().insert(
                    "content-type",
                    hyper::header::HeaderValue::from_static("application/json"),
                );
                response.headers_mut().insert(
                    "cache-control",
                    hyper::header::HeaderValue::from_static("no-store"),
                );
                response
            }
            Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR),
        },
        Err(e) => error(match e.kind() {
            ErrorKind::PermissionDenied => StatusCode::FORBIDDEN,
            ErrorKind::InvalidInput => StatusCode::BAD_REQUEST,
            ErrorKind::NotFound => StatusCode::NOT_FOUND,
            ErrorKind::AlreadyExists => StatusCode::CONFLICT,
            _ => StatusCode::SERVICE_UNAVAILABLE,
        }),
    }
}
/// The callback verifies the Authorization header before any body is read.
/// Drop this future to stop accepting. Already accepted calls have five seconds.
pub async fn serve(
    listener: TcpListener,
    plane: Arc<ControlPlane>,
    authenticate: impl Fn(&str) -> Option<OperatorIdentity> + Send + Sync + 'static,
) -> io::Result<()> {
    if !listener.local_addr()?.ip().is_loopback() {
        return Err(ErrorKind::PermissionDenied.into());
    }
    let auth = Arc::new(authenticate);
    let slots = Arc::new(Semaphore::new(64));
    loop {
        let permit = slots
            .clone()
            .acquire_owned()
            .await
            .map_err(io::Error::other)?;
        let (stream, _) = listener.accept().await?;
        let auth = auth.clone();
        let plane = plane.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let handler = service_fn(|req| async {
                Ok::<_, Infallible>(handle(req, &plane, auth.as_ref()).await)
            });
            let connection = http1::Builder::new()
                .keep_alive(false)
                .max_buf_size(32768)
                .serve_connection(TokioIo::new(stream), handler);
            let _ = timeout(Duration::from_secs(5), connection).await;
        });
    }
}
