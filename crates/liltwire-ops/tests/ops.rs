use async_trait::async_trait;
use liltwire_economy::{Bank, Economy};
use liltwire_moderation::ModerationService;
use liltwire_ops::*;
use liltwire_profile::{ProfileStore, Store};
use std::{io, net::SocketAddr, sync::Arc};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

struct Host;
#[async_trait]
impl HostActions for Host {
    async fn perform(&self, _: &AuditRecord, _: &Action) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
}
async fn post(addr: SocketAddr, auth: &str, cmd: &Command) -> io::Result<(u16, String)> {
    let mut s = TcpStream::connect(addr).await?;
    let body = serde_json::to_string(cmd)?;
    let data = format!(
        "POST /ops HTTP/1.1\r\nHost: localhost\r\nAuthorization: {auth}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(data.as_bytes()).await?;
    let mut resp = String::new();
    s.read_to_string(&mut resp).await?;
    let (head, body) = resp.split_once("\r\n\r\n").unwrap();
    Ok((head[9..12].parse().unwrap(), body.into()))
}
#[tokio::test]
async fn loopback_permission_preview_and_replay() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let bank = Arc::new(Bank::memory());
    let domains = Arc::new(Domains {
        profiles: ProfileStore::memory(),
        economy: bank.clone(),
        moderation: ModerationService::new(Store::memory()),
        host: Arc::new(Host),
    });
    let plane = Arc::new(ControlPlane::new(Store::memory(), domains, [3; 32]));
    let task = tokio::spawn(serve(listener, plane.clone(), |header| {
        Some(OperatorIdentity {
            id: 10,
            permission: match header {
                "staff" => Permission::Support,
                "root" => Permission::Admin,
                _ => return None,
            },
        })
    }));
    let player = (1, 1, 2);
    let action = |amount| Action::Reward {
        players: vec![player],
        amount,
        currency: 1,
    };
    let mut cmd = Command {
        request_id: 12,
        action: action(50),
        dry_run: false,
        confirmation: None,
    };
    assert_eq!(post(addr, "anonymous", &cmd).await?.0, 401);
    assert_eq!(post(addr, "staff", &cmd).await?.0, 403);
    assert_eq!(post(addr, "root", &cmd).await?.0, 403);
    cmd.dry_run = true;
    let (status, body) = post(addr, "root", &cmd).await?;
    assert_eq!(status, 200);
    let Reply::Preview { targets: 1, token } = serde_json::from_str(&body)? else {
        panic!("wrong preview")
    };
    assert!(plane.audit.intent(12).await?.is_none());
    assert_eq!(bank.balance(player, 1).await?, 0);
    cmd.confirmation = Some(token);
    cmd.dry_run = false;
    cmd.action = action(100);
    assert_eq!(post(addr, "root", &cmd).await?.0, 403);
    cmd.action = action(50);
    let first = post(addr, "root", &cmd).await?;
    assert_eq!(first.0, 200);
    assert_eq!(post(addr, "root", &cmd).await?, first);
    assert_eq!(bank.balance(player, 1).await?, 50);
    assert_eq!(plane.audit.intent(12).await?.unwrap().operator, 10);
    assert_eq!(plane.audit.outcome(12).await?.unwrap().affected, 1);
    cmd.action = Action::Mail {
        player,
        template: 3,
    };
    assert_eq!(post(addr, "root", &cmd).await?.0, 409);
    cmd.request_id = 13;
    assert_eq!(post(addr, "staff", &cmd).await?.0, 503);
    assert!(plane.audit.first_failure(13).await?.is_some());
    assert!(plane.audit.outcome(13).await?.is_none());
    task.abort();
    Ok(())
}

#[tokio::test]
async fn preview_is_bound_to_both_operator_and_request() -> io::Result<()> {
    let bank = Arc::new(Bank::memory());
    let plane = ControlPlane::new(
        Store::memory(),
        Arc::new(Domains {
            profiles: ProfileStore::memory(),
            economy: bank.clone(),
            moderation: ModerationService::new(Store::memory()),
            host: Arc::new(Host),
        }),
        [1; 32],
    );
    let actor = |id| OperatorIdentity {
        id,
        permission: Permission::Admin,
    };
    let make = |request_id, confirmation: Option<Confirmation>| Command {
        request_id,
        action: Action::Reward {
            players: vec![(1, 1, 1)],
            currency: 1,
            amount: 5,
        },
        dry_run: confirmation.is_none(),
        confirmation,
    };
    for (op, id) in [(7, 2), (8, 1)] {
        let Reply::Preview { token, .. } = plane.execute(actor(7), make(1, None)).await? else {
            panic!("expected preview")
        };
        assert_eq!(
            plane
                .execute(actor(op), make(id, Some(token)))
                .await
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        assert!(plane.audit.intent(id).await?.is_none());
    }
    assert_eq!(bank.balance((1, 1, 1), 1).await?, 0);
    Ok(())
}
