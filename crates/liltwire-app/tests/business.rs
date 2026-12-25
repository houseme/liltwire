#![cfg(feature = "profile")]
use liltwire_app::{
    WorldBuilder,
    business::GetProfile,
    prelude::*,
    profile::{Profile, ProfileStore},
};
use std::{io, time::Duration};

const ID: Identity = Identity {
    account_id: 9,
    user_id: 7,
    region_id: 1,
    realm_id: 2,
    generation: 1,
};
const PLAYER: (u32, u32, u64) = (1, 2, 7);

async fn profiles() -> io::Result<ProfileStore> {
    let profiles = ProfileStore::memory();
    assert!(
        profiles
            .put_compare_and_swap(None, &Profile::new(PLAYER, 9, 1)?)
            .await?
    );
    Ok(profiles)
}

fn world() -> WorldBuilder {
    World::ticketed(
        1,
        TicketPolicy {
            realm_id: 2,
            ..Default::default()
        },
    )
}

#[tokio::test]
async fn profile_read_requires_the_bound_account() -> io::Result<()> {
    let w = world()
        .mount(profiles().await?)?
        .build(4, Duration::from_secs(5))?;
    let wrong = w.issue_login(
        Identity {
            account_id: 8,
            ..ID
        },
        0,
    )?;
    let mut c = w.local_client(wrong.as_bytes()).await?;
    assert!(c.call::<GetProfile>(()).await.is_err());
    c.logout().await?;
    let mut c = w.local_client(w.issue_login(ID, 0)?.as_bytes()).await?;
    assert_eq!(c.call::<GetProfile>(()).await?.player, 7);
    c.logout().await
}

#[cfg(feature = "moderation")]
#[tokio::test]
async fn sanctions_block_pending_logins_and_resumes_until_lifted() -> io::Result<()> {
    use liltwire_app::{moderation::*, profile::Store};
    use std::sync::Arc;
    let m = Arc::new(ModerationService::with_clock(Store::memory(), || 42));
    let w = world()
        .moderation(m.clone())?
        .mount(profiles().await?)?
        .build(4, Duration::from_secs(5))?;
    let c = w.local_client(w.issue_login(ID, 0)?.as_bytes()).await?;
    let resume = c.disconnect();
    let pending = w.issue_login(ID, 1)?;
    let subject = Subject::Account(9);
    m.apply_penalty(Penalty {
        id: 1,
        subject,
        kind: PenaltyKind::Ban,
        reason_code: 3,
        issued_at: 42,
        expires_at: None,
        issued_by: 1,
        incident: 8,
    })
    .await?;
    assert!(Client::resume(w.local_stream()?, resume).await.is_err());
    assert!(w.local_client(pending.as_bytes()).await.is_err());
    m.lift_penalty(&subject, 1, 2).await?;
    w.local_client(pending.as_bytes()).await?.logout().await
}

#[cfg(feature = "api")]
mod http {
    use super::*;
    use liltwire_app::{
        api::*,
        business::*,
        economy::Bank,
        leaderboard::{Leaderboard, ScoreEntry, Season},
        mailbox::*,
    };
    use std::sync::Arc;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };
    struct Host;
    #[async_trait::async_trait]
    impl Authorize for Host {
        async fn authorize(&self, bearer: &str) -> Result<Session, ApiError> {
            if bearer != "test-session" {
                return Err(ApiError::Denied);
            }
            Ok(Session {
                identity: ID,
                last_sequence: 0,
            })
        }
    }

    async fn post(
        addr: std::net::SocketAddr,
        path: &str,
        body: &str,
    ) -> io::Result<serde_json::Value> {
        post_status(addr, path, body, 200).await
    }

    async fn post_status(
        addr: std::net::SocketAddr,
        path: &str,
        body: &str,
        status: u16,
    ) -> io::Result<serde_json::Value> {
        let mut client = TcpStream::connect(addr).await?;
        let request = format!(
            "POST /{path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-session\r\nX-Request-Id: 8\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        client.write_all(request.as_bytes()).await?;
        let mut data = String::new();
        client.read_to_string(&mut data).await?;
        assert!(data.starts_with(&format!("HTTP/1.1 {status} ")), "{data}");
        Ok(serde_json::from_str(
            data.split_once("\r\n\r\n").unwrap().1,
        )?)
    }

    #[tokio::test]
    async fn session_to_ticket_and_concurrent_claim_use_one_receipt() -> io::Result<()> {
        let services = Arc::new(Services {
            profiles: profiles().await?,
            mailbox: Mailbox::memory(),
            economy: Arc::new(Bank::memory()),
            leaderboard: Leaderboard::memory(),
        });
        services
            .mailbox
            .put_attachment(
                1,
                Attachment {
                    currency: 1,
                    amount: 35,
                },
            )
            .await?;
        services
            .mailbox
            .send_mail(
                Mail {
                    id: 8,
                    player: PLAYER,
                    title: "First win".into(),
                    body: String::new(),
                    attachment: Some(1),
                    created_at: 1,
                    expires_at: u64::MAX,
                },
                2,
            )
            .await?;
        services
            .leaderboard
            .publish(Season {
                id: 1,
                revision: 1,
                start: 1,
                end: 99,
                currency: 1,
                rewards: vec![2],
            })
            .await?;
        services
            .leaderboard
            .submit_score(
                1,
                ScoreEntry {
                    player: PLAYER,
                    score: 21,
                    revision: 1,
                    achieved_at: 2,
                },
            )
            .await?;
        let w = world()
            .mount(services.clone())?
            .build(8, Duration::from_secs(10))?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let task = tokio::spawn(ApiServer::default().serve(
            listener,
            Arc::new(GameApi {
                auth: Host,
                world: w.clone(),
                services: services.clone(),
            }),
        ));
        let ticket: [u8; 32] =
            serde_json::from_value(post(addr, "login", "").await?["ticket"].clone())?;
        let mut client = w.local_client(&ticket).await?;
        assert_eq!(client.call::<GetProfile>(()).await?.player, 7);
        assert_eq!(client.call::<Scores>((1, 0, 10)).await?[0].score, 21);
        let board = post(addr, "leaderboard", r#"{"season":1,"offset":0,"limit":10}"#).await?;
        assert_eq!(board[0]["score"], 21);
        let page = post(addr, "mail/list", r#"{"after":0,"limit":4}"#).await?;
        assert_eq!(page[0]["mail_id"], 8);
        assert_eq!(page[0]["read"], false);
        assert_eq!(page[0]["has_attachment"], true);
        assert!(page[0].get("player").is_none());
        assert!(page[0].get("attachment").is_none());
        assert_eq!(
            page,
            serde_json::to_value(client.call::<ListMail>((0, 4)).await?)?
        );
        let marked = post(addr, "mail/read", r#"{"mail_id":8}"#).await?;
        assert!(client.call::<ListMail>((0, 1)).await?[0].read);
        assert_eq!(
            marked,
            serde_json::to_value(client.call::<ReadMail>(8).await?)?
        );
        assert_eq!(
            post_status(addr, "mail/delete", r#"{"mail_id":8}"#, 409).await?["code"],
            "conflict"
        );
        assert!(client.call::<DeleteMail>(8).await.is_err());
        let (rpc, http) = tokio::try_join!(
            client.call::<ClaimMail>(8),
            post(addr, "mail/claim", r#"{"mail_id":8}"#)
        )?;
        assert_eq!(rpc, http["operation_id"]);
        assert_eq!(post(addr, "mail/claim", r#"{"mail_id":8}"#).await?, http);
        assert_eq!(client.call::<ReadMail>(8).await?.operation_id, Some(rpc));
        assert_eq!(
            post(addr, "mail/delete", r#"{"mail_id":8}"#).await?["deleted"],
            true
        );
        assert!(!client.call::<DeleteMail>(8).await?);
        assert!(client.call::<ListMail>((0, 4)).await?.is_empty());
        post_status(addr, "mail/read", r#"{"mail_id":8}"#, 404).await?;
        assert_eq!(services.economy.balance(PLAYER, 1).await?, 35);
        client.logout().await?;
        assert!(w.local_client(&ticket).await.is_err());
        task.abort();
        w.stop().await
    }

    #[tokio::test]
    async fn mail_pages_are_bounded_and_bound_to_the_verified_owner() -> io::Result<()> {
        let services = Arc::new(Services {
            profiles: profiles().await?,
            mailbox: Mailbox::memory(),
            economy: Arc::new(Bank::memory()),
            leaderboard: Leaderboard::memory(),
        });
        for id in 1..=6 {
            services
                .mailbox
                .send_mail(
                    Mail {
                        id,
                        player: PLAYER,
                        title: "X".repeat(256),
                        body: "Y".repeat(4096),
                        attachment: None,
                        created_at: 1,
                        expires_at: if id == 2 { 3 } else { u64::MAX },
                    },
                    2,
                )
                .await?;
        }
        let w = world().mount(services)?.build(4, Duration::from_secs(5))?;
        let wrong = w.issue_login(
            Identity {
                account_id: 8,
                ..ID
            },
            0,
        )?;
        let mut other = w.local_client(wrong.as_bytes()).await?;
        assert!(other.call::<ListMail>((0, 4)).await.is_err());
        assert!(other.call::<ReadMail>(1).await.is_err());
        assert!(other.call::<DeleteMail>(1).await.is_err());
        other.logout().await?;
        let mut client = w.local_client(w.issue_login(ID, 0)?.as_bytes()).await?;
        assert!(client.call::<ListMail>((0, 5)).await.is_err());
        let first = client.call::<ListMail>((0, 4)).await?;
        assert_eq!(
            first.iter().map(|m| m.mail_id).collect::<Vec<_>>(),
            [1, 3, 4, 5]
        );
        assert!(!first[0].read);
        let last = client.call::<ListMail>((5, 4)).await?;
        assert_eq!(last.len(), 1);
        assert_eq!(last[0].mail_id, 6);
        assert!(client.call::<DeleteMail>(1).await?);
        client.logout().await?;
        w.stop().await
    }
}
