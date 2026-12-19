#![cfg(feature = "identity")]

use liltwire_app::{
    login::GameAdmission,
    prelude::*,
    providers::{
        ProviderError, ProviderResult, StoreResult, async_trait,
        identity::{
            GuestCredential, GuestProvider, IdentityBindingStore, IdentityRegistry,
            IdentityService, Principal, VerifiedIdentity,
        },
    },
};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};

const ACCOUNT: Principal = Principal {
    account_id: 42,
    generation: 3,
};
const ROOM: u64 = 19;
const TTL: Duration = Duration::from_secs(30);

#[derive(Default)]
struct Accounts(AtomicUsize);

#[async_trait]
impl IdentityBindingStore for Accounts {
    async fn find_account(&self, identity: &VerifiedIdentity) -> StoreResult<Option<Principal>> {
        self.0.fetch_add(1, Relaxed);
        assert_eq!(identity.provider.as_str(), "guest");
        Ok((identity.subject == "known").then_some(ACCOUNT))
    }

    async fn create_account(&self, _: VerifiedIdentity) -> StoreResult<Principal> {
        panic!("login must never register an account")
    }

    async fn link(&self, _: Principal, _: VerifiedIdentity) -> StoreResult<()> {
        panic!("login must never link an account")
    }
}

struct Profile;

impl Route for Profile {
    const ID: u16 = 1;
    const NAME: &'static str = "profile";
    type Request = ();
    type Response = (u64, u64, u64);
}

impl Module for Profile {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Profile, _, _>(|ctx, ()| async move {
            Ok((ctx.player, ctx.room, ctx.sequence))
        })
    }
}

async fn authorize(account: Principal, room: u64) -> ProviderResult<GameAdmission> {
    if account != ACCOUNT || room != ROOM {
        return Err(ProviderError::InvalidCredentials);
    }
    Ok(GameAdmission {
        user_id: 7,
        region_id: 1,
        realm_id: 1,
        last_sequence: 29,
    })
}

fn world(room: u64) -> io::Result<World> {
    World::ticketed(
        room,
        TicketPolicy {
            login_ttl: TTL,
            ..Default::default()
        },
    )
    .mount(Profile)?
    .build(1, TTL)
}

#[tokio::test]
async fn guest_login_resolves_once_and_only_admits_the_authorized_room()
-> Result<(), Box<dyn std::error::Error>> {
    let accounts = Arc::new(Accounts::default());
    let guest = GuestProvider::new([7; 32])?;
    let token = guest.issue("known", TTL)?;
    let unknown = guest.issue("unbound", TTL)?;
    let registry = Arc::new(IdentityRegistry::new());
    registry.register(guest)?;
    let service = IdentityService::new(registry, accounts.clone());
    let game = world(ROOM)?;
    let other = world(99)?;
    let legacy = World::builder(ROOM, |_| panic!())
        .mount(Profile)?
        .build(1, TTL)?;
    assert!(matches!(
        legacy
            .provider_login(&service, "guest", GuestCredential::new(&token), authorize)
            .await,
        Err(ProviderError::Unsupported)
    ));
    for invalid in ["bad signature", unknown.as_str()] {
        let result = game
            .provider_login(
                &service,
                "guest",
                GuestCredential::new(invalid),
                async |_, _| panic!("no account to authorize"),
            )
            .await;
        assert!(matches!(result, Err(ProviderError::InvalidCredentials)));
    }
    assert_eq!(accounts.0.load(Relaxed), 1);
    let (principal, ticket) = game
        .provider_login(&service, "guest", GuestCredential::new(&token), authorize)
        .await?;
    assert_eq!(principal, ACCOUNT);
    assert!(game.local_client(token.as_bytes()).await.is_err());
    assert!(other.local_client(ticket.as_bytes()).await.is_err());
    let mut client = game.local_client(ticket.as_bytes()).await?;
    assert_eq!(client.call::<Profile>(()).await?, (7, ROOM, 30));
    client.logout().await?;
    assert!(game.local_client(ticket.as_bytes()).await.is_err());
    let next = game.issue_for_principal(principal, authorize).await?;
    game.local_client(next.as_bytes()).await?.logout().await?;
    assert_eq!(accounts.0.load(Relaxed), 2);
    let pending = game.issue_for_principal(principal, authorize).await?;
    game.revoke_before(42, 4)?;
    assert!(game.local_client(pending.as_bytes()).await.is_err());
    assert!(matches!(
        game.issue_for_principal(principal, authorize).await,
        Err(ProviderError::InvalidCredentials)
    ));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn expired_tickets_free_capacity_and_policy_denials_never_reserve_a_slot()
-> Result<(), Box<dyn std::error::Error>> {
    let game = world(ROOM)?;
    let other = world(99)?;
    assert!(other.issue_for_principal(ACCOUNT, authorize).await.is_err());
    let mut account = ACCOUNT;
    account.generation -= 1;
    assert!(game.issue_for_principal(account, authorize).await.is_err());
    account.generation = 0;
    assert!(
        game.issue_for_principal(account, async |_, _| panic!())
            .await
            .is_err()
    );
    assert!(
        game.issue_for_principal(ACCOUNT, async |p, r| {
            Ok(GameAdmission {
                realm_id: 2,
                ..authorize(p, r).await?
            })
        })
        .await
        .is_err()
    );

    let expired = game.issue_for_principal(ACCOUNT, authorize).await?;
    assert!(matches!(
        game.clone().issue_for_principal(ACCOUNT, authorize).await,
        Err(ProviderError::Unavailable)
    ));
    tokio::time::advance(TTL).await;
    let fresh = game.issue_for_principal(ACCOUNT, authorize).await?;
    assert!(game.local_client(expired.as_bytes()).await.is_err());
    game.local_client(fresh.as_bytes()).await?.logout().await?;
    Ok(())
}

#[tokio::test]
async fn only_one_concurrent_login_can_redeem_a_ticket() -> Result<(), Box<dyn std::error::Error>> {
    let game = world(ROOM)?;
    let ticket = game.issue_for_principal(ACCOUNT, authorize).await?;
    let (first, second) = tokio::join!(
        game.local_client(ticket.as_bytes()),
        game.local_client(ticket.as_bytes())
    );
    assert_ne!(first.is_ok(), second.is_ok());
    first.or(second)?.logout().await?;
    assert!(game.local_client(ticket.as_bytes()).await.is_err());
    Ok(())
}
