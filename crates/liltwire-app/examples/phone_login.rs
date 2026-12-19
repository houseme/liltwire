//! Offline example. A private in-process inbox stands in for the recipient's phone.
//! The game client only gets a single-use ticket. No SMS or HTTP request is sent.

use liltwire_app::{
    login::GameAdmission,
    prelude::*,
    providers::{
        ProviderError, ProviderResult, StoreError, StoreResult, async_trait,
        identity::{
            IdentityBindingStore, IdentityRegistry, IdentityService, PhoneCredential,
            PhoneProvider, Principal, VerifiedIdentity,
        },
        otp::{OtpConfig, OtpSender, OtpService},
    },
};
use std::{io, sync::Arc, time::Duration};
use tokio::sync::mpsc;

const PHONE: &str = "+12025550123";
const ACCOUNT: Principal = Principal {
    account_id: 41,
    generation: 2,
};

struct Inbox(mpsc::Sender<String>);

#[async_trait]
impl OtpSender for Inbox {
    async fn send_code(&self, phone: &str, code: &str, purpose: &str) -> ProviderResult<()> {
        if phone != PHONE || purpose != "login" {
            return Err(ProviderError::InvalidCredentials);
        }
        self.0
            .try_send(code.to_owned())
            .map_err(|_| ProviderError::Unavailable)
    }
}

struct Accounts;

#[async_trait]
impl IdentityBindingStore for Accounts {
    async fn find_account(&self, id: &VerifiedIdentity) -> StoreResult<Option<Principal>> {
        Ok((id.provider.as_str() == "phone" && id.subject == PHONE).then_some(ACCOUNT))
    }

    async fn create_account(&self, _: VerifiedIdentity) -> StoreResult<Principal> {
        Err(StoreError::Authentication)
    }

    async fn link(&self, _: Principal, _: VerifiedIdentity) -> StoreResult<()> {
        Err(StoreError::Authentication)
    }
}

struct Profile;
impl Route for Profile {
    const ID: u16 = 101;
    const NAME: &'static str = "profile";
    type Request = ();
    type Response = (u64, u64);
}
impl Module for Profile {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<Profile, _, _>(|ctx, ()| async move { Ok((ctx.player, ctx.room)) })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (sender, mut phone) = mpsc::channel(1);
    // Local fixture only. Use random key material from your secret store in deployment.
    let otp = OtpService::with_memory(OtpConfig::default(), vec![7; 32], Arc::new(Inbox(sender)))?;
    let registry = Arc::new(IdentityRegistry::new());
    registry.register(PhoneProvider::new(otp.clone()))?;
    let accounts = IdentityService::new(registry, Arc::new(Accounts));
    let game = World::ticketed(7, TicketPolicy::default())
        .mount(Profile)?
        .build(8, Duration::from_secs(30))?;

    let challenge = otp.issue(PHONE, "login").await?;
    let credential = PhoneCredential::new(PHONE, challenge.id, phone.try_recv()?);
    let (_, ticket) = game
        .provider_login(&accounts, "phone", credential, async |principal, room| {
            // The fixture permits one existing account to play character 42 in room 7.
            if principal != ACCOUNT || room != 7 {
                return Err(ProviderError::InvalidCredentials);
            }
            Ok(GameAdmission {
                user_id: 42,
                region_id: 1,
                realm_id: 1,
                last_sequence: 9,
            })
        })
        .await?;

    let mut client = game.local_client(ticket.as_bytes()).await?;
    let (player, room) = client.call::<Profile>(()).await?;
    println!("player={player} room={room} sequence={}", client.sequence());
    client.logout().await?;
    assert!(game.local_client(ticket.as_bytes()).await.is_err());
    game.stop().await?;
    Ok(())
}
