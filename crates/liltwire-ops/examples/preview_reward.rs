//! Preview and confirm an audited grant.
use liltwire_economy::{Bank, Economy};
use liltwire_moderation::ModerationService;
use liltwire_ops::{
    Action, AuditRecord, Command, ControlPlane, Domains, HostActions, OperatorIdentity, Permission,
    Reply,
};
use liltwire_profile::{ProfileStore, Store};
use std::{io, sync::Arc};
struct Offline;
#[async_trait::async_trait]
impl HostActions for Offline {
    async fn perform(&self, _: &AuditRecord, _: &Action) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let bank = Arc::new(Bank::memory());
    let domains = Domains {
        profiles: ProfileStore::memory(),
        economy: bank.clone(),
        moderation: ModerationService::new(Store::memory()),
        host: Arc::new(Offline),
    };
    // Isolated fixture. The deployed host supplies a private key and authenticated actor.
    let plane = ControlPlane::new(Store::memory(), Arc::new(domains), [1; 32]);
    let actor = OperatorIdentity {
        id: 1,
        permission: Permission::Operations,
    };
    let player = (1, 2, 7);
    let action = || Action::Reward {
        players: vec![player],
        currency: 2,
        amount: 10,
    };
    let preview = plane
        .execute(
            actor,
            Command {
                request_id: 4,
                action: action(),
                dry_run: true,
                confirmation: None,
            },
        )
        .await?;
    let Reply::Preview { targets: 1, token } = preview else {
        panic!("unexpected preview")
    };
    assert_eq!(bank.balance(player, 2).await?, 0);
    plane
        .execute(
            actor,
            Command {
                request_id: 4,
                action: action(),
                dry_run: false,
                confirmation: Some(token),
            },
        )
        .await?;
    assert_eq!(bank.balance(player, 2).await?, 10);
    println!(
        "affected={}",
        plane.audit.outcome(4).await?.unwrap().affected
    );
    Ok(())
}
