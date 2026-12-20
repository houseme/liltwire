//! Apply and release a restriction.
use liltwire_moderation::{ModerationService, Penalty, PenaltyKind, Subject};
use liltwire_profile::Store;
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let service = ModerationService::with_clock(Store::memory(), || 50);
    let target = Subject::Account(9);
    let ban = Penalty {
        id: 6,
        subject: target,
        kind: PenaltyKind::Ban,
        reason_code: 3,
        issued_at: 45,
        expires_at: Some(70),
        issued_by: 1,
        incident: 15,
    };
    service.apply_penalty(ban).await?;
    assert!(service.is_restricted(&target, PenaltyKind::Ban).await?);
    // Releasing a sanction preserves history and the first operator.
    service.lift_penalty(&target, 6, 2).await?;
    assert!(!service.is_restricted(&target, PenaltyKind::Ban).await?);
    println!("history={}", service.list_penalties(&target).await?.len());
    Ok(())
}
