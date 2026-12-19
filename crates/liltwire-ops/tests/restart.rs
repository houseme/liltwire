#![cfg(feature = "fjall")]
use async_trait::async_trait;
use liltwire_economy::{Bank, Economy};
use liltwire_mailbox::{Attachment, Mail, Mailbox};
use liltwire_moderation::{ModerationService, PenaltyKind, Subject};
use liltwire_ops::*;
use liltwire_profile::{Profile, ProfileStore, Store};
use liltwire_storage::{Database, PoolConfig};
use liltwire_trust::{Budget, Observation, RiskStore, Rules, TrustEvaluator, checks::Visibility};
use std::{io, sync::Arc};

struct Host {
    mailbox: Mailbox,
    fail_after_delivery: bool,
}
#[async_trait]
impl HostActions for Host {
    async fn perform(&self, intent: &AuditRecord, action: &Action) -> io::Result<()> {
        match action {
            Action::Mail {
                player,
                template: 3,
            } => {
                self.mailbox
                    .send_mail(
                        Mail {
                            id: intent.request_id,
                            player: *player,
                            title: "Test award".into(),
                            body: "Thanks for playing".into(),
                            attachment: Some(42),
                            created_at: intent.started,
                            expires_at: intent.started + 3600,
                        },
                        intent.started,
                    )
                    .await?;
                if self.fail_after_delivery {
                    return Err(io::ErrorKind::TimedOut.into());
                }
                Ok(())
            }
            // Offline fixture, no active World or connected gateways to notify.
            Action::Ban { .. } => Ok(()),
            _ => Err(io::ErrorKind::Unsupported.into()),
        }
    }
}

async fn execute(plane: &ControlPlane, id: u64, action: Action) -> io::Result<()> {
    let admin = OperatorIdentity {
        id: 9,
        permission: Permission::Admin,
    };
    let cmd = Command {
        request_id: id,
        action,
        dry_run: true,
        confirmation: None,
    };
    let payload = serde_json::to_vec(&cmd)?;
    let Reply::Preview { token, .. } = plane.execute(admin, cmd).await? else {
        panic!("expected preview")
    };
    let cmd = Command {
        dry_run: false,
        confirmation: Some(token),
        ..serde_json::from_slice(&payload)?
    };
    let Reply::Applied(_) = plane.execute(admin, cmd).await? else {
        panic!("expected outcome")
    };
    Ok(())
}

#[tokio::test]
async fn recover_delivery_after_timeout_and_restore_governance() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let player = (1, 2, 3);
    let rules = Rules::new(3, 100, vec![Box::new(Visibility)])?;
    let risk = rules
        .evaluate(
            Observation {
                player,
                room: 9,
                epoch: 1,
                tick: 234,
                sequence: 20,
                inputs_in_window: 1,
                displacement: [1, 0],
                interacted: true,
                target_visible: false,
            },
            &mut Budget::new(1),
        )
        .event()
        .unwrap();
    for initial in [true, false] {
        let store =
            Store::database(Database::fjall(dir.path(), "ops", PoolConfig::default()).await?);
        let profiles = ProfileStore::new(store.clone());
        let moderation = ModerationService::new(store.clone());
        let bank = Arc::new(Bank::new(store.clone()));
        let mail = Mailbox::new(store.clone());
        let evidence = RiskStore(store.clone());
        let domains = Domains {
            profiles: profiles.clone(),
            economy: bank.clone(),
            moderation: moderation.clone(),
            host: Arc::new(Host {
                mailbox: mail.clone(),
                fail_after_delivery: initial,
            }),
        };
        let plane = ControlPlane::new(store, Arc::new(domains), [4; 32]);
        let send = Action::Mail {
            player,
            template: 3,
        };
        if initial {
            profiles
                .put_compare_and_swap(None, &Profile::new(player, 20, 1)?)
                .await?;
            execute(
                &plane,
                1,
                Action::SetLevel {
                    player,
                    expected: 1,
                    level: 4,
                },
            )
            .await?;
            evidence.record(&risk).await?;
            execute(
                &plane,
                2,
                Action::Ban {
                    account: 20,
                    reason: 3,
                    seconds: None,
                },
            )
            .await?;
            mail.put_attachment(
                42,
                Attachment {
                    currency: 7,
                    amount: 25,
                },
            )
            .await?;
            assert_eq!(
                execute(&plane, 3, send).await.unwrap_err().kind(),
                io::ErrorKind::TimedOut
            );
            assert!(plane.audit.completion(3).await?.is_none());
        } else {
            assert_eq!(
                profiles.get(player).await?.unwrap().attributes.get("level"),
                Some(&4)
            );
            assert_eq!(evidence.lookup(&risk.id()?).await?, Some(risk));
            assert!(
                moderation
                    .is_restricted(&Subject::Account(20), PenaltyKind::Ban)
                    .await?
            );
            assert!(plane.audit.completion(2).await?.is_some());
            assert!(plane.audit.first_failure(3).await?.is_some());
            execute(&plane, 3, send).await?;
            let now = plane.audit.intent(3).await?.unwrap().started;
            let receipt = mail.claim(player, 3, now, &*bank).await?;
            assert_eq!(mail.claim(player, 3, now, &*bank).await?, receipt);
            assert_eq!(bank.balance(player, 7).await?, 25);
            execute(
                &plane,
                4,
                Action::Lift {
                    account: 20,
                    penalty: 2,
                },
            )
            .await?;
            assert!(
                !moderation
                    .is_restricted(&Subject::Account(20), PenaltyKind::Ban)
                    .await?
            );
        }
    }
    Ok(())
}
