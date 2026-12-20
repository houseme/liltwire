use liltwire_economy::{Bank, Economy};
use liltwire_eventbus::{EventEnvelope, Subscriber, Uuid};
use liltwire_profile::Store;
use liltwire_progression::{Activity, Period, Progression, Rules, TaskDefinition};
use std::io;
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_and_daily_isolation() -> io::Result<()> {
    let player = (2, 3, 4);
    let service = Progression::new(
        Store::memory(),
        Rules {
            revision: 1,
            tasks: vec![TaskDefinition {
                id: 7,
                metric: 4,
                target: 2,
                period: Period::Daily,
                currency: 3,
                amount: 100,
            }],
        },
    )?;
    let event = |n, at| {
        EventEnvelope::new(
            Uuid::new_v4(),
            "game",
            n,
            at,
            &Activity {
                player,
                metric: 4,
                amount: 1,
                revision: 1,
            },
        )
    };
    let a = event(1, 86397)?;
    let b = event(2, 86398)?;
    let other = service.clone();
    let t = tokio::spawn(async move { other.consume(&b).await });
    service.consume(&a).await?;
    t.await??;
    service.consume(&a).await?;
    assert_eq!(service.query_progress(player, 7, 86399).await?.count, 2);
    service.consume(&event(3, 86400)?).await?;
    assert_eq!(service.query_progress(player, 7, 86400).await?.count, 1);
    let bank = Bank::memory();
    assert!(service.claim_reward(player, 7, 86400, &bank).await.is_err());
    let id = service.claim_reward(player, 7, 86399, &bank).await?;
    assert_eq!(id, service.claim_reward(player, 7, 86398, &bank).await?);
    assert_eq!(bank.balance(player, 3).await?, 100);
    Ok(())
}

#[tokio::test]
async fn achievements_and_week_boundaries() -> io::Result<()> {
    let player = (1, 1, 1);
    let service = Progression::new(
        Store::memory(),
        Rules {
            revision: 1,
            tasks: [
                (1, Period::Lifetime),
                (2, Period::Weekly),
                (
                    3,
                    Period::Season {
                        start: 0,
                        end: 345600,
                    },
                ),
            ]
            .into_iter()
            .map(|(id, period)| TaskDefinition {
                id,
                period,
                metric: 1,
                target: 2,
                currency: 1,
                amount: 5,
            })
            .collect(),
        },
    )?;
    let event = |sequence, at| {
        EventEnvelope::new(
            Uuid::new_v4(),
            "world",
            sequence,
            at,
            &Activity {
                player,
                metric: 1,
                amount: 1,
                revision: 1,
            },
        )
    };
    let first = event(1, 345599)?;
    service.advance_event(&first).await?;
    service.advance_event(&first).await?;
    assert!(service.evaluate_achievements(player).await?.is_empty());
    service.advance_event(&event(2, 345600)?).await?;
    assert_eq!(service.evaluate_achievements(player).await?, vec![1]);
    assert_eq!(service.query_progress(player, 2, 345600).await?.count, 1);
    assert_eq!(service.query_progress(player, 3, 345599).await?.count, 1);
    assert!(service.query_progress(player, 3, 345600).await.is_err());
    Ok(())
}

#[tokio::test]
async fn changed_reward_rules_cannot_reprice_existing_progress() -> io::Result<()> {
    let store = Store::memory();
    let player = (1, 1, 2);
    let rules = |revision, amount| Rules {
        revision,
        tasks: vec![TaskDefinition {
            id: 2,
            metric: 7,
            target: 1,
            period: Period::Lifetime,
            currency: 1,
            amount,
        }],
    };
    let old = Progression::new(store.clone(), rules(1, 10))?;
    let new = Progression::new(store, rules(2, 999))?;
    let event = EventEnvelope::new(
        Uuid::new_v4(),
        "arena",
        1,
        10,
        &Activity {
            player,
            metric: 7,
            amount: 1,
            revision: 1,
        },
    )?;
    old.advance_event(&event).await?;
    assert_eq!(
        new.advance_event(&event).await.unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    let bank = Bank::memory();
    assert!(new.claim_reward(player, 2, 10, &bank).await.is_err());
    assert_eq!(bank.balance(player, 1).await?, 0);
    old.claim_reward(player, 2, 10, &bank).await?;
    assert_eq!(bank.balance(player, 1).await?, 10);
    Ok(())
}
