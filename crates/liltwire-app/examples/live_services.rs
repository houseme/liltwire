//! Offline integration of party membership, a durable queue, seasonal scores
//! and a simulated verified purchase. No payment provider is contacted.
use liltwire_app::{
    adapters::outbox::{MemoryOutbox, OutboxStore},
    commerce::{Product, Purchase, Shop},
    economy::{Bank, Economy},
    leaderboard::{League, ScoreEntry, Season},
    mailbox::Mailbox,
    matchmaking::{DurableQueue, MemoryRatings, RatingPolicy},
    prelude::Identity,
    profile::Store,
    providers::payment::{Money, PaymentEvent, PaymentStatus},
    social::{Channel, GroupKind, Social},
};
use std::error::Error;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let store = Store::memory();
    let social = Social::new(store.clone(), 1, 2)?;
    let player = |id| Identity {
        user_id: id,
        account_id: id,
        region_id: 1,
        realm_id: 2,
        generation: 1,
    };
    let (a, b) = (player(1), player(2));
    social.request(a, 2).await?;
    social.accept(b, 1).await?;
    let party = social.create(a, GroupKind::Party, 2).await?;
    let guild = social.create(a, GroupKind::Guild, 16).await?;
    for group in [party, guild] {
        social.invite(a, group, 2).await?;
        social.join(b, group).await?;
    }
    social
        .send(a, Channel::Group(guild), 1, "ready", 10)
        .await?;
    assert_eq!(social.messages(b, 0, 4).await?.len(), 1);
    let queue = DurableQueue::new(
        store.clone(),
        (1, 2),
        RatingPolicy {
            revision: 1,
            positions: vec![1, 2],
            tiers: vec![0],
            initial_gap: 200,
            expand_per_second: 10,
            relax_seconds: 5,
            expire_seconds: 30,
        },
        4,
        32,
    )?;
    let team = social.match_request(a, party, 1, &[1, 2]).await?;
    queue
        .enqueue(1, team, &MemoryRatings::default(), 10)
        .await?;
    let roster = queue.poll(1, 42, 11).await?.ok_or("no match")?;
    assert_eq!(queue.intents().await?, std::slice::from_ref(&roster));

    let bank = Bank::new(store.clone());
    let league = League::open(
        store.clone(),
        Season {
            id: 2,
            revision: 1,
            start: 10,
            end: 50,
            currency: 7,
            rewards: vec![30],
        },
        2,
        100,
        5,
    )
    .await?;
    for &player in &roster.members {
        league
            .submit(
                ScoreEntry {
                    player,
                    score: player.2 as i64,
                    achieved_at: 45,
                    revision: 1,
                },
                52,
            )
            .await?;
    }
    league.settle(1, 55, &bank).await?;
    let winner = league.top(1).await?[0].player;
    let mail = Mailbox::indexed(store.clone());
    let shop = Shop::new(store);
    let price = Money::new("USD", 100)?;
    shop.publish(
        Product {
            sku: 8,
            revision: 1,
            price: price.clone(),
            currency: 7,
            units: 10,
        },
        1,
    )
    .await?;
    shop.reserve(Purchase {
        order: 9,
        player: winner,
        sku: 8,
        revision: 1,
        quantity: 1,
        provider: "local".into(),
        payer: None,
        environment: Some("test".into()),
    })
    .await?;
    // Only a verified provider result can replace this offline fixture.
    let paid = PaymentEvent {
        event_id: "demo-event".into(),
        merchant_order_id: "9".into(),
        provider_order_id: "demo-charge".into(),
        original_provider_order_id: None,
        payer_id: None,
        product_id: Some("8".into()),
        quantity: 1,
        status: PaymentStatus::Succeeded,
        amount: price,
        environment: Some("test".into()),
        occurred_at: None,
    };
    shop.accept_verified("local", &paid, 60).await?;
    let outbox = MemoryOutbox::new();
    let op = shop.fulfill(9, &bank, &mail, &outbox).await?;
    assert_eq!(shop.fulfill(9, &bank, &mail, &outbox).await?, op);
    assert_eq!(bank.balance(winner, 7).await?, 40);
    assert_eq!(outbox.stats().await?.pending, 1);
    assert_eq!(mail.list(winner, 0, 4, 61).await?.len(), 1);
    println!("members=2 partitions=2 settled=1 purchases=1 notifications=1");
    Ok(())
}
