use liltwire_adapters::outbox::{MemoryOutbox, OutboxStore};
use liltwire_economy::*;
use std::{
    io::{self, ErrorKind},
    time::Duration,
};
const P: Player = (1, 1, 1);
const Q: Player = (1, 2, 1);
#[tokio::test]
async fn replay_and_compensation() -> io::Result<()> {
    let b = Bank::memory();
    b.credit(P, 1, 10, "order:1", "paid").await?;
    let r = b.debit(P, 1, 4, "order:2", "purchase").await?;
    assert_eq!(r, b.debit(P, 1, 4, "order:2", "purchase").await?);
    assert_eq!(
        ErrorKind::AlreadyExists,
        b.debit(P, 1, 5, "order:2", "purchase")
            .await
            .unwrap_err()
            .kind()
    );
    assert_eq!(Some(r), b.reconcile(2).await?);
    b.credit(Q, 1, u64::MAX, "order:3", "limit").await?;
    assert!(b.transfer(P, Q, 1, 1, "order:4", "trade").await.is_err());
    assert_eq!(b.order(4).await?.unwrap().state, TransferState::Compensated);
    assert_eq!(b.balance(P, 1).await?, 6);
    assert_eq!(b.balance(Q, 1).await?, u64::MAX);
    assert!(b.debit(P, 1, 7, "order:5", "purchase").await.is_err());
    assert_eq!(b.balance(P, 1).await?, 6);
    let out = MemoryOutbox::new();
    while b.flush_one(&out).await? {}
    assert_eq!(out.stats().await?.pending, 2);
    let event = out
        .claim("worker", Duration::from_secs(5))
        .await?
        .unwrap()
        .event;
    assert_eq!(event.id, b.order(1).await?.unwrap().fulfillment_id);
    Ok(())
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_spend() -> io::Result<()> {
    let b = Bank::memory();
    b.credit(P, 1, 8, "initial", "grant").await?;
    let mut set = tokio::task::JoinSet::new();
    for i in 0..16 {
        let db = b.clone();
        set.spawn(async move { db.debit(P, 1, 1, &i.to_string(), "use").await });
    }
    let mut success = 0;
    while let Some(result) = set.join_next().await {
        match result? {
            Ok(_) => success += 1,
            Err(e) => assert_eq!(e.kind(), ErrorKind::PermissionDenied),
        }
    }
    assert_eq!(success, 8);
    assert_eq!(b.balance(P, 1).await?, 0);
    Ok(())
}
#[cfg(feature = "fjall")]
#[tokio::test]
async fn restart() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    for _ in 0..2 {
        let bank = Bank::database(
            liltwire_storage::Database::fjall(dir.path(), "economy", Default::default()).await?,
        );
        assert_eq!(bank.credit(P, 1, 50, "reward", "claim").await?.balance, 50);
        assert_eq!(bank.balance(P, 1).await?, 50);
    }
    Ok(())
}
#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires LILTWIRE_TEST_POSTGRES"]
async fn postgres() -> io::Result<()> {
    let db = liltwire_storage::Database::postgres(
        &std::env::var("LILTWIRE_TEST_POSTGRES").unwrap(),
        &format!("econ_{}", uuid::Uuid::new_v4()),
        Default::default(),
    )
    .await?;
    let b = Bank::database(db);
    b.credit(P, 1, 10, "credit", "seed").await?;
    for _ in 0..2 {
        b.transfer(P, Q, 1, 4, "sale", "trade").await?;
    }
    assert_eq!(b.balance(Q, 1).await?, 4);
    assert_eq!(b.balance(P, 1).await?, 6);
    Ok(())
}

#[tokio::test]
async fn entitlement_and_item_keys_are_separate() -> io::Result<()> {
    let b = Bank::memory();
    let r = Request {
        player: P,
        asset: AssetKind::Entitlement(1),
        action: Action::Credit,
        amount: 1,
        request_id: "plan".into(),
        reason: "paid".into(),
    };
    assert_eq!(b.apply(r.clone()).await?.balance, 1);
    assert!(
        b.apply(Request {
            request_id: "again".into(),
            ..r.clone()
        })
        .await
        .is_err()
    );
    assert_eq!(
        b.apply(Request {
            request_id: "inventory".into(),
            amount: 3,
            asset: AssetKind::Item(1),
            ..r
        })
        .await?
        .balance,
        3
    );
    assert_eq!(b.balance(P, 1).await?, 0);
    assert_eq!(b.asset_balance(P, AssetKind::Entitlement(1)).await?, 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_retries_return_the_committed_receipt() -> io::Result<()> {
    let bank = Bank::memory();
    let start = std::sync::Arc::new(tokio::sync::Barrier::new(16));
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..16 {
        let bank = bank.clone();
        let start = start.clone();
        tasks.spawn(async move {
            start.wait().await;
            bank.credit(P, 1, 5, "duplicate", "award").await
        });
    }
    while let Some(result) = tasks.join_next().await {
        let receipt = result??;
        assert_eq!((receipt.operation_id, receipt.balance), (1, 5));
        assert_eq!(bank.reconcile(receipt.operation_id).await?, Some(receipt));
    }
    assert_eq!(bank.balance(P, 1).await?, 5);
    assert!(bank.order(2).await?.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_handles_still_fence_duplicate_writes() -> io::Result<()> {
    let store = liltwire_profile::Store::memory();
    let start = std::sync::Arc::new(tokio::sync::Barrier::new(4));
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..4 {
        let bank = Bank::new(store.clone());
        let start = start.clone();
        tasks.spawn(async move {
            start.wait().await;
            for n in 1..=64 {
                let r = bank.credit(P, 1, 1, &format!("key-{n}"), "award").await?;
                assert_eq!((r.operation_id, r.balance), (n, n));
            }
            io::Result::Ok(())
        });
    }
    while let Some(t) = tasks.join_next().await {
        t??;
    }
    let reader = Bank::new(store);
    assert_eq!(reader.balance(P, 1).await?, 64);
    assert!(reader.order(65).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn rejection_survives_top_up_and_new_requests_can_succeed() -> io::Result<()> {
    let bank = Bank::memory();
    for attempt in 0..2 {
        if attempt == 1 {
            bank.credit(P, 1, 7, "seed", "trial").await?;
        }
        assert_eq!(
            bank.debit(P, 1, 7, "old", "purchase")
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::PermissionDenied
        );
    }
    assert_eq!(bank.balance(P, 1).await?, 7);
    assert_eq!(bank.debit(P, 1, 7, "fresh", "purchase").await?.balance, 0);
    assert_eq!(
        bank.order(1).await?.unwrap().state,
        TransferState::Insufficient
    );
    assert_eq!(
        bank.reconcile(1).await.unwrap_err().kind(),
        ErrorKind::PermissionDenied
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_bidirectional_transfers_conserve_total() -> io::Result<()> {
    let bank = Bank::memory();
    bank.credit(P, 1, 100, "seed-a", "start").await?;
    bank.credit(Q, 1, 100, "seed-b", "start").await?;
    let mut tasks = tokio::task::JoinSet::new();
    for id in 0..64 {
        let b = bank.clone();
        tasks.spawn(async move {
            let (from, to) = if id % 2 == 0 { (P, Q) } else { (Q, P) };
            let key = format!("swap-{id}");
            let receipt = b.transfer(from, to, 1, 1, &key, "trade").await?;
            assert_eq!(b.transfer(from, to, 1, 1, &key, "trade").await?, receipt);
            io::Result::Ok(receipt.operation_id)
        });
    }
    let mut ids = std::collections::BTreeSet::new();
    while let Some(r) = tasks.join_next().await {
        assert!(ids.insert(r??));
    }
    assert_eq!(ids.len(), 64);
    for player in [P, Q] {
        assert_eq!(bank.balance(player, 1).await?, 100);
    }
    Ok(())
}
