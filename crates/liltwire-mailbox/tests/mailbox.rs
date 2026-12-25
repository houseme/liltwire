use liltwire_economy::{Bank, Economy};
use liltwire_mailbox::{Attachment, Mail, Mailbox};
use std::io;
#[tokio::test]
async fn claim_once() -> io::Result<()> {
    let inbox = Mailbox::memory();
    let bank = Bank::memory();
    inbox
        .put_attachment(
            3,
            Attachment {
                currency: 5,
                amount: 75,
            },
        )
        .await?;
    let p = (2, 1, 42);
    let mail = Mail {
        id: 1,
        player: p,
        title: "Gift".into(),
        body: "Claim soon".into(),
        attachment: Some(3),
        created_at: 11,
        expires_at: 26,
    };
    assert!(inbox.send_mail(mail.clone(), 12).await?);
    assert!(!inbox.send_mail(mail.clone(), 13).await?);
    assert_eq!(inbox.list(p, 0, 2, 14).await?.len(), 1);
    assert!(inbox.read((1, 1, 42), 1, 15).await.is_err());
    assert!(inbox.claim((1, 1, 42), 1, 15, &bank).await.is_err());
    let (a, b) = tokio::join!(inbox.claim(p, 1, 15, &bank), inbox.claim(p, 1, 15, &bank));
    assert_eq!(a?, b?);
    assert_eq!(bank.balance(p, 5).await?, 75);
    assert!(inbox.delete(p, 1).await?);
    assert!(!inbox.send_mail(mail, 20).await?);
    assert_eq!(inbox.purge_expired(p, 26).await?, 1);
    assert!(inbox.list(p, 0, 1, 27).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn capacity_and_expiration() -> io::Result<()> {
    let inbox = Mailbox::memory();
    let p = (2, 3, 4);
    let mail = |id| Mail {
        id,
        player: p,
        title: "News".into(),
        body: String::new(),
        attachment: None,
        created_at: 3,
        expires_at: 8,
    };
    for id in 1..=128 {
        assert!(inbox.send_mail(mail(id), 4).await?)
    }
    assert_eq!(
        inbox.send_mail(mail(129), 4).await.unwrap_err().kind(),
        io::ErrorKind::StorageFull
    );
    assert_eq!(inbox.list(p, 125, 4, 4).await?.len(), 3);
    assert!(inbox.delete(p, 1).await?);
    assert!(inbox.send_mail(mail(129), 4).await?);
    assert!(!inbox.send_mail(mail(1), 4).await?);
    assert!(inbox.read(p, 2, 8).await.is_err());
    assert_eq!(inbox.purge_expired(p, 8).await?, 129);
    assert!(inbox.send_mail(mail(1), 8).await.is_err());
    Ok(())
}

#[tokio::test]
async fn reserved_gifts_survive_cleanup_and_reconcile_after_lost_response() -> io::Result<()> {
    let store = liltwire_profile::Store::memory();
    let inbox = Mailbox::new(store.clone());
    let bank = Bank::new(store.clone());
    let p = (2, 3, 4);
    inbox
        .put_attachment(
            1,
            Attachment {
                currency: 1,
                amount: 17,
            },
        )
        .await?;
    inbox
        .send_mail(
            Mail {
                id: 2,
                player: p,
                title: "Gift".into(),
                body: String::new(),
                attachment: Some(1),
                created_at: 3,
                expires_at: 8,
            },
            4,
        )
        .await?;
    store
        .update(
            "mail:2:3:4",
            |(entries, _): &mut (
                std::collections::BTreeMap<u64, liltwire_mailbox::Message>,
                std::collections::BTreeMap<u64, u64>,
            )| {
                entries.get_mut(&2).unwrap().claim = liltwire_mailbox::Claim::Pending;
                Ok(())
            },
        )
        .await?;
    let id = bank
        .credit(p, 1, 17, "mail:2:3:4:2", "mail")
        .await?
        .operation_id;
    assert_eq!(inbox.purge_expired(p, 8).await?, 0);
    assert_eq!(Mailbox::new(store).claim(p, 2, 9, &bank).await?, id);
    assert_eq!(bank.balance(p, 1).await?, 17);
    assert_eq!(inbox.purge_expired(p, 10).await?, 1);
    Ok(())
}

#[tokio::test]
async fn retired_mail_is_not_redelivered_and_gift_cannot_be_replaced() -> io::Result<()> {
    let inbox = Mailbox::memory();
    let bank = Bank::memory();
    let player = (1, 2, 3);
    inbox
        .put_attachment(
            4,
            Attachment {
                currency: 2,
                amount: 1,
            },
        )
        .await?;
    let mail = Mail {
        id: 8,
        player,
        title: "Thanks".into(),
        body: String::new(),
        attachment: Some(4),
        created_at: 1,
        expires_at: 10,
    };
    inbox.send_mail(mail.clone(), 2).await?;
    assert!(
        inbox
            .put_attachment(
                4,
                Attachment {
                    currency: 2,
                    amount: 99
                }
            )
            .await
            .is_err()
    );
    assert!(inbox.delete(player, 8).await.is_err());
    inbox.claim(player, 8, 3, &bank).await?;
    assert!(inbox.delete(player, 8).await?);
    assert!(!inbox.send_mail(mail.clone(), 9).await?);
    assert!(inbox.list(player, 0, 4, 9).await?.is_empty());
    assert_eq!(inbox.purge_expired(player, 10).await?, 1);
    assert!(inbox.send_mail(mail, 10).await.is_err());
    assert_eq!(bank.balance(player, 2).await?, 1);
    Ok(())
}

#[tokio::test]
async fn reconcile_pages_only_retry_reserved_gifts_and_isolate_ledger_conflicts() -> io::Result<()>
{
    use liltwire_mailbox::{Claim, Message};
    use std::collections::BTreeMap;

    let store = liltwire_profile::Store::memory();
    let inbox = Mailbox::new(store.clone());
    let bank = Bank::new(store.clone());
    let player = (2, 3, 4);
    inbox
        .put_attachment(
            1,
            Attachment {
                currency: 1,
                amount: 17,
            },
        )
        .await?;
    for id in 1..=5 {
        inbox
            .send_mail(
                Mail {
                    id,
                    player,
                    title: "Gift".into(),
                    body: String::new(),
                    attachment: Some(1),
                    created_at: 1,
                    expires_at: if id == 1 { 99 } else { 10 },
                },
                2,
            )
            .await?;
    }
    inbox.claim(player, 5, 3, &bank).await?;
    // A durable reservation can precede a lost response or even the credit itself.
    store
        .update(
            "mail:2:3:4",
            |(entries, _): &mut (BTreeMap<u64, Message>, BTreeMap<u64, u64>)| {
                for id in 2..=4 {
                    entries.get_mut(&id).unwrap().claim = Claim::Pending;
                }
                Ok(())
            },
        )
        .await?;
    let original = bank
        .credit(player, 1, 17, "mail:2:3:4:2", "mail")
        .await?
        .operation_id;
    bank.credit(player, 1, 1, "mail:2:3:4:3", "conflict")
        .await?;
    assert_eq!(inbox.purge_expired(player, 10).await?, 1);
    let inbox = Mailbox::new(store);
    assert!(inbox.reconcile_pending(player, 0, 0, &bank).await.is_err());
    assert!(
        inbox
            .reconcile_pending((1, 3, 4), 0, 4, &bank)
            .await?
            .is_empty()
    );
    let first = inbox.reconcile_pending(player, 0, 1, &bank).await?;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].mail_id, 2);
    assert_eq!(first[0].result.as_ref().unwrap(), &original);
    let last = inbox.reconcile_pending(player, 2, 4, &bank).await?;
    assert_eq!(last.len(), 2);
    assert_eq!(last[0].mail_id, 3);
    assert_eq!(
        last[0].result.as_ref().unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    assert!(last[1].result.is_ok());
    assert_eq!(bank.balance(player, 1).await?, 52);
    assert_eq!(inbox.reconcile_pending(player, 0, 4, &bank).await?.len(), 1);
    assert_eq!(inbox.purge_expired(player, 11).await?, 2);
    let page = inbox.list(player, 0, 4, 12).await?;
    assert_eq!(page[0].claim, Claim::Available);
    assert_eq!(page[1].claim, Claim::Pending);
    Ok(())
}

#[tokio::test]
async fn recovery_directory_is_paged_scoped_and_only_tracks_attached_mail() -> io::Result<()> {
    let store = liltwire_profile::Store::memory();
    let m = Mailbox::indexed(store.clone());
    m.put_attachment(
        1,
        Attachment {
            currency: 1,
            amount: 2,
        },
    )
    .await?;
    for user in [1, 65, 129] {
        m.send_mail(
            Mail {
                id: 1,
                player: (1, 2, user),
                title: "Gift".into(),
                body: String::new(),
                attachment: (user != 65).then_some(1),
                created_at: 1,
                expires_at: 3,
            },
            2,
        )
        .await?;
    }
    let m = Mailbox::indexed(store);
    assert_eq!(m.recovery_players(1, None, 1).await?, [(1, 2, 1)]);
    assert_eq!(
        m.recovery_players(1, Some((1, 2, 1)), 10).await?,
        [(1, 2, 129)]
    );
    assert!(m.recovery_players(64, None, 1).await.is_err());
    assert!(m.recovery_players(1, None, 65).await.is_err());
    Ok(())
}
