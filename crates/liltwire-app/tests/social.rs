#![cfg(feature = "social")]
use liltwire_app::{
    moderation::{ModerationService, Penalty, PenaltyKind, Subject},
    prelude::Identity,
    profile::Store,
    social::{Channel, GroupKind, Social},
};
use std::io;
fn user(n: u64) -> Identity {
    Identity {
        account_id: n,
        user_id: n,
        region_id: 1,
        realm_id: 3,
        generation: 1,
    }
}
async fn setup(store: Store) -> io::Result<()> {
    let service = Social::new(store, 1, 3)?;
    let (a, b, c) = (user(1), user(2), user(3));
    service.request(a, 2).await?;
    assert!(service.accept(c, 1).await.is_err());
    service.accept(b, 1).await?;
    assert_eq!(service.friends(a).await?, [2]);
    let party = service.create(a, GroupKind::Party, 2).await?;
    let guild = service.create(a, GroupKind::Guild, 8).await?;
    assert!(service.join(c, party).await.is_err());
    for group in [party, guild] {
        service.invite(a, group, 2).await?;
        service.join(b, group).await?;
    }
    assert_eq!(
        service
            .match_request(a, party, 7, &[1, 2])
            .await?
            .members
            .len(),
        2
    );
    assert!(service.match_request(b, party, 7, &[1, 2]).await.is_err());
    assert!(service.match_request(a, guild, 7, &[1, 2]).await.is_err());
    let id = service
        .send(a, Channel::Group(guild), 1, "hello", 10)
        .await?;
    assert_eq!(
        service
            .send(a, Channel::Group(guild), 1, "hello", 11)
            .await?,
        id
    );
    assert!(
        service
            .send(a, Channel::Group(guild), 1, "other", 11)
            .await
            .is_err()
    );
    assert!(service.messages(c, 0, 10).await?.is_empty());
    assert!(service.report(c, id, 2).await.is_err());
    assert!(service.report(b, id, 2).await?);
    assert!(!service.report(b, id, 2).await?);
    assert!(
        service
            .friends(Identity { realm_id: 1, ..a })
            .await
            .is_err()
    );
    Ok(())
}
async fn check(store: Store) -> io::Result<()> {
    let service = Social::new(store.clone(), 1, 3)?;
    let (a, b) = (user(1), user(2));
    assert_eq!(service.members(b, 2).await?, [1, 2]);
    assert_eq!(service.messages(b, 0, 10).await?[0].body, "hello");
    assert_eq!(service.reports(0, 10).await?.len(), 1);
    assert!(service.review(1, 8, 5).await?);
    assert!(!service.review(1, 8, 5).await?);
    assert!(service.review(1, 9, 3).await.is_err());
    for seq in 2..=6 {
        service
            .send(a, Channel::Direct(2), seq, "direct", 12)
            .await?;
    }
    assert!(
        service
            .send(a, Channel::Direct(2), 7, "throttled", 12)
            .await
            .is_err()
    );
    service.block(b, 1).await?;
    assert!(service.friends(a).await?.is_empty());
    assert!(
        service
            .send(a, Channel::Direct(2), 7, "blocked", 13)
            .await
            .is_err()
    );
    assert!(service.messages(b, 0, 10).await?.is_empty());
    service.leave(a, 1).await?;
    assert_eq!(service.members(b, 1).await?, [2]);
    service.unblock(b, 1).await?;
    let m = ModerationService::new(store);
    m.apply_penalty(Penalty {
        id: 1,
        subject: Subject::Account(1),
        kind: PenaltyKind::Mute,
        reason_code: 2,
        issued_at: 1,
        expires_at: None,
        issued_by: 8,
        incident: 1,
    })
    .await?;
    assert!(
        service
            .send(a, Channel::Group(2), 7, "muted", 14)
            .await
            .is_err()
    );
    Ok(())
}
#[tokio::test]
async fn social_rules() -> io::Result<()> {
    let s = Store::memory();
    setup(s.clone()).await?;
    check(s).await
}
#[cfg(feature = "fjall")]
#[tokio::test]
async fn reopen_groups_and_reports() -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let open = async || {
        liltwire_app::storage::Database::fjall(tmp.path(), "social", Default::default())
            .await
            .map(Store::database)
    };
    setup(open().await?).await?;
    check(open().await?).await
}

#[tokio::test]
async fn independent_features_preserve_exit_block_and_report_paths() -> io::Result<()> {
    use liltwire_app::social::SocialFeatures;
    #[track_caller]
    fn disabled<T>(result: io::Result<T>) {
        assert!(result.is_err_and(|e| e.kind() == io::ErrorKind::Unsupported));
    }
    let store = Store::memory();
    let service = Social::new(store.clone(), 1, 3)?;
    let (a, b, c) = (user(1), user(2), user(3));
    service.request(a, 2).await?;
    service.accept(b, 1).await?;
    service.request(a, 3).await?;
    let party = service.create(a, GroupKind::Party, 4).await?;
    let guild = service.create(a, GroupKind::Guild, 4).await?;
    for group in [party, guild] {
        service.invite(a, group, 2).await?;
        service.join(b, group).await?;
        service.invite(a, group, 3).await?;
    }
    let restricted = Social::new(store.clone(), 1, 3)?.with_features(SocialFeatures {
        parties: false,
        friends: false,
        ..Default::default()
    });
    disabled(restricted.request(c, 2).await);
    disabled(restricted.accept(c, 1).await);
    disabled(restricted.friends(b).await);
    disabled(restricted.requests(c).await);
    disabled(restricted.create(c, GroupKind::Party, 2).await);
    disabled(restricted.invite(a, party, 3).await);
    disabled(restricted.join(c, party).await);
    disabled(restricted.members(b, party).await);
    disabled(restricted.match_request(a, party, 1, &[1, 2]).await);
    for channel in [Channel::Direct(2), Channel::Group(party)] {
        disabled(restricted.send(a, channel, 1, "blocked", 10).await);
    }
    assert!(restricted.join(c, guild).await?);
    let msg = restricted
        .send(a, Channel::Group(guild), 1, "guild", 10)
        .await?;
    let party_only = Social::new(store.clone(), 1, 3)?.with_features(SocialFeatures {
        guilds: false,
        ..Default::default()
    });
    disabled(party_only.members(a, guild).await);
    disabled(party_only.send(a, Channel::Group(guild), 2, "no", 11).await);
    assert_eq!(
        party_only
            .match_request(a, party, 1, &[1, 2])
            .await?
            .members
            .len(),
        2
    );
    assert_eq!(party_only.friends(b).await?, [1]);
    let quiet = Social::new(store, 1, 3)?.with_features(SocialFeatures {
        chat: false,
        ..Default::default()
    });
    disabled(quiet.messages(b, 0, 10).await);
    disabled(quiet.send(a, Channel::Direct(2), 2, "no", 11).await);
    restricted.remove(a, 2).await?;
    restricted.leave(b, party).await?;
    assert!(restricted.block(b, 1).await?);
    assert!(quiet.report(b, msg, 1).await?);
    assert_eq!(service.reports(0, 10).await?.len(), 1);
    assert_eq!(service.members(a, party).await?, [1]);
    assert!(service.friends(a).await?.is_empty());
    assert!(service.request(a, 2).await.is_err());
    Ok(())
}

#[tokio::test]
async fn reports_release_capacity_only_after_review_and_message_expiry() -> io::Result<()> {
    use std::io::ErrorKind::{AlreadyExists, StorageFull, WouldBlock};
    let social = Social::new(Store::memory(), 1, 3)?;
    let (a, b) = (user(1), user(2));
    social.request(a, 2).await?;
    social.accept(b, 1).await?;
    for n in 1..=512 {
        let id = social.send(a, Channel::Direct(2), n, "evidence", n).await?;
        assert!(social.report(b, id, 1).await?);
    }
    social.review(2, 10, 3).await?;
    assert_eq!(
        social.archive_report(2, 20, 512).await.unwrap_err().kind(),
        WouldBlock
    );
    let id = social.send(a, Channel::Direct(2), 513, "next", 513).await?;
    assert_eq!(
        social.report(b, id, 1).await.unwrap_err().kind(),
        StorageFull
    );
    assert_eq!(
        social.archive_report(1, 20, 513).await.unwrap_err().kind(),
        WouldBlock
    );
    assert_eq!(social.prune_messages(3).await?, 1);
    assert_eq!(social.prune_messages(3).await?, 0);
    assert_eq!(social.messages(b, 0, 1).await?[0].id, 3);
    assert_eq!(social.archivable_reports(0, 10).await?, [2]);
    assert!(social.archive_report(2, 20, 514).await?);
    assert!(!social.archive_report(2, 20, 515).await?);
    assert!(social.report(b, id, 1).await?);
    assert_eq!(social.reports(512, 1).await?[0].id, 513);
    assert!(!social.report(b, 2, 1).await?);
    assert_eq!(
        social.report(b, 2, 2).await.unwrap_err().kind(),
        AlreadyExists
    );
    assert!(!social.review(2, 10, 3).await?);
    assert!(social.review(2, 11, 3).await.is_err());
    let archive = social.archived_report(2).await?.unwrap();
    assert_eq!(archive.report.evidence.body, "evidence");
    assert_eq!(archive.report.decision, Some((10, 3)));
    assert_eq!((archive.operator, archive.at), (20, 514));
    Ok(())
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn interrupted_archive_reopens_and_preserves_first_operator() -> io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let open = async || {
        liltwire_app::storage::Database::fjall(tmp.path(), "reports", Default::default())
            .await
            .map(Store::database)
    };
    let binding = "social:v1:1:3:reported:2:1";
    {
        let store = open().await?;
        setup(store.clone()).await?;
        let social = Social::new(store.clone(), 1, 3)?;
        social.review(1, 8, 5).await?;
        assert_eq!(social.prune_messages(11).await?, 1);
        // A conflicting binding stops the archive between the evidence copy
        // and retirement. Readers must still see the original active case.
        store
            .update(binding, |slot: &mut Option<u64>| {
                *slot = Some(9);
                Ok(())
            })
            .await?;
        assert_eq!(
            social.archive_report(1, 21, 12).await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(social.reports(0, 10).await?.len(), 1);
        assert!(social.archived_report(1).await?.is_none());
    }
    {
        let store = open().await?;
        store
            .update(binding, |slot: &mut Option<u64>| {
                assert_eq!(*slot, Some(9));
                *slot = None;
                Ok(())
            })
            .await?;
        let s = Social::new(store, 1, 3)?;
        let (a, b) = tokio::try_join!(s.archive_report(1, 22, 13), s.archive_report(1, 23, 14))?;
        assert_ne!(a, b);
    }
    let store = open().await?;
    let s = Social::new(store.clone(), 1, 3)?;
    let archived = s.archived_report(1).await?.unwrap();
    assert_eq!((archived.operator, archived.at), (21, 12));
    assert_eq!(archived.report.evidence.body, "hello");
    assert!(s.reports(0, 1).await?.is_empty());
    assert!(!s.report(user(2), 1, 2).await?);
    assert!(s.report(user(3), 1, 2).await.is_err());
    assert!(
        s.send(user(1), Channel::Group(2), 1, "hello", 15)
            .await
            .is_err()
    );
    assert_eq!(s.send(user(1), Channel::Group(2), 2, "new", 15).await?, 2);
    assert!(
        Social::new(store.clone(), 1, 4)?
            .archived_report(1)
            .await?
            .is_none()
    );
    store
        .update(binding, |slot: &mut Option<u64>| {
            *slot = Some(9);
            Ok(())
        })
        .await?;
    assert!(s.archived_report(1).await.is_err());
    Ok(())
}
