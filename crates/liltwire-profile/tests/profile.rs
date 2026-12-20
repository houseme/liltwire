use liltwire_profile::{Profile, ProfileStore};
use std::io;

async fn contract(store: ProfileStore) -> io::Result<()> {
    let p = (1, 1, 9);
    let mut a = Profile::new(p, 32, 5)?;
    assert!(store.put_compare_and_swap(None, &a).await?);
    assert!(store.get_at_least(p, 2).await.is_err());
    assert!(store.put_compare_and_swap(Some(1), &a).await.is_err());
    a.revision = 2;
    let other = store.clone();
    let copy = a.clone();
    let t = tokio::spawn(async move { other.put_compare_and_swap(Some(1), &copy).await });
    let local = store.put_compare_and_swap(Some(1), &a).await?;
    assert_ne!(local, t.await??);
    assert_eq!(store.list(32, None, 3).await?, [a.clone()]);
    assert!(store.list(32, Some(p), 1).await?.is_empty());
    a.account_id = 22;
    a.revision = 3;
    assert!(store.put_compare_and_swap(Some(2), &a).await.is_err());
    assert!(store.list(22, None, 2).await?.is_empty());
    Ok(())
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory() -> io::Result<()> {
    contract(ProfileStore::memory()).await
}
#[cfg(feature = "fjall")]
#[tokio::test]
async fn reopen() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let open = || liltwire_storage::Database::fjall(dir.path(), "scope", Default::default());
    contract(ProfileStore::database(open().await?)).await?;
    assert_eq!(
        ProfileStore::database(open().await?)
            .list(32, None, 1)
            .await?[0]
            .revision,
        2
    );
    Ok(())
}
#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires LILTWIRE_TEST_POSTGRES"]
async fn postgres() -> io::Result<()> {
    let url = std::env::var("LILTWIRE_TEST_POSTGRES").map_err(io::Error::other)?;
    let ns = format!(
        "profile_{}",
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    );
    let db = liltwire_storage::Database::postgres(&url, &ns, Default::default()).await?;
    contract(ProfileStore::database(db)).await
}

#[tokio::test]
async fn scoped_identity_paging_and_index_revalidation() -> io::Result<()> {
    let raw = liltwire_profile::Store::memory();
    let service = ProfileStore::new(raw.clone());
    for (realm, account) in [(1, 8), (2, 8), (3, 9)] {
        let p = Profile::new((2, realm, 4), account, 1)?;
        assert!(service.put_compare_and_swap(None, &p).await?);
    }
    raw.update(
        "characters:8",
        |(keys, _): &mut (std::collections::BTreeSet<(u32, u32, u64)>, Option<Profile>)| {
            keys.insert((2, 3, 4));
            keys.insert((2, 4, 4));
            Ok(())
        },
    )
    .await?;
    let first = service.list(8, None, 1).await?;
    assert_eq!(first[0].realm_id, 1);
    let rest = service.list(8, Some(first[0].player()), 10).await?;
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0].realm_id, 2);
    Ok(())
}

#[tokio::test]
async fn upgrade_keeps_original_cas_bytes() -> io::Result<()> {
    let raw = liltwire_profile::Store::memory();
    let service = ProfileStore::new(raw.clone());
    let p = (2u32, 3u32, 4u64);
    let old = postcard::to_allocvec(&(1u8, p, 8u64, 5u64, 30u64, 42u64)).unwrap();
    assert!(raw.compare_exchange("profile:2:3:4", None, &old).await?);
    let mut upgraded = service.get(p).await?.unwrap();
    upgraded.revision = 6;
    assert!(service.put_compare_and_swap(Some(5), &upgraded).await?);
    let new = raw.get("profile:2:3:4").await?.unwrap();
    assert_eq!(new[0], 2);
    assert!(
        raw.compare_exchange("profile:2:3:4", Some(&new), &old)
            .await?
    );
    assert!(service.get_at_least(p, 6).await.is_err());
    Ok(())
}

#[tokio::test]
async fn pending_creates_are_recovered_or_release_their_slot() -> io::Result<()> {
    let raw = liltwire_profile::Store::memory();
    let player = (4, 5, 6);
    for owner in [11, 12] {
        let p = Profile::new(player, owner, 7)?;
        raw.update(
            &format!("characters:{owner}"),
            |(_, slot): &mut (std::collections::BTreeSet<(u32, u32, u64)>, Option<Profile>)| {
                *slot = Some(p.clone());
                Ok(())
            },
        )
        .await?;
    }
    let service = ProfileStore::new(raw.clone());
    assert_eq!(service.list(11, None, 1).await?.len(), 1);
    assert!(service.list(12, None, 1).await?.is_empty());
    let (keys, slot): (std::collections::BTreeSet<(u32, u32, u64)>, Option<Profile>) =
        raw.read("characters:12").await?;
    assert!(keys.is_empty() && slot.is_none());
    Ok(())
}

#[tokio::test]
async fn failed_edits_leave_the_owner_and_page_cursor_intact() -> io::Result<()> {
    let s = ProfileStore::memory();
    for id in [3, 1, 2] {
        assert!(
            s.put_compare_and_swap(None, &Profile::new((1, 2, id), 5, 10)?)
                .await?
        );
    }
    let p = s.list(5, None, 1).await?.pop().unwrap();
    let mut edit = p.clone();
    edit.revision += 1;
    edit.account_id = 7;
    assert_eq!(
        s.put_compare_and_swap(Some(1), &edit)
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    assert!(s.list(7, None, 10).await?.is_empty());
    assert_eq!(s.get(p.player()).await?, Some(p.clone()));
    assert_eq!(
        s.list(5, Some(p.player()), 2)
            .await?
            .iter()
            .map(Profile::player)
            .collect::<Vec<_>>(),
        [(1, 2, 2), (1, 2, 3)]
    );
    Ok(())
}
