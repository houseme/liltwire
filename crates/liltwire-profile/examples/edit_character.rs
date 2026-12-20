//! Compare profile revisions.
use liltwire_profile::{Profile, ProfileStore};
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let store = ProfileStore::memory();
    let player = (1, 2, 7);
    let mut profile = Profile::new(player, 9, 100)?;
    assert!(store.put_compare_and_swap(None, &profile).await?);
    // Use the last read version as a precondition, never as the next version.
    let expected = profile.revision;
    profile.attributes.insert("level".into(), 2);
    profile.revision += 1;
    profile.updated_at += 1;
    assert!(store.put_compare_and_swap(Some(expected), &profile).await?);
    assert!(!store.put_compare_and_swap(Some(expected), &profile).await?);
    let saved = store.get_at_least(player, 2).await?.unwrap();
    assert_eq!(saved.attributes["level"], 2);
    println!("revision={} stale_write=false", saved.revision);
    Ok(())
}
