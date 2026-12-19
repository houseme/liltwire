use super::{Player, Profile, store};
use std::io::{self, ErrorKind};

pub(super) fn decode(raw: &[u8], player: Player) -> io::Result<Profile> {
    let p = match raw.split_first() {
        Some((2, bytes)) => store::decode(bytes)?,
        Some((1, bytes)) => {
            let (key, account, revision, created_at, updated_at): (Player, u64, u64, u64, u64) =
                store::decode(bytes)?;
            let mut profile = Profile::new(key, account, created_at)?;
            profile.revision = revision;
            profile.updated_at = updated_at;
            profile
        }
        _ => return Err(ErrorKind::InvalidData.into()),
    };
    p.validate().map_err(|_| ErrorKind::InvalidData)?;
    if p.player() != player {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(p)
}
#[test]
fn reads_v1_without_attributes() {
    let key: Player = (1, 2, 3);
    let bytes = postcard::to_allocvec(&(1u8, key, 4u64, 7u64, 3u64, 8u64)).unwrap();
    let p = decode(&bytes, key).unwrap();
    assert!(p.attributes.is_empty());
    assert_eq!(p.revision, 7);
    assert!(decode(&bytes, (2, 2, 3)).is_err());
    assert!(decode(&[3], key).is_err());
}
