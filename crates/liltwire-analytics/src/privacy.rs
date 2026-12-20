use super::*;
use std::io;

/// Transient input from the trusted simulation, never serialized or queued.
pub struct Observation<'a> {
    /// Verified region, realm and character.
    pub player: (u32, u32, u64),
    /// Nonzero session identifier, pseudonymized before export.
    pub session: u64,
    /// Trusted gameplay event.
    pub name: Name,
    /// Schema 2 adds the optional completion indicator.
    pub version: u16,
    /// Whitelisted numeric properties only.
    pub fields: &'a [(&'a str, u32)],
    /// Server event time in Unix seconds.
    pub occurred_at: u64,
}
impl Observation<'_> {
    pub(super) fn sanitize(self, salt: &[u8; 32]) -> io::Result<AnalyticsEvent> {
        let (region, realm, user) = self.player;
        let invalid = io::ErrorKind::InvalidInput;
        if region == 0
            || realm == 0
            || user == 0
            || self.session == 0
            || self.fields.len() > 3
            || !(1..=2).contains(&self.version)
        {
            return Err(invalid.into());
        }
        let (mut level, mut elapsed, mut success) = (None, None, None);
        for &(key, value) in self.fields {
            match key {
                "level" if level.is_none() && value > 0 => level = Some(value),
                "duration_ms" if elapsed.is_none() && self.name == Name::LevelExit => {
                    elapsed = Some(value)
                }
                "completed"
                    if self.version == 2
                        && success.is_none()
                        && self.name == Name::LevelExit
                        && value <= 1 =>
                {
                    success = Some(value == 1)
                }
                _ => return Err(invalid.into()),
            }
        }
        if self.name == Name::LevelExit && elapsed.is_none() {
            return Err(invalid.into());
        }
        let mut hash = blake3::Hasher::new_keyed(salt);
        hash.update(b"analytics/player")
            .update(&region.to_le_bytes())
            .update(&realm.to_le_bytes())
            .update(&user.to_le_bytes());
        let mut player_alias = [0; 16];
        player_alias.copy_from_slice(&hash.finalize().as_bytes()[..16]);
        let mut session_alias = [0; 16];
        hash.update(b"/session").update(&self.session.to_le_bytes());
        session_alias.copy_from_slice(&hash.finalize().as_bytes()[..16]);
        Ok(AnalyticsEvent {
            name: self.name,
            version: self.version,
            player_alias,
            session_alias,
            level: level.ok_or(invalid)?,
            duration_ms: elapsed,
            completed: success,
            occurred_at: self.occurred_at,
        })
    }
}
