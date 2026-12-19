use super::*;
impl ModerationService {
    /// Step durations in seconds. Repeating the same issuance does not count twice.
    pub async fn escalate(&self, penalty: Penalty, steps: &[u64]) -> io::Result<Record> {
        if steps.is_empty()
            || steps.contains(&0)
            || !steps.is_sorted()
            || penalty.expires_at.is_some()
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        self.issue(penalty, Some(steps)).await
    }
    /// Expiration is evaluated on read. Retain expired records for audit and escalation.
    pub async fn expired(&self, subject: &Subject) -> io::Result<Vec<Record>> {
        let history = self.history(subject).await?;
        let now = (self.clock)();
        Ok(history
            .0
            .iter()
            .filter(|r| r.lifted.is_none() && r.penalty.expires_at.is_some_and(|e| e <= now))
            .copied()
            .collect())
    }
}
