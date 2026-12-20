use super::*;

/// Recorded outcome of an operator action.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outcome {
    /// Number of targets covered.
    pub affected: u32,
    /// Operation reference or resulting revision.
    pub reference: u64,
}
/// Durable intent recorded before the first domain effect.
#[derive(Serialize, Deserialize)]
pub struct AuditRecord {
    /// Verified operator ID.
    pub operator: u64,
    /// Globally unique request number.
    pub request_id: u64,
    /// Digest binding the actor, request ID and typed action.
    pub digest: [u8; 32],
    /// Action category for operator searches.
    pub action: String,
    /// Target summary without raw credentials.
    pub target: String,
    /// Unix time of the first accepted attempt.
    pub started: u64,
}
/// Append-only intent, failure and outcome lookup by request ID.
pub struct AuditSink(pub(super) Store);
impl AuditSink {
    async fn get<T: serde::de::DeserializeOwned>(&self, key: &str) -> io::Result<Option<T>> {
        self.0
            .get(key)
            .await?
            .map(|b| postcard::from_bytes(&b).map_err(io::Error::other))
            .transpose()
    }
    /// Read the original intent, including unfinished work.
    pub async fn intent(&self, id: u64) -> io::Result<Option<AuditRecord>> {
        self.get(&format!("ops:begin:{id}")).await
    }
    /// Return the outcome and completion time if confirmed.
    pub async fn completion(&self, id: u64) -> io::Result<Option<(Outcome, u64)>> {
        self.get(&format!("ops:end:{id}")).await
    }
    /// Return the confirmed result for replay.
    pub async fn outcome(&self, id: u64) -> io::Result<Option<Outcome>> {
        Ok(self.completion(id).await?.map(|(outcome, _)| outcome))
    }
    /// Read the first failed attempt even if a later retry succeeded.
    pub async fn first_failure(&self, id: u64) -> io::Result<Option<(u64, String)>> {
        self.get(&format!("ops:failure:{id}")).await
    }
    async fn append(&self, key: &str, value: impl Serialize) -> io::Result<bool> {
        let bytes = postcard::to_allocvec(&value).map_err(io::Error::other)?;
        self.0.compare_exchange(key, None, &bytes).await
    }
    pub(super) async fn begin(
        &self,
        operator: u64,
        request_id: u64,
        action: &Action,
        digest: [u8; 32],
        started: u64,
    ) -> io::Result<AuditRecord> {
        let (name, target) = action.describe();
        let intent = AuditRecord {
            operator,
            request_id,
            digest,
            action: name.into(),
            target,
            started,
        };
        if self
            .append(&format!("ops:begin:{request_id}"), &intent)
            .await?
        {
            return Ok(intent);
        }
        self.intent(request_id)
            .await?
            .filter(|r| r.digest == digest && r.operator == operator)
            .ok_or(ErrorKind::AlreadyExists.into())
    }
    pub(super) async fn failure(&self, id: u64, now: u64, kind: ErrorKind) -> io::Result<()> {
        self.append(&format!("ops:failure:{id}"), (now, format!("{kind:?}")))
            .await?;
        Ok(())
    }
    pub(super) async fn finish(&self, id: u64, result: Outcome, now: u64) -> io::Result<()> {
        if self.append(&format!("ops:end:{id}"), (result, now)).await?
            || self.outcome(id).await? == Some(result)
        {
            return Ok(());
        }
        Err(ErrorKind::InvalidData.into())
    }
}
