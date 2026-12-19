use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outcome {
    pub affected: u32,
    pub reference: u64,
}
#[derive(Serialize, Deserialize)]
pub struct AuditRecord {
    pub operator: u64,
    pub request_id: u64,
    pub digest: [u8; 32],
    pub action: String,
    pub target: String,
    pub started: u64,
}
pub struct AuditSink(pub(super) Store);
impl AuditSink {
    async fn get<T: serde::de::DeserializeOwned>(&self, key: &str) -> io::Result<Option<T>> {
        self.0
            .get(key)
            .await?
            .map(|b| postcard::from_bytes(&b).map_err(io::Error::other))
            .transpose()
    }
    pub async fn intent(&self, id: u64) -> io::Result<Option<AuditRecord>> {
        self.get(&format!("ops:begin:{id}")).await
    }
    pub async fn completion(&self, id: u64) -> io::Result<Option<(Outcome, u64)>> {
        self.get(&format!("ops:end:{id}")).await
    }
    pub async fn outcome(&self, id: u64) -> io::Result<Option<Outcome>> {
        Ok(self.completion(id).await?.map(|(outcome, _)| outcome))
    }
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
