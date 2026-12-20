use super::*;

pub(super) const HEAD: &str = "econ:head:v1";

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Head {
    pub last: u64,
    pub pending: Option<TransferOrder>,
}

pub(super) fn encode<T: Serialize>(t: &T) -> io::Result<Vec<u8>> {
    postcard::to_allocvec(t).map_err(|_| ErrorKind::InvalidData.into())
}
pub(super) fn decode<T: serde::de::DeserializeOwned>(b: &[u8]) -> io::Result<T> {
    let (value, tail) = postcard::take_from_bytes(b).map_err(|_| ErrorKind::InvalidData)?;
    if !tail.is_empty() {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(value)
}

pub(super) fn account_key(p: Player, a: AssetKind) -> String {
    let (tag, id) = match a {
        AssetKind::Currency(c) => ("c", c),
        AssetKind::Item(c) => ("i", c),
        AssetKind::Entitlement(c) => ("e", c),
    };
    format!("econ:acct:{}:{}:{}:{tag}:{id}", p.0, p.1, p.2)
}

type Account = (u64, u8, u64);

impl Bank {
    pub(super) async fn account(&self, p: Player, a: AssetKind) -> io::Result<u64> {
        Ok(self
            .store
            .get(&account_key(p, a))
            .await?
            .as_deref()
            .map(decode::<Account>)
            .transpose()?
            .unwrap_or_default()
            .2)
    }

    async fn append(&self, key: &str, bytes: &[u8]) -> io::Result<()> {
        if !self.store.compare_exchange(key, None, bytes).await?
            && self.store.get(key).await?.as_deref() != Some(bytes)
        {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(())
    }

    async fn post(&self, order: &TransferOrder, index: u8) -> io::Result<()> {
        let leg = order
            .entries
            .get(usize::from(index))
            .ok_or(ErrorKind::InvalidData)?;
        let key = account_key(leg.player, order.request.asset);
        let id = order.operation_id;
        let old = self.store.get(&key).await?;
        let (prev, part, balance) = old
            .as_deref()
            .map(decode::<Account>)
            .transpose()?
            .unwrap_or_default();
        if (prev, part) >= (id, index) {
            return Ok(());
        }
        if balance != leg.before {
            return Err(ErrorKind::InvalidData.into());
        }
        if !self
            .store
            .compare_exchange(&key, old.as_deref(), &encode(&(id, index, leg.after))?)
            .await?
        {
            // Another helper may already have posted a newer operation.
            let current: Account =
                decode(&self.store.get(&key).await?.ok_or(ErrorKind::InvalidData)?)?;
            if (current.0, current.1) < (id, index) {
                return Err(ErrorKind::WouldBlock.into());
            }
        }
        Ok(())
    }

    /// The head fences concurrent writers. Replaying a partially posted order
    /// is safe because each account remembers its highest (operation, leg).
    pub(super) async fn finish(&self, head: Head, raw: &[u8]) -> io::Result<TransferOrder> {
        let mut order = head.pending.ok_or(ErrorKind::InvalidData)?;
        if !order.entries.is_empty() {
            self.post(&order, 0).await?;
        }
        if order.state == TransferState::Reserved {
            self.post(&order, 1).await?;
        }
        order.finalize()?;
        let id = order.operation_id;
        self.append(&format!("econ:log:{id}"), &encode(&order)?)
            .await?;
        self.append(&order.request.key(), &encode(&id)?).await?;
        let next = Head {
            last: id,
            pending: None,
        };
        self.store
            .compare_exchange(HEAD, Some(raw), &encode(&next)?)
            .await?;
        // A competing helper can only advance this immutable plan after
        // publishing the same journal and index. Later writes are unrelated.
        Ok(order)
    }

    pub(super) async fn idle(&self) -> io::Result<Option<(Head, Option<Vec<u8>>)>> {
        let raw = self.store.get(HEAD).await?;
        let head = raw
            .as_deref()
            .map(decode::<Head>)
            .transpose()?
            .unwrap_or_default();
        if let Some(order) = &head.pending {
            if head.last.checked_add(1) != Some(order.operation_id) {
                return Err(ErrorKind::InvalidData.into());
            }
            self.finish(head, raw.as_deref().ok_or(ErrorKind::InvalidData)?)
                .await?;
            return Ok(None);
        }
        Ok(Some((head, raw)))
    }

    /// Drive interrupted transfers to a terminal outcome. Also invoked on access.
    pub async fn recover(&self) -> io::Result<u64> {
        for _ in 0..64 {
            if let Some((head, _)) = self.idle().await? {
                return Ok(head.last);
            }
        }
        Err(ErrorKind::WouldBlock.into())
    }

    /// Read the immutable posting, including both legs of failed transfers.
    pub async fn order(&self, id: u64) -> io::Result<Option<TransferOrder>> {
        if id == 0 || self.recover().await? < id {
            return Ok(None);
        }
        let order: TransferOrder = decode(
            &self
                .store
                .get(&format!("econ:log:{id}"))
                .await?
                .ok_or(ErrorKind::InvalidData)?,
        )?;
        if order.operation_id != id {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(Some(order))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn resumes_after_debit_and_fences_stale_helper() -> io::Result<()> {
        let db = Bank::memory();
        let (p, q) = ((1, 1, 1), (1, 2, 1));
        db.credit(p, 1, 7, "a", "award").await?;
        let mut order = TransferOrder {
            operation_id: 2,
            request: Request::currency(p, 1, Action::Transfer(q), 5, "b", "sale"),
            timestamp_ms: 1,
            entries: vec![],
            state: TransferState::Committed,
            fulfillment_id: Uuid::new_v4(),
        };
        order.plan(7, 0);
        let head = Head {
            last: 1,
            pending: Some(order.clone()),
        };
        let data = encode(&head)?;
        let old = db.store.get(HEAD).await?;
        assert!(
            db.store
                .compare_exchange(HEAD, old.as_deref(), &data)
                .await?
        );
        db.post(&order, 0).await?;
        assert_eq!(Bank::new(db.store.clone()).recover().await?, 2);
        db.credit(p, 1, 3, "c", "refund").await?;
        db.finish(head, &data).await?;
        assert_eq!(db.balance(p, 1).await?, 5);
        assert_eq!(db.balance(q, 1).await?, 5);
        Ok(())
    }
}
