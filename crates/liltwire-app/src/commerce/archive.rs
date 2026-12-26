//! Immutable terminal orders. The active journal remains authoritative until
//! the final CAS. All writers must understand the archive marker before use.
use super::{Journal, KEY, Order, OrderStatus, Shop};
use serde::{Deserialize, Serialize};
use std::io::{self, ErrorKind::*};

pub(super) const CAPACITY: usize = 1024;
const MARKER: &[u8; 4] = b"LWA1";

/// Point-in-time usage of the merchant journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShopStats {
    /// Orders currently occupying journal slots.
    pub active: usize,
    /// Remaining active slots.
    pub available: usize,
    /// Cancelled, withheld and delivered orders eligible for archival.
    pub terminal: usize,
    /// Paid orders with unconfirmed effects.
    pub pending: usize,
    /// Cumulative count of successfully retired orders.
    pub archived: u64,
}

/// First successful archive writer and time, retained across retries.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArchiveRecord {
    /// Verified staff or service ID supplied by the host.
    pub operator: u64,
    /// Trusted Unix seconds when the archive copy was written.
    pub at: u64,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Archived {
    pub(super) order: Order,
    record: ArchiveRecord,
}

fn order_key(id: u64) -> String {
    format!("shop:archive:v1:{id}")
}

fn binding(provider: &str, kind: &str, value: &str) -> io::Result<String> {
    let encoded = postcard::to_allocvec(&(provider, value)).map_err(io::Error::other)?;
    Ok(format!("shop:{kind}:v1:{}", blake3::hash(&encoded)))
}

impl OrderStatus {
    fn terminal(self) -> bool {
        matches!(
            self,
            Self::Cancelled | Self::Fulfilled(_) | Self::Withheld(_)
        )
    }
}

impl Journal {
    // Keep the exact v1 representation until the first retirement. Older
    // readers reject trailing data, so they cannot silently reuse retired IDs.
    pub(super) fn decode(raw: Option<&[u8]>) -> io::Result<Self> {
        let Some(raw) = raw else {
            return Ok(Self::default());
        };
        let (mut journal, tail) =
            postcard::take_from_bytes::<Self>(raw).map_err(|_| InvalidData)?;
        if !tail.is_empty() {
            let bytes = tail.strip_prefix(MARKER).ok_or(InvalidData)?;
            journal.archived = u64::from_le_bytes(bytes.try_into().map_err(|_| InvalidData)?);
            if journal.archived == 0 {
                return Err(InvalidData.into());
            }
        }
        Ok(journal)
    }
    fn encode(&self) -> io::Result<Vec<u8>> {
        let mut bytes = postcard::to_allocvec(self).map_err(io::Error::other)?;
        if self.archived > 0 {
            bytes.extend_from_slice(MARKER);
            bytes.extend_from_slice(&self.archived.to_le_bytes());
        }
        Ok(bytes)
    }
}

impl Shop {
    pub(super) async fn journal(&self) -> io::Result<Journal> {
        Journal::decode(self.0.get(KEY).await?.as_deref())
    }

    // Recheck immutable archive keys inside each attempt, after reading the
    // active head. The monotonic counter prevents an ABA after reserve/cancel/archive.
    // Each future owns one candidate journal so it can be sent between
    // runtime workers. Never perform external effects inside this callback.
    pub(super) async fn update<T, F>(&self, change: impl Fn(Journal) -> F) -> io::Result<T>
    where
        F: std::future::Future<Output = io::Result<(Journal, T)>>,
    {
        for _ in 0..32 {
            let raw = self.0.get(KEY).await?;
            let journal = Journal::decode(raw.as_deref())?;
            let (journal, result) = change(journal).await?;
            let next = journal.encode()?;
            if raw.as_deref() == Some(next.as_slice())
                || self.0.compare_exchange(KEY, raw.as_deref(), &next).await?
            {
                return Ok(result);
            }
        }
        Err(WouldBlock.into())
    }

    pub(super) async fn archived(&self, id: u64) -> io::Result<Option<Archived>> {
        let Some(raw) = self.0.get(&order_key(id)).await? else {
            return Ok(None);
        };
        let (entry, tail) = postcard::take_from_bytes::<Archived>(&raw).map_err(|_| InvalidData)?;
        if !tail.is_empty()
            || entry.order.purchase.order != id
            || !entry.order.state.terminal()
            || entry.record.at == 0
            || entry.record.operator == 0
        {
            return Err(InvalidData.into());
        }
        Ok(Some(entry))
    }

    pub(super) async fn check_retired_charge(
        &self,
        id: u64,
        provider: &str,
        tx: &str,
        event: &str,
    ) -> io::Result<()> {
        for (kind, key) in [("tx", tx), ("notice", event)] {
            if let Some(bound) = self.0.get(&binding(provider, kind, key)?).await?
                && bound != id.to_le_bytes()
            {
                return Err(AlreadyExists.into());
            }
        }
        Ok(())
    }

    /// Current journal usage, including orders still awaiting delivery.
    ///
    /// # Errors
    ///
    /// Fails on an unreadable journal or an active count beyond its capacity.
    pub async fn stats(&self) -> io::Result<ShopStats> {
        let j = self.journal().await?;
        let active = j.orders.len();
        Ok(ShopStats {
            active,
            available: CAPACITY.checked_sub(active).ok_or(InvalidData)?,
            pending: j.orders.values().filter(|o| o.state.pending()).count(),
            terminal: j.orders.values().filter(|o| o.state.terminal()).count(),
            archived: j.archived,
        })
    }

    /// Page through terminal orders by exclusive ID. Start each sweep at zero.
    ///
    /// # Errors
    ///
    /// Requires a page size in 1..=64. Propagates journal read errors.
    pub async fn terminal_orders(&self, after: u64, limit: usize) -> io::Result<Vec<u64>> {
        if !(1..=64).contains(&limit) {
            return Err(InvalidInput.into());
        }
        Ok(self
            .journal()
            .await?
            .orders
            .into_iter()
            .filter(|(id, order)| *id > after && order.state.terminal())
            .map(|(id, _)| id)
            .take(limit)
            .collect())
    }

    /// Return attribution only for a completed retirement.
    ///
    /// # Errors
    ///
    /// Fails on storage errors or malformed archived data. An active order returns `None` even
    /// if its archive copy has already been staged.
    pub async fn archive_record(&self, id: u64) -> io::Result<Option<ArchiveRecord>> {
        let j = self.journal().await?;
        if j.orders.contains_key(&id) {
            return Ok(None);
        }
        Ok(self.archived(id).await?.map(|entry| entry.record))
    }

    /// Retire a terminal order without losing its request or charge bindings.
    /// Supply a host-authorized operator and trusted Unix time. False means an
    /// earlier writer already retired this order. Retry ambiguous writes with
    /// the same ID. Keep the archive and both indexes for the merchant lifetime.
    ///
    /// # Errors
    ///
    /// Rejects invalid attribution, nonterminal orders and conflicting archive data. A failure
    /// before removal may leave immutable copies and charge bindings. Retry the same order
    /// without deleting either.
    pub async fn archive(&self, id: u64, operator: u64, at: u64) -> io::Result<bool> {
        if id == 0 || operator == 0 || at == 0 {
            return Err(InvalidInput.into());
        }
        let Some(order) = self.journal().await?.orders.remove(&id) else {
            return self
                .archived(id)
                .await?
                .map(|_| false)
                .ok_or(NotFound.into());
        };
        if !order.state.terminal() {
            return Err(WouldBlock.into());
        }
        if at < order.paid_at || matches!(order.state,OrderStatus::Withheld(d) if at<d.at) {
            return Err(InvalidInput.into());
        }
        let bytes = postcard::to_allocvec(&(&order, ArchiveRecord { operator, at }))
            .map_err(io::Error::other)?;
        if !self
            .0
            .compare_exchange(&order_key(id), None, &bytes)
            .await?
            && self.archived(id).await?.is_none_or(|a| a.order != order)
        {
            return Err(InvalidData.into());
        }
        if matches!(
            order.state,
            OrderStatus::Fulfilled(_) | OrderStatus::Withheld(_)
        ) {
            for (kind, value) in [("tx", &order.transaction), ("notice", &order.notice)] {
                let key = binding(
                    &order.purchase.provider,
                    kind,
                    value.as_deref().ok_or(InvalidData)?,
                )?;
                let data = id.to_le_bytes();
                if !self.0.compare_exchange(&key, None, &data).await?
                    && self.0.get(&key).await?.as_deref() != Some(&data)
                {
                    return Err(InvalidData.into());
                }
            }
        }
        let order = &order;
        self.update(|mut j| async move {
            let Some(old) = j.orders.remove(&id) else {
                return Ok((j, false));
            };
            if &old != order {
                return Err(InvalidData.into());
            }
            j.archived = j.archived.checked_add(1).ok_or(StorageFull)?;
            Ok((j, true))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        commerce::{Money, Product, Purchase},
        profile::Store,
    };

    #[tokio::test]
    async fn legacy_full_journal_recovers_capacity_without_reusing_an_id() -> io::Result<()> {
        let store = Store::memory();
        let shop = Shop::new(store.clone());
        let sku = Product {
            sku: 4,
            revision: 1,
            price: Money::new("USD", 1).unwrap(),
            currency: 1,
            units: 1,
        };
        shop.publish(sku, 2).await?;
        let purchase = Purchase {
            order: 1,
            player: (1, 2, 3),
            sku: 4,
            revision: 1,
            quantity: 1,
            provider: "local".into(),
            payer: None,
            environment: None,
        };
        shop.reserve(purchase.clone()).await?;
        shop.cancel_unpaid(1).await?;
        // Fill the original v1 representation directly instead of timing 1024 CAS operations.
        store
            .update(KEY, |j: &mut Journal| {
                for id in 2..=CAPACITY as u64 {
                    let mut order = j.orders[&1].clone();
                    order.purchase.order = id;
                    j.orders.insert(id, order);
                }
                Ok(())
            })
            .await?;
        let next = Purchase {
            order: CAPACITY as u64 + 1,
            ..purchase.clone()
        };
        assert_eq!(
            shop.reserve(next.clone()).await.unwrap_err().kind(),
            StorageFull
        );
        let old = store.get(KEY).await?.unwrap();
        assert_eq!(shop.stats().await?.available, 0);
        assert!(shop.archive(1, 1, 1).await?);
        assert!(store.read::<Journal>(KEY).await.is_err());
        assert_eq!(shop.stats().await?.available, 1);
        assert!(!shop.reserve(purchase).await?);
        assert!(shop.reserve(next).await?);
        assert_eq!(shop.stats().await?.available, 0);
        assert_eq!(shop.stock(4).await?, 1);
        assert!(!store.compare_exchange(KEY, Some(&old), &old).await?);
        Ok(())
    }
}
