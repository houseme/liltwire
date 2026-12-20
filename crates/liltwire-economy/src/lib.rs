//! Versioned, recoverable asset journal. One serial writer per storage namespace.
//! External effects consume stable fulfillment IDs through [Bank::flush_one].
mod outbox;
#[cfg(any(feature = "postgres", feature = "mysql"))]
mod sql;
mod storage;
mod transfer;
pub use outbox::Fulfillment;
#[cfg(any(feature = "postgres", feature = "mysql"))]
pub use sql::SqlBank;

use async_trait::async_trait;
pub use liltwire_profile::Player;
use liltwire_profile::Store;
use serde::{Deserialize, Serialize};
use std::{
    io::{self, ErrorKind},
    time::SystemTime,
};
use storage::Head;
use uuid::Uuid;

/// Positive currency catalog identifier.
pub type CurrencyId = u32;
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AssetKind {
    Currency(CurrencyId),
    Item(u32),
    Entitlement(u32),
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    Credit,
    Debit,
    Transfer(Player),
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    pub player: Player,
    pub asset: AssetKind,
    pub action: Action,
    pub amount: u64,
    pub request_id: String,
    pub reason: String,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Debug)]
pub enum TransferState {
    Reserved,
    Committed,
    Compensated,
    Insufficient,
    Overflow,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
pub struct LedgerEntry {
    pub player: Player,
    pub before: u64,
    pub after: u64,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct TransferOrder {
    pub operation_id: u64,
    pub request: Request,
    pub timestamp_ms: u64,
    pub entries: Vec<LedgerEntry>,
    pub state: TransferState,
    pub fulfillment_id: Uuid,
}

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct Receipt {
    pub operation_id: u64,
    pub balance: u64,
}

impl std::fmt::Debug for Receipt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Receipt")
            .field("operation_id", &self.operation_id)
            .finish_non_exhaustive()
    }
}

/// Trusted server operations. Keep request IDs stable across all retries.
#[async_trait]
pub trait Economy: Send + Sync {
    async fn credit(
        &self,
        player: Player,
        currency: CurrencyId,
        amount: u64,
        request_id: &str,
        reason: &str,
    ) -> io::Result<Receipt>;
    async fn debit(
        &self,
        player: Player,
        currency: CurrencyId,
        amount: u64,
        request_id: &str,
        reason: &str,
    ) -> io::Result<Receipt>;
    async fn transfer(
        &self,
        from: Player,
        to: Player,
        currency: CurrencyId,
        amount: u64,
        request_id: &str,
        reason: &str,
    ) -> io::Result<Receipt>;
    async fn balance(&self, player: Player, currency: CurrencyId) -> io::Result<u64>;
    async fn reconcile(&self, operation_id: u64) -> io::Result<Option<Receipt>>;
}

/// Single-key CAS ledger. Clone the handle to share one authority.
#[derive(Clone)]
pub struct Bank {
    store: Store,
    writer: std::sync::Arc<tokio::sync::Mutex<()>>,
}

fn valid_player(p: Player) -> bool {
    p.0 != 0 && p.1 != 0 && p.2 != 0
}

impl Request {
    fn currency(
        player: Player,
        currency: u32,
        action: Action,
        amount: u64,
        id: &str,
        reason: &str,
    ) -> Self {
        Self {
            player,
            asset: AssetKind::Currency(currency),
            action,
            amount,
            request_id: id.into(),
            reason: reason.into(),
        }
    }
    fn validate(&self) -> io::Result<()> {
        let valid_text =
            |s: &str, max| (1..=max).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_graphic());
        if !valid_player(self.player)
            || self.amount == 0
            || matches!(
                self.asset,
                AssetKind::Currency(0) | AssetKind::Item(0) | AssetKind::Entitlement(0)
            )
            || matches!(self.action,Action::Transfer(p) if p==self.player || !valid_player(p))
            || !valid_text(&self.request_id, 128)
            || !valid_text(&self.reason, 64)
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(())
    }
    fn key(&self) -> String {
        format!("econ:req:{}", blake3::hash(self.request_id.as_bytes()))
    }
}

impl Bank {
    pub fn memory() -> Self {
        Self::new(Store::memory())
    }
    pub fn new(store: Store) -> Self {
        Self {
            store,
            writer: Default::default(),
        }
    }
    #[cfg(any(
        feature = "fjall",
        feature = "postgres",
        feature = "mysql",
        feature = "redis"
    ))]
    pub fn database(db: liltwire_storage::Database) -> Self {
        Self::new(Store::database(db))
    }

    /// Apply a currency, stackable item or single-unit entitlement operation.
    /// Same ID and identical parameters replay the original outcome, including
    /// insufficient funds. A timeout requires retry with that very same ID.
    pub async fn apply(&self, request: Request) -> io::Result<Receipt> {
        request.validate()?;
        let key = request.key();
        // The journal already serializes writes. Avoid repeatedly racing
        // clones to post the same legs. CAS still fences independent handles.
        let _writer = self.writer.lock().await;
        for _ in 0..64 {
            let Some((head, raw)) = self.idle().await? else {
                continue;
            };
            if let Some(bytes) = self.store.get(&key).await? {
                let id = storage::decode(&bytes)?;
                let order = self.order(id).await?.ok_or(ErrorKind::InvalidData)?;
                if request != order.request {
                    return Err(ErrorKind::AlreadyExists.into());
                }
                return order.receipt();
            }
            let id = head.last.checked_add(1).ok_or(ErrorKind::InvalidData)?;
            let before = self.account(request.player, request.asset).await?;
            let dest = if let Action::Transfer(to) = request.action {
                self.account(to, request.asset).await?
            } else {
                0
            };
            let order = TransferOrder::new(id, request.clone(), before, dest)?;

            let next = Head {
                last: head.last,
                pending: Some(order),
            };
            let data = storage::encode(&next)?;
            if self
                .store
                .compare_exchange(storage::HEAD, raw.as_deref(), &data)
                .await?
            {
                return self.finish(next, &data).await?.receipt();
            }
        }
        Err(ErrorKind::WouldBlock.into())
    }

    pub async fn asset_balance(&self, player: Player, asset: AssetKind) -> io::Result<u64> {
        if !valid_player(player) {
            return Err(ErrorKind::InvalidInput.into());
        }
        for _ in 0..64 {
            let Some((_, before)) = self.idle().await? else {
                continue;
            };
            let value = self.account(player, asset).await?;
            if before == self.store.get(storage::HEAD).await? {
                return Ok(value);
            }
        }
        Err(ErrorKind::WouldBlock.into())
    }
}

macro_rules! impl_economy {
    ($bank:ty) => {
        #[async_trait]
        impl Economy for $bank {
            async fn credit(
                &self,
                p: Player,
                c: u32,
                a: u64,
                id: &str,
                r: &str,
            ) -> io::Result<Receipt> {
                self.apply(Request::currency(p, c, Action::Credit, a, id, r))
                    .await
            }
            async fn debit(
                &self,
                p: Player,
                c: u32,
                a: u64,
                id: &str,
                r: &str,
            ) -> io::Result<Receipt> {
                self.apply(Request::currency(p, c, Action::Debit, a, id, r))
                    .await
            }
            async fn transfer(
                &self,
                p: Player,
                to: Player,
                c: u32,
                a: u64,
                id: &str,
                r: &str,
            ) -> io::Result<Receipt> {
                self.apply(Request::currency(p, c, Action::Transfer(to), a, id, r))
                    .await
            }
            async fn balance(&self, p: Player, c: u32) -> io::Result<u64> {
                self.asset_balance(p, AssetKind::Currency(c)).await
            }
            async fn reconcile(&self, id: u64) -> io::Result<Option<Receipt>> {
                self.order(id).await?.map(|o| o.receipt()).transpose()
            }
        }
    };
}
impl_economy!(Bank);
#[cfg(any(feature = "postgres", feature = "mysql"))]
impl_economy!(SqlBank);
