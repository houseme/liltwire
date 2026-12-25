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
/// Asset namespace and catalog identifier.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AssetKind {
    /// Fungible currency balance.
    Currency(CurrencyId),
    /// Stackable item count.
    Item(u32),
    /// Single-unit entitlement.
    Entitlement(u32),
}

/// Direction of an asset mutation.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    /// Add to the selected balance.
    Credit,
    /// Subtract if enough units are available.
    Debit,
    /// Move units to another scoped character in this bank.
    Transfer(Player),
}

/// Immutable parameters for a server-authorized operation.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    /// Recipient for credits, source otherwise.
    pub player: Player,
    /// Catalog asset to change.
    pub asset: AssetKind,
    /// Posting direction and optional destination.
    pub action: Action,
    /// Positive number of units.
    pub amount: u64,
    /// Unique business key across this bank, reused on retries.
    pub request_id: String,
    /// Stable server reason code, up to 64 visible ASCII bytes.
    pub reason: String,
}

/// Durable posting status.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Debug)]
pub enum TransferState {
    /// Two legs planned, recovery may still need to post them.
    Reserved,
    /// All intended balance changes completed.
    Committed,
    /// Source restored after the destination refused the credit.
    Compensated,
    /// Source had too few units.
    Insufficient,
    /// Credit exceeded the asset limit.
    Overflow,
}

/// One leg of an immutable posting.
#[derive(Clone, Copy, Serialize, Deserialize)]
pub struct LedgerEntry {
    /// Character whose balance changed.
    pub player: Player,
    /// Units before the leg.
    pub before: u64,
    /// Units after the leg.
    pub after: u64,
}

/// Recoverable posting plan and its immutable identifiers.
#[derive(Clone, Serialize, Deserialize)]
pub struct TransferOrder {
    /// Monotonic sequence within the ledger.
    pub operation_id: u64,
    /// Original parameters used for replay comparison.
    pub request: Request,
    /// Unix milliseconds when the plan was created.
    pub timestamp_ms: u64,
    /// Ordered debits, credits or compensating entries.
    pub entries: Vec<LedgerEntry>,
    /// Posting or rejection outcome.
    pub state: TransferState,
    /// Stable outbox ID for downstream deduplication.
    pub fulfillment_id: Uuid,
}

/// Successful result retained for retries.
#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct Receipt {
    /// Key for reconciliation.
    pub operation_id: u64,
    /// Source balance after this operation, recipient balance for credits.
    pub balance: u64,
}

impl std::fmt::Debug for Receipt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Receipt")
            .field("operation_id", &self.operation_id)
            .finish_non_exhaustive()
    }
}

/// Settlement instruction derived from an already verified, durable merchant
/// order. Never accept these parameters from a player or an unsigned callback.
/// Use one merchant per bank namespace. Keep identifiers out of logs.
#[derive(Clone)]
pub struct PurchaseCredit {
    /// Stable merchant order number.
    pub order: u64,
    /// Authorized recipient.
    pub player: Player,
    /// Currency catalog entry frozen at reservation.
    pub currency: CurrencyId,
    /// Total in-game units, independent of the amount charged.
    pub units: u64,
    /// Trusted channel identifier.
    pub provider: String,
    /// Verified charge identifier within the channel.
    pub transaction: String,
    /// First verified notification for this charge.
    pub notification: String,
}

impl PurchaseCredit {
    fn request(&self) -> io::Result<Request> {
        if self.order == 0
            || self.provider.len() > 64
            || [&self.provider, &self.transaction, &self.notification]
                .iter()
                .any(|s| s.trim().is_empty() || s.len() > 512)
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        let request = Request::currency(
            self.player,
            self.currency,
            Action::Credit,
            self.units,
            &format!("shop:{}", self.order),
            "purchase",
        );
        request.validate()?;
        Ok(request)
    }
}

/// Trusted server operations. Keep request IDs stable across all retries.
#[async_trait]
pub trait Economy: Send + Sync {
    /// Credit once by merchant order. The default requires the merchant
    /// journal to enforce channel uniqueness. SqlBank additionally commits
    /// the order and channel bindings with the credit and outbox in one transaction.
    async fn credit_purchase(&self, payment: &PurchaseCredit) -> io::Result<Receipt> {
        let request = payment.request()?;
        self.credit(
            payment.player,
            payment.currency,
            payment.units,
            &request.request_id,
            &request.reason,
        )
        .await
    }

    /// Add currency once per stable request ID.
    async fn credit(
        &self,
        player: Player,
        currency: CurrencyId,
        amount: u64,
        request_id: &str,
        reason: &str,
    ) -> io::Result<Receipt>;
    /// Spend currency without allowing a negative balance.
    async fn debit(
        &self,
        player: Player,
        currency: CurrencyId,
        amount: u64,
        request_id: &str,
        reason: &str,
    ) -> io::Result<Receipt>;
    /// Move currency between two distinct characters.
    async fn transfer(
        &self,
        from: Player,
        to: Player,
        currency: CurrencyId,
        amount: u64,
        request_id: &str,
        reason: &str,
    ) -> io::Result<Receipt>;
    /// Read a consistent currency balance, zero for an absent account.
    async fn balance(&self, player: Player, currency: CurrencyId) -> io::Result<u64>;
    /// Look up a known operation number, returning its original outcome.
    async fn reconcile(&self, operation_id: u64) -> io::Result<Option<Receipt>>;

    /// Resolve a lost operation number by the exact original business request.
    /// Never posts a new request. Backends without a persistent request index
    /// must return Unsupported, not an apparent missing payment.
    async fn lookup_request(&self, _request: &Request) -> io::Result<Option<(u64, TransferState)>> {
        Err(ErrorKind::Unsupported.into())
    }

    /// Check an original purchase without crediting it. KV relies on the
    /// merchant's channel bindings. SQL additionally verifies all three
    /// immutable payment indexes against the request's ledger operation.
    async fn lookup_purchase(
        &self,
        payment: &PurchaseCredit,
    ) -> io::Result<Option<(u64, TransferState)>> {
        self.lookup_request(&payment.request()?).await
    }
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
    async fn read_index(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        self.recover().await?;
        self.store.get(key).await
    }

    /// Create an isolated process-local bank.
    pub fn memory() -> Self {
        Self::new(Store::memory())
    }
    /// Share a store and clone the returned handle among writers.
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
    /// Bind the journal to an existing database namespace.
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

    /// Read an asset balance after recovering incomplete postings.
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
    ($bank:ty $(, $purchase:item)*) => {
        #[async_trait]
        impl Economy for $bank {
            $($purchase)*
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
            async fn lookup_request(&self, request: &Request) -> io::Result<Option<(u64,TransferState)>> {
                request.validate()?;
                let Some(row) = self.read_index(&request.key()).await? else { return Ok(None) };
                let id: u64 = storage::decode(&row)?;
                let order = self.order(id).await?.ok_or(ErrorKind::InvalidData)?;
                if id == 0 || order.operation_id != id {
                    return Err(ErrorKind::InvalidData.into());
                }
                if order.request != *request {
                    return Err(ErrorKind::AlreadyExists.into());
                }
                Ok(Some((id, order.state)))
            }
        }
    };
}
impl_economy!(Bank);
#[cfg(any(feature = "postgres", feature = "mysql"))]
impl_economy!(
    SqlBank,
    async fn credit_purchase(&self, payment: &PurchaseCredit) -> io::Result<Receipt> {
        self.post_purchase(payment).await
    },
    async fn lookup_purchase(
        &self,
        payment: &PurchaseCredit,
    ) -> io::Result<Option<(u64, TransferState)>> {
        let posting = self.lookup_request(&payment.request()?).await?;
        for key in payment.bindings()? {
            let index = self.read_index(&key).await?;
            let bound = index.as_deref().map(storage::decode::<u64>).transpose()?;
            if bound != posting.map(|p| p.0) {
                return Err(ErrorKind::AlreadyExists.into());
            }
        }
        Ok(posting)
    }
);
