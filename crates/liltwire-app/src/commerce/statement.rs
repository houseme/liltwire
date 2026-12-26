//! Read-only reconciliation of authenticated daily merchant exports.
//! Verify the provider download and unpack it before parsing. A CSV proves
//! neither provenance nor permission to deliver, refund or release stock.
use super::{Economy, Order, OrderStatus, Settlement, Shop};
use csv::StringRecord;
use jiff::civil::{Date, DateTime};
use std::{
    borrow::Cow,
    collections::BTreeSet,
    io::{self, ErrorKind},
};

const MAX_ROWS: usize = 100_000;
const BAD: ErrorKind = ErrorKind::InvalidData;

/// Supported CNY profiles. Match the original statement owner, never a buyer.
#[derive(Clone, Copy)]
pub enum Source<'a> {
    /// WeChat Pay v3 direct merchant ALL export.
    WechatPay {
        /// Configured direct merchant number.
        merchant: &'a str,
        /// Expected application ID on every detail.
        app: &'a str,
    },
    /// Alipay trade detail export with account metadata. UTF-8 or GBK.
    Alipay {
        /// Expected account in the account header.
        account: &'a str,
    },
}

/// Independently obtained totals. Amounts are positive magnitudes in fen,
/// before discounts. Refunds do not reduce the charge total.
#[derive(Debug, Default, Clone, Copy, Eq, PartialEq)]
pub struct Totals {
    /// Number of detail records including refunds.
    pub rows: usize,
    /// Sum of original order amounts.
    pub charges: i64,
    /// Sum of requested refund amounts.
    pub refunds: i64,
}

struct Entry {
    id: Option<u64>,
    transaction: String,
    amount: i64,
    refund: Option<String>,
    refund_final: bool,
}

/// Parsed evidence with no buyer fields. Keep merchant inputs off request paths.
pub struct Statement {
    channel: &'static str,
    day: Date,
    digest: [u8; 32],
    rows: Vec<Entry>,
    totals: Totals,
}

/// Reason to investigate. No reason authorizes a compensating write.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Difference {
    /// External order is noncanonical or absent from the merchant and archive.
    UnknownOrder,
    /// Account scope, currency or provider transaction differs.
    BindingMismatch,
    /// A provider payment has no local payment binding.
    UnboundCharge,
    /// A cancelled order appears on the provider statement.
    CancelledCharge,
    /// The gross amount differs from the frozen price.
    AmountMismatch,
    /// Ledger and merchant disagree, or a receipt is missing.
    LedgerMismatch,
    /// The original delivery has yet to complete or is held.
    PendingDelivery,
    /// A refund or reversal requires independent review.
    RefundReview,
    /// A provider refund is pending, failed or exceptional.
    RefundUnconfirmed,
    /// Expected local charge did not appear in this exact bill.
    MissingFromStatement,
}

/// Safe row locator for the authorized operator. Never emit IDs as metric labels.
#[derive(Debug, Eq, PartialEq)]
pub struct Issue {
    /// One-based detail number, absent for missing provider rows.
    pub row: Option<usize>,
    /// Canonical numeric order ID if available.
    pub order: Option<u64>,
    /// Actionable difference.
    pub reason: Difference,
}

/// A point-in-time report. Recheck after any concurrent settlement or review.
#[derive(Debug, Eq, PartialEq)]
pub struct StatementReport {
    /// Provider name from the verified format.
    pub channel: &'static str,
    /// Merchant business day, as printed in the statement.
    pub day: Date,
    /// BLAKE3 fingerprint of the exact input file for correlating replays.
    pub digest: [u8; 32],
    /// Identity of this file and the exact sorted expected order index.
    pub comparison: [u8; 32],
    /// Verified control totals.
    pub totals: Totals,
    /// Detail rows matching the order and its ledger receipt.
    pub matched: usize,
    /// Exceptions in input order, then missing orders sorted by ID.
    pub issues: Vec<Issue>,
}

fn require(ok: bool) -> io::Result<()> {
    if ok { Ok(()) } else { Err(BAD.into()) }
}

fn value(s: &str) -> &str {
    s.trim().strip_prefix('`').unwrap_or(s.trim()).trim()
}

fn number(s: &str) -> io::Result<i64> {
    require(!s.is_empty() && s.bytes().all(|c| c.is_ascii_digit()))?;
    s.parse().map_err(|_| BAD.into())
}

fn fen(s: &str) -> io::Result<i64> {
    let (whole, part) = s
        .strip_prefix('-')
        .unwrap_or(s)
        .split_once('.')
        .ok_or(BAD)?;
    require(part.len() == 2)?;
    let cents = number(part)?;
    let amount = number(whole)?
        .checked_mul(100)
        .and_then(|n| n.checked_add(cents))
        .ok_or(BAD)?;
    Ok(if s.starts_with('-') { -amount } else { amount })
}

fn id(s: &str) -> Option<u64> {
    let n = s.parse::<u64>().ok()?;
    ((1..1 << 63).contains(&n) && n.to_string() == s).then_some(n)
}

fn columns(header: &StringRecord, labels: &[&[&str]]) -> io::Result<Vec<usize>> {
    labels
        .iter()
        .map(|choices| {
            let mut indices = header
                .iter()
                .enumerate()
                .filter_map(|(index, label)| choices.contains(&value(label)).then_some(index));
            let n = indices.next().ok_or(BAD)?;
            require(indices.next().is_none())?;
            Ok(n)
        })
        .collect()
}

fn verify_day(s: &str, day: Date) -> io::Result<()> {
    require(
        s.len() == 19
            && s.as_bytes()[10] == b' '
            && s.parse::<DateTime>().is_ok_and(|t| t.date() == day),
    )
}

impl Statement {
    /// Validate a decompressed, provider-verified CSV and trusted totals. Run
    /// on a blocking worker. The file is bounded to 16 MiB and 100,000 rows.
    ///
    /// # Errors
    /// Rejects unsupported profiles, mixed merchants, wrong dates, malformed
    /// amounts, duplicate references, incomplete files and total mismatches.
    pub fn parse(
        source: Source<'_>,
        date: &str,
        bytes: &[u8],
        expected: Totals,
    ) -> io::Result<Self> {
        if bytes.is_empty() || bytes.len() > 16 * 1024 * 1024 || expected.rows > MAX_ROWS {
            return Err(ErrorKind::InvalidInput.into());
        }
        let day: Date = date.parse().map_err(|_| ErrorKind::InvalidInput)?;
        require(day.to_string() == date)?;
        let raw = bytes.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(bytes);
        let text = match std::str::from_utf8(raw) {
            Ok(s) => Cow::Borrowed(s),
            Err(_) if matches!(source, Source::Alipay { .. }) => encoding_rs::GBK
                .decode_without_bom_handling_and_without_replacement(raw)
                .ok_or(BAD)?,
            _ => return Err(BAD.into()),
        };
        require(!text.contains('\0'))?;
        let mut reader = csv::ReaderBuilder::new()
            .has_headers(false)
            .flexible(true)
            .from_reader(text.as_bytes());
        let mut records = reader
            .records()
            .map(|record| record.map_err(|_| io::Error::from(BAD)));
        let mut bill = Statement {
            channel: match source {
                Source::WechatPay { .. } => "wechatpay",
                Source::Alipay { .. } => "alipay",
            },
            day,
            digest: *blake3::hash(bytes).as_bytes(),
            rows: vec![],
            totals: Totals::default(),
        };
        match source {
            Source::WechatPay { merchant, app } => bill.wechat(&mut records, merchant, app)?,
            Source::Alipay { account } => bill.alipay(&mut records, account)?,
        }
        let mut payments = BTreeSet::new();
        let mut refunds = BTreeSet::new();
        for row in &bill.rows {
            require(!row.transaction.is_empty() && row.transaction.len() <= 512 && row.amount > 0)?;
            let total = if let Some(reference) = &row.refund {
                require(
                    !reference.is_empty()
                        && reference != "0"
                        && reference.len() <= 512
                        && refunds.insert(reference),
                )?;
                &mut bill.totals.refunds
            } else {
                require(payments.insert(&row.transaction))?;
                &mut bill.totals.charges
            };
            *total = total.checked_add(row.amount).ok_or(BAD)?;
        }
        bill.totals.rows = bill.rows.len();
        require(bill.totals == expected)?;
        Ok(bill)
    }

    fn wechat(
        &mut self,
        records: &mut impl Iterator<Item = io::Result<StringRecord>>,
        merchant: &str,
        app: &str,
    ) -> io::Result<()> {
        require(!merchant.is_empty() && !app.is_empty())?;
        let head = records.next().ok_or(BAD)??;
        let c = columns(
            &head,
            &[
                &["交易时间"],
                &["公众账号ID"],
                &["商户号"],
                &["特约商户号"],
                &["微信订单号"],
                &["商户订单号"],
                &["交易状态"],
                &["货币种类"],
                &["微信退款单号"],
                &["退款状态"],
                &["应结订单金额"],
                &["退款金额"],
                &["充值券退款金额"],
                &["手续费"],
                &["订单金额"],
                &["申请退款金额"],
            ],
        )?;
        let mut totals = [0_i64; 6];
        let mut order_ids = BTreeSet::new();
        loop {
            let row = records.next().ok_or(BAD)??;
            if row.get(0) == Some("总交易单数") {
                let summary = columns(
                    &row,
                    &[
                        &["总交易单数"],
                        &["应结订单总金额"],
                        &["退款总金额"],
                        &["充值券退款总金额"],
                        &["手续费总金额"],
                        &["订单总金额"],
                        &["申请退款总金额"],
                    ],
                )?;
                let sums = records.next().ok_or(BAD)??;
                require(
                    sums.len() == row.len()
                        && number(value(&sums[summary[0]]))? == self.rows.len() as i64,
                )?;
                for (i, total) in totals.iter().enumerate() {
                    require(*total == fen(value(&sums[summary[i + 1]]))?)?;
                }
                return require(records.next().is_none());
            }
            require(row.len() == head.len() && self.rows.len() < MAX_ROWS)?;
            let v = |i: usize| value(&row[c[i]]);
            verify_day(v(0), self.day)?;
            require(v(1) == app && v(2) == merchant && v(3) == "0" && v(7) == "CNY")?;
            for (i, sum) in totals.iter_mut().enumerate() {
                let n = fen(v(10 + i))?;
                require(i == 3 || n >= 0)?;
                *sum = sum.checked_add(n).ok_or(BAD)?;
            }
            let (amount, refund, refund_final) = match v(6) {
                "SUCCESS" => {
                    require(
                        v(8) == "0"
                            && v(9).is_empty()
                            && fen(v(15))? == 0
                            && order_ids.insert(v(5).to_owned()),
                    )?;
                    (fen(v(14))?, None, false)
                }
                "REFUND" | "REVOKED" => {
                    require(fen(v(14))? == 0)?;
                    let confirmed = match v(9) {
                        "SUCCESS" => true,
                        "CHANGE" | "FAIL" | "PROCESSING" => false,
                        _ => return Err(BAD.into()),
                    };
                    (fen(v(15))?, Some(v(8).to_owned()), confirmed)
                }
                _ => return Err(BAD.into()),
            };
            self.rows.push(Entry {
                id: id(v(5)),
                transaction: v(4).to_owned(),
                amount,
                refund,
                refund_final,
            });
        }
    }

    fn alipay(
        &mut self,
        records: &mut impl Iterator<Item = io::Result<StringRecord>>,
        account: &str,
    ) -> io::Result<()> {
        require(!account.is_empty())?;
        let mut bound = false;
        let head = loop {
            let record = records.next().ok_or(BAD)??;
            let first = record.get(0).ok_or(BAD)?.trim();
            if !first.starts_with('#') {
                break record;
            }
            if let Some(s) = first
                .strip_prefix("#账号:")
                .or_else(|| first.strip_prefix("#账号："))
            {
                require(
                    !bound
                        && s.trim().strip_prefix('[').and_then(|s| s.strip_suffix(']'))
                            == Some(account),
                )?;
                bound = true;
            }
        };
        require(bound)?;
        let c = columns(
            &head,
            &[
                &["支付宝交易号"],
                &["商户订单号"],
                &["业务类型"],
                &["完成时间", "交易完成时间"],
                &["订单金额（元）", "订单金额(元)"],
                &["退款批次号", "商户退款单号"],
            ],
        )?;
        let mut ended = false;
        let mut orders = BTreeSet::new();
        for row in records {
            let row = row?;
            if row.get(0).is_some_and(|f| f.trim().starts_with('#')) {
                ended = true;
                continue;
            }
            require(!ended && row.len() == head.len() && self.rows.len() < MAX_ROWS)?;
            let v = |i: usize| value(&row[c[i]]);
            verify_day(v(3), self.day)?;
            let amount = fen(v(4))?;
            let refund = match v(2) {
                "交易" if amount > 0 && v(5).is_empty() && orders.insert(v(1).to_owned()) => None,
                "退款" if amount < 0 => Some(v(5).to_owned()),
                _ => return Err(BAD.into()),
            };
            self.rows.push(Entry {
                id: id(v(1)),
                transaction: v(0).to_owned(),
                amount: amount.abs(),
                refund,
                refund_final: true,
            });
        }
        Ok(())
    }
}

impl Shop {
    /// Compare a verified bill to active and archived orders and ledger receipts.
    /// Supply the complete independently dated local charge index for reverse
    /// matching. An empty slice checks provider rows only. The journal's payment
    /// observation time can differ from the provider's business date.
    ///
    /// # Errors
    /// Rejects duplicate or invalid index IDs and propagates storage failures.
    /// If active orders changed during the scan, retry the same evidence.
    pub async fn compare_statement(
        &self,
        bill: &Statement,
        expected_orders: &[u64],
        bank: &dyn Economy,
    ) -> io::Result<StatementReport> {
        if expected_orders.len() > MAX_ROWS {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut missing = BTreeSet::new();
        for &order in expected_orders {
            if !(1..1 << 63).contains(&order) || !missing.insert(order) {
                return Err(ErrorKind::InvalidInput.into());
            }
        }
        let mut comparison = blake3::Hasher::new();
        comparison.update(&bill.digest);
        for id in &missing {
            comparison.update(&id.to_le_bytes());
        }
        let mut report = StatementReport {
            comparison: *comparison.finalize().as_bytes(),
            channel: bill.channel,
            day: bill.day,
            digest: bill.digest,
            totals: bill.totals,
            matched: 0,
            issues: Vec::new(),
        };
        let raw = self.0.get(super::KEY).await?;
        let journal = super::Journal::decode(raw.as_deref())?;
        for (index, row) in bill.rows.iter().enumerate() {
            let mut issue = Issue {
                row: Some(index + 1),
                order: row.id,
                reason: Difference::UnknownOrder,
            };
            let Some(id) = row.id else {
                report.issues.push(issue);
                continue;
            };
            if row.refund.is_none() {
                missing.remove(&id);
            }
            let archived;
            let order = if let Some(active) = journal.orders.get(&id) {
                active
            } else if journal.archived > 0
                && let Some(found) = self.archived(id).await?
            {
                archived = found.order;
                &archived
            } else {
                report.issues.push(issue);
                continue;
            };
            if let Some(reason) = self.compare_row(bill.channel, row, order, bank).await? {
                issue.reason = reason;
                report.issues.push(issue);
            } else {
                report.matched += 1;
            }
        }
        for id in missing {
            let archived;
            let order = if let Some(active) = journal.orders.get(&id) {
                active
            } else {
                archived = self.archived(id).await?.ok_or(ErrorKind::NotFound)?.order;
                &archived
            };
            if order.purchase.provider != bill.channel || order.transaction.is_none() {
                return Err(ErrorKind::InvalidInput.into());
            }
            report.issues.push(Issue {
                row: None,
                order: Some(id),
                reason: Difference::MissingFromStatement,
            });
        }
        if self.0.get(super::KEY).await? != raw {
            return Err(ErrorKind::WouldBlock.into());
        }
        Ok(report)
    }

    async fn compare_row(
        &self,
        channel: &str,
        row: &Entry,
        order: &Order,
        bank: &dyn Economy,
    ) -> io::Result<Option<Difference>> {
        use Difference::*;
        if order.purchase.provider != channel
            || order.total.currency != "CNY"
            || row.id != Some(order.purchase.order)
        {
            return Ok(Some(BindingMismatch));
        }
        if order.state == OrderStatus::Cancelled {
            return Ok(Some(CancelledCharge));
        }
        let Some(tx) = &order.transaction else {
            return Ok(Some(UnboundCharge));
        };
        if tx != &row.transaction {
            return Ok(Some(BindingMismatch));
        }
        if row.amount > order.total.minor_units
            || (row.refund.is_none() && row.amount != order.total.minor_units)
        {
            return Ok(Some(AmountMismatch));
        }
        let receipt = match Self::check_credit(order, bank).await {
            Ok(receipt) => receipt,
            Err(e) if matches!(e.kind(), ErrorKind::AlreadyExists | ErrorKind::InvalidData) => {
                return Ok(Some(LedgerMismatch));
            }
            Err(e) => return Err(e),
        };
        if let Some(_reference) = &row.refund {
            if !row.refund_final {
                return Ok(Some(RefundUnconfirmed));
            }
            #[cfg(feature = "ops")]
            if self
                .refund_receipt(order, _reference, row.amount, receipt, bank)
                .await?
            {
                return Ok(None);
            }
            return Ok(Some(RefundReview));
        }
        Ok(match receipt {
            Settlement::Confirmed(_) => None,
            Settlement::Rejected(..) | Settlement::Unpaid => Some(LedgerMismatch),
            _ => Some(PendingDelivery),
        })
    }
}
