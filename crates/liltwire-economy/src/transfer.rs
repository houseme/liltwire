use super::*;

impl TransferOrder {
    pub(super) fn new(id: u64, request: Request, before: u64, dest: u64) -> io::Result<Self> {
        let mut order = TransferOrder {
            operation_id: id,
            request,
            timestamp_ms: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .map_err(io::Error::other)?
                .as_millis() as u64,
            entries: Vec::new(),
            state: TransferState::Committed,
            fulfillment_id: Uuid::new_v4(),
        };

        order.plan(before, dest);
        Ok(order)
    }

    pub(super) fn finalize(&mut self) -> io::Result<()> {
        if self.state == TransferState::Reserved {
            let dest = self.entries.get(1).ok_or(ErrorKind::InvalidData)?;
            self.state = if dest.player == self.request.player {
                TransferState::Compensated
            } else {
                TransferState::Committed
            };
        }
        Ok(())
    }

    pub(crate) fn plan(&mut self, before: u64, dest: u64) {
        use TransferState::*;
        let r = &self.request;

        let limit = if matches!(r.asset, AssetKind::Entitlement(_)) {
            1
        } else {
            u64::MAX
        };
        let credit = |value: u64| value.checked_add(r.amount).filter(|n| *n <= limit);
        let after = match r.action {
            Action::Credit => credit(before).ok_or(Overflow),
            _ => before.checked_sub(r.amount).ok_or(Insufficient),
        };
        let after = match after {
            Ok(n) => n,
            Err(state) => {
                self.state = state;
                return;
            }
        };
        self.entries.push(LedgerEntry {
            player: r.player,
            before,
            after,
        });
        if let Action::Transfer(to) = r.action {
            if let Some(new) = credit(dest) {
                self.entries.push(LedgerEntry {
                    player: to,
                    before: dest,
                    after: new,
                });
            } else {
                // A definite refusal is compensatable. Ambiguous I/O never
                // takes this path: helpers repeat the original durable plan.
                self.compensate();
            }
            self.state = Reserved;
        }
    }
    fn compensate(&mut self) {
        let first = self.entries[0];
        self.entries.push(LedgerEntry {
            player: first.player,
            before: first.after,
            after: first.before,
        });
    }
    pub(crate) fn receipt(&self) -> io::Result<Receipt> {
        match self.state {
            TransferState::Committed => Ok(Receipt {
                operation_id: self.operation_id,
                balance: self.entries.first().ok_or(ErrorKind::InvalidData)?.after,
            }),
            TransferState::Reserved => Err(ErrorKind::WouldBlock.into()),
            TransferState::Insufficient => Err(ErrorKind::PermissionDenied.into()),
            TransferState::Compensated | TransferState::Overflow => {
                Err(ErrorKind::InvalidInput.into())
            }
        }
    }
}
