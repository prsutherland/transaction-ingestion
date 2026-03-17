use rust_decimal::Decimal;
use rustc_hash::FxHashMap;
use std::collections::hash_map::Entry::{Occupied, Vacant};

use crate::error::EngineError;

/// Dispute lifecycle state for a recorded deposit transaction.
#[derive(PartialEq)]
pub enum DisputedState {
    NotDisputed,
    Disputed,
    ChargedBack,
}

/// Per-transaction metadata retained for dispute/resolve/chargeback workflows.
///
/// Why we retain this ledger: lifecycle operations can arrive long after the
/// original deposit, so account state must keep historical references by `tx`.
pub struct TransactionState {
    pub tx: u32,
    pub amount: Decimal,
    pub is_deposit: bool,
    pub disputed_state: DisputedState,
}

/// Aggregate account state and transaction history for one client.
///
/// Assumption: each account is mutated by a single worker thread at a time,
/// allowing this type to stay lock-free.
pub struct Account {
    pub client: u16,
    pub available: Decimal,
    pub held: Decimal,
    pub locked: bool,
    pub transactions: FxHashMap<u32, TransactionState>,
}

impl Account {
    /// Keep the authoritative account state local to a single aggregate so transaction
    /// policies are enforced consistently regardless of the call site.
    pub fn new(client: u16) -> Self {
        Self {
            client,
            available: Decimal::ZERO,
            held: Decimal::ZERO,
            locked: false,
            transactions: FxHashMap::default(),
        }
    }

    /// Record inbound funds and remember the transaction for dispute lifecycle checks.
    pub fn deposit(&mut self, tx: u32, amount: Decimal) -> Result<(), EngineError> {
        if amount.is_sign_negative() {
            Err(EngineError::NegativeAmount)
        } else if self.locked {
            Err(EngineError::AccountLocked)
        } else {
            match self.transactions.entry(tx) {
                Occupied(_) => Err(EngineError::DuplicateTransaction),
                Vacant(entry) => {
                    entry.insert(TransactionState {
                        tx,
                        amount,
                        is_deposit: true,
                        disputed_state: DisputedState::NotDisputed,
                    });
                    self.available += amount;
                    Ok(())
                }
            }
        }
    }

    /// Record outbound funds when enough available balance exists.
    pub fn withdraw(&mut self, tx: u32, amount: Decimal) -> Result<(), EngineError> {
        if amount.is_sign_negative() {
            Err(EngineError::NegativeAmount)
        } else if self.locked {
            Err(EngineError::AccountLocked)
        } else if self.available < amount {
            Err(EngineError::InsufficientFunds)
        } else {
            match self.transactions.entry(tx) {
                Occupied(_) => Err(EngineError::DuplicateTransaction),
                Vacant(entry) => {
                    entry.insert(TransactionState {
                        tx,
                        amount,
                        is_deposit: false,
                        disputed_state: DisputedState::NotDisputed,
                    });
                    self.available -= amount;
                    Ok(())
                }
            }
        }
    }

    /// Move funds from available to held while a deposit is under dispute.
    pub fn dispute(&mut self, tx: u32) -> Result<(), EngineError> {
        let amount = self.update_tx_with(tx, |transaction| {
            if transaction.disputed_state != DisputedState::NotDisputed {
                return Err(EngineError::AlreadyDisputed);
            }
            transaction.disputed_state = DisputedState::Disputed;
            Ok(())
        })?;
        // Disputes quarantine funds by moving them to held balance until resolved or charged back.
        // If a withdrawal previously happened, available can be negative.
        self.held += amount;
        self.available -= amount;
        Ok(())
    }

    /// Release held funds back to available after a successful dispute review.
    pub fn resolve(&mut self, tx: u32) -> Result<(), EngineError> {
        let amount = self.update_tx_with(tx, |transaction| {
            if transaction.disputed_state == DisputedState::NotDisputed {
                return Err(EngineError::NotDisputed);
            }
            if transaction.disputed_state == DisputedState::ChargedBack {
                return Err(EngineError::AlreadyChargedBack);
            }
            transaction.disputed_state = DisputedState::NotDisputed;
            Ok(())
        })?;
        // Resolve returns quarantined funds to available, reversing a prior dispute hold.
        self.held -= amount;
        self.available += amount;
        Ok(())
    }

    /// Finalize a dispute by removing held funds and freezing the account.
    pub fn chargeback(&mut self, tx: u32) -> Result<(), EngineError> {
        let amount = self.update_tx_with(tx, |transaction| {
            if transaction.disputed_state != DisputedState::Disputed {
                return Err(EngineError::NotDisputed);
            }
            transaction.disputed_state = DisputedState::ChargedBack;
            Ok(())
        })?;
        // Chargeback permanently removes held funds from the account and freezes future
        // balance-changing activity. Available is intentionally unchanged because disputed
        // funds already moved out of available during dispute.
        //
        // If a withdrawal previously happened, available can be negative.
        self.held -= amount;
        self.locked = true;
        Ok(())
    }

    fn update_tx_with(
        &mut self,
        tx: u32,
        f: impl FnOnce(&mut TransactionState) -> Result<(), EngineError>,
    ) -> Result<Decimal, EngineError> {
        let transaction = self.transactions.entry(tx);
        match transaction {
            Occupied(mut entry) => {
                let transaction = entry.get_mut();
                // Business policy: only deposits can be disputed because they represent
                // inbound funds that can be clawed back by external systems.
                //
                // Theoretically, disputing a withdrawal would require our system to
                // claw back which is a separate mechanism.
                if !transaction.is_deposit {
                    Err(EngineError::NotDeposit)
                } else {
                    f(transaction)?;
                    Ok(transaction.amount)
                }
            }
            Vacant(_) => Err(EngineError::TransactionNotFound),
        }
    }
}
