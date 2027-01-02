//! The one write path: build, simulate, restore, assemble, fee, sign, send,
//! poll, classify — section 3 of the design spec.
//!
//! Every transaction carries two bounds. The time bound (now + 5 minutes)
//! is the network's convention; the ledger bounds — `min_ledger`, the
//! ledger it was built against, and `max_ledger`, `latest_ledger +
//! poll_ledgers + 1` and exclusive — are what make the outcome decidable:
//! once the RPC's `latestLedger` reaches `max_ledger`, a transaction the RPC
//! has not seen can never be applied. That alone is not proof, though: a
//! `NOT_FOUND` only means the RPC did not find it among the ledgers it
//! still retains, so `wait` reports `Expired` — provably not included —
//! only when the RPC's retention also still reaches back to `min_ledger`.
//! `Unknown` is kept for three cases: the RPC could not answer for the whole
//! window; it answered, but its retention had already moved past
//! `min_ledger`, so a `NOT_FOUND` proved nothing; or polling stopped on an
//! error no retry can fix, which ends the wait at once rather than at the
//! cap.
//!
//! This layer never consults `DRY_RUN`: the decision to sign and submit at
//! all belongs to the executor that owns it. Everything here that signs —
//! `prepare`, `restore`, `send`, `submit` — is an armed path, and `prepare`
//! is one of them twice over: it signs unconditionally, and it submits a
//! `RestoreFootprint` transaction of its own when a simulation reports
//! archived entries, so simulating *through* it is a submission.
//! [`Submitter::simulate_only`] is the single exception and the only method
//! a dry-run may call — it builds unsigned, simulates, and returns what the
//! contract said, signing nothing.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use stellar_xdr::{
    Duration as XdrDuration, ExtensionPoint, LedgerBounds, Memo, Operation, OperationBody,
    Preconditions, PreconditionsV2, RestoreFootprintOp, ScVal, SequenceNumber, TimeBounds,
    TimePoint, Transaction, TransactionEnvelope, TransactionExt, TransactionResult,
    TransactionResultResult, TransactionV1Envelope, VecM,
};

use crate::chain::rpc::{
    FeeStats, RestorePreamble, RpcClient, SendOutcome, SimulatedCall, SimulationOutcome,
    TransactionStatus,
};
use crate::chain::signer::{Network, Signer};
use crate::chain::xdr::XdrError;
use crate::chain::{ChainError, TxHash};
use crate::config::ChainConfig;

/// How long after building a transaction the network may still apply it.
pub const TIME_BOUND_SECS: u64 = 300;

/// Default hard ceiling on total transaction fee (including fee-bump outer
/// fee), in stroops (50 XLM). Protects against surge-pricing griefing while
/// remaining operator-tunable via `MAX_FEE_STROOPS`.
pub const DEFAULT_MAX_FEE_STROOPS: i64 = 500_000_000;

/// The fee and polling policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxConfig {
    /// Inclusion-fee floor for a normal-priority transaction, stroops.
    pub base_fee: u32,
    /// Inclusion-fee floor for a high-priority transaction, stroops.
    pub high_fee: u32,
    /// Hard upper bound on total transaction fee (plain or fee-bump outer
    /// fee) for escalated submissions, in stroops. Prevents surge-pricing
    /// griefing from draining the filler wallet.
    pub max_fee_stroops: i64,
    /// Ledgers a transaction stays valid; also the polling horizon.
    pub poll_ledgers: u32,
    /// Pause between `getTransaction` polls.
    pub poll_interval: Duration,
    /// Pause before the one retry of a `TRY_AGAIN_LATER`.
    pub send_retry_pause: Duration,
    /// Wall-clock cap on `wait`; after it an unseen transaction is `Unknown`.
    pub wait_cap: Duration,
}

impl TxConfig {
    /// The production timings: poll every second, retry a full queue after a
    /// second, and give the chain ten seconds per ledger of the window.
    #[must_use]
    pub fn new(base_fee: u32, high_fee: u32, poll_ledgers: u32) -> Self {
        Self {
            base_fee,
            high_fee,
            max_fee_stroops: DEFAULT_MAX_FEE_STROOPS.max(i64::from(high_fee)),
            poll_ledgers,
            poll_interval: Duration::from_secs(1),
            send_retry_pause: Duration::from_secs(1),
            // `Duration` holds up to 2^64 seconds and `poll_ledgers` is a
            // `u32` operator knob, so `10 * (poll_ledgers + 1)` seconds
            // never overflows either the multiplication or the `Duration`.
            wait_cap: Duration::from_secs(10) * poll_ledgers.saturating_add(1),
        }
    }

    /// Overrides the hard total-fee ceiling for escalated submissions.
    #[must_use]
    pub fn with_max_fee_stroops(mut self, max_fee_stroops: i64) -> Self {
        self.max_fee_stroops = max_fee_stroops;
        self
    }

    /// From validated configuration.
    #[must_use]
    pub fn from_config(config: &ChainConfig) -> Self {
        Self::new(config.base_fee, config.high_fee, config.tx_poll_ledgers)
            .with_max_fee_stroops(config.max_fee_stroops)
    }
}

/// Which inclusion-fee percentile and floor a transaction gets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Priority {
    /// p70, floored at `base_fee`.
    Normal,
    /// p90, floored at `high_fee`: a fill worth paying to land first.
    High,
    /// Escalated per-operation inclusion-fee bid in stroops (`i64`),
    /// floored at `High` and strictly capped by `TxConfig::max_fee_stroops`.
    /// Automatically wraps in a CAP-15 `FeeBumpTransaction` when beating
    /// `u32::MAX` (~429.5 XLM/op) requires an `i64` outer fee.
    Escalated(i64),
}

/// The ledgers a transaction may be applied in: `min_ledger` inclusive (the
/// ledger it was built against) to `max_ledger` exclusive (CAP-21). Built
/// only through `try_new`, so a window is never empty or inverted, and an
/// outcome is never classified against bounds that could not have been
/// signed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LedgerWindow {
    min_ledger: u32,
    max_ledger: u32,
}

impl LedgerWindow {
    /// A window from `min_ledger` (inclusive) to `max_ledger` (exclusive).
    ///
    /// # Errors
    ///
    /// `ChainError::Config` when `min_ledger >= max_ledger`: such a window
    /// is empty or inverted and could never have been signed into a
    /// transaction's `LedgerBounds`.
    pub fn try_new(min_ledger: u32, max_ledger: u32) -> Result<Self, ChainError> {
        if min_ledger < max_ledger {
            Ok(Self {
                min_ledger,
                max_ledger,
            })
        } else {
            Err(ChainError::Config(
                "a ledger window needs min_ledger < max_ledger",
            ))
        }
    }

    /// The ledger the transaction was built against; inclusive.
    #[must_use]
    pub fn min_ledger(self) -> u32 {
        self.min_ledger
    }

    /// The ledger after which the transaction can no longer be applied;
    /// exclusive.
    #[must_use]
    pub fn max_ledger(self) -> u32 {
        self.max_ledger
    }
}

/// A signed transaction and what the caller needs to track it.
#[derive(Debug, Clone)]
pub struct Prepared {
    /// The signed envelope, ready for `sendTransaction`.
    pub envelope: TransactionEnvelope,
    /// Its hash, what `getTransaction` is polled by.
    pub hash: TxHash,
    /// The sequence number it consumes.
    pub sequence: i64,
    /// The ledgers this may be applied in: `min_ledger` is `latest_ledger`
    /// at prepare or restore time, so the transaction cannot be applied
    /// before it, and a `NOT_FOUND` only proves the transaction expired
    /// when the RPC's retention still reaches back that far.
    pub window: LedgerWindow,
    /// The total max fee on the outer envelope (plain `u32` widened to `i64`,
    /// or `FeeBumpTransaction.fee` in stroops).
    pub fee: i64,
    /// The resource fee the simulation asked for.
    pub resource_fee: i64,
}

/// How a submitted transaction ended.
#[derive(Debug, Clone)]
pub enum TxOutcome {
    /// Applied and succeeded.
    Succeeded {
        /// The transaction.
        hash: TxHash,
        /// The ledger it landed in.
        ledger: u32,
        /// The host function's return value, when the meta carries one.
        return_value: Option<ScVal>,
    },
    /// Applied and failed; the fee was charged.
    Failed {
        /// The transaction.
        hash: TxHash,
        /// The ledger it failed in.
        ledger: u32,
        /// The pool's error code, when the failure was a contract error.
        contract_error: Option<u32>,
        /// The decoded result.
        result: TransactionResult,
    },
    /// The chain passed the ledger bound without applying it, and the RPC's
    /// retention still reached back to `window`'s `min_ledger`, so the
    /// `NOT_FOUND` is proof, not merely the RPC having forgotten the window:
    /// it never will apply. A retry with a fresh sequence number is safe.
    Expired {
        /// The transaction.
        hash: TxHash,
        /// The window it missed.
        window: LedgerWindow,
        /// The ledger the RPC had when that became certain.
        latest_ledger: u32,
    },
    /// The RPC could not say within the window — either it never answered
    /// in time, it answered `NOT_FOUND` after its retention had already
    /// moved past the transaction's `min_ledger` (which proves nothing), or
    /// a permanent error meant polling could not continue at all. The
    /// transaction may still land; the caller keeps polling `getTransaction`
    /// for `hash` until it does or the chain passes `window`'s `max_ledger`.
    /// When the RPC's retention has moved past the whole window,
    /// reconciliation needs another source: the account's sequence number —
    /// if it has passed `sequence`, this transaction or another one
    /// consumed it.
    Unknown {
        /// The transaction.
        hash: TxHash,
        /// The sequence it would consume if it lands.
        sequence: i64,
        /// The window it was built against.
        window: LedgerWindow,
    },
}

impl TxOutcome {
    /// What this terminal state is called on a log line. A short label
    /// rather than `Debug`, whose `Failed` variant carries a whole decoded
    /// [`TransactionResult`].
    #[must_use]
    pub fn status(&self) -> &'static str {
        match self {
            Self::Succeeded { .. } => "succeeded",
            Self::Failed { .. } => "failed",
            Self::Expired { .. } => "expired",
            Self::Unknown { .. } => "unknown",
        }
    }

    /// The hash every variant carries, whatever the transaction's terminal
    /// state: even a failed, expired or unresolved transaction consumed a
    /// sequence number and is worth recording by its hash.
    #[must_use]
    pub fn hash(&self) -> TxHash {
        match self {
            Self::Succeeded { hash, .. }
            | Self::Failed { hash, .. }
            | Self::Expired { hash, .. }
            | Self::Unknown { hash, .. } => *hash,
        }
    }
}

/// Builds, signs and submits transactions for one signer on one network.
#[derive(Debug, Clone, Copy)]
pub struct Submitter<'a> {
    rpc: &'a RpcClient,
    network: &'a Network,
    signer: &'a Signer,
    config: TxConfig,
}

fn unix_now() -> Result<u64, ChainError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .map_err(|_| ChainError::Config("the system clock is before 1970"))
}

/// Inclusion plus resource fee, which the transaction carries as one `u32`.
fn total_fee(inclusion: u32, resource_fee: i64) -> Result<u32, ChainError> {
    u32::try_from(resource_fee)
        .ok()
        .and_then(|resource| inclusion.checked_add(resource))
        .ok_or_else(|| {
            ChainError::Shape(format!(
                "fee {inclusion} + {resource_fee} does not fit the transaction's u32"
            ))
        })
}

impl<'a> Submitter<'a> {
    /// A submitter for `signer` on `network` through `rpc`.
    #[must_use]
    pub fn new(
        rpc: &'a RpcClient,
        network: &'a Network,
        signer: &'a Signer,
        config: TxConfig,
    ) -> Self {
        Self {
            rpc,
            network,
            signer,
            config,
        }
    }

    /// The account this submitter signs as, and the source account every
    /// transaction it builds — a simulation included — is built against.
    #[must_use]
    pub fn source(&self) -> &str {
        self.signer.address()
    }

    /// The per-operation inclusion-fee bid in stroops (`i64`): p70 floored
    /// at `base_fee`, p90 floored at `high_fee`, or an `Escalated` bid
    /// floored at the `High` tier (later capped by `max_fee_stroops` when
    /// assembling the envelope).
    #[must_use]
    pub fn inclusion_fee(&self, fees: &FeeStats, priority: Priority) -> i64 {
        let high = i64::from(fees.soroban_percentile_90.max(self.config.high_fee));
        match priority {
            Priority::Normal => i64::from(fees.soroban_percentile_70.max(self.config.base_fee)),
            Priority::High => high,
            Priority::Escalated(bid) => bid.max(high),
        }
    }

    /// An unsigned transaction with both ledger bounds: `min_ledger` is the
    /// ledger this was built against — `latest_ledger` at build time — so
    /// the transaction cannot be applied before the ledger it was built
    /// from; `max_ledger` is exclusive. Returns the window alongside the
    /// transaction.
    fn unsigned_with_poll(
        &self,
        operation: Operation,
        sequence: i64,
        latest_ledger: u32,
        fee: u32,
        poll_ledgers: u32,
    ) -> Result<(Transaction, LedgerWindow), ChainError> {
        let now = unix_now()?;
        let max_ledger = latest_ledger
            .checked_add(poll_ledgers)
            .and_then(|ledger| ledger.checked_add(1))
            .ok_or(ChainError::Config("the ledger bound overflows u32"))?;
        // `max_ledger = latest_ledger + poll_ledgers + 1 > latest_ledger`
        // whenever the checked additions above succeeded, so `try_new` can
        // never fail here; it is used anyway, since it is the only way to
        // build a `LedgerWindow`, and the `?` costs nothing.
        let window = LedgerWindow::try_new(latest_ledger, max_ledger)?;
        let tx = Transaction {
            source_account: self.signer.muxed(),
            fee,
            seq_num: SequenceNumber(sequence),
            cond: Preconditions::V2(PreconditionsV2 {
                time_bounds: Some(TimeBounds {
                    min_time: TimePoint(0),
                    // `saturating_add` never actually saturates here: that
                    // would need the system clock to read within 300
                    // seconds of `u64::MAX`, i.e. the year 584942417355.
                    max_time: TimePoint(now.saturating_add(TIME_BOUND_SECS)),
                }),
                ledger_bounds: Some(LedgerBounds {
                    min_ledger: window.min_ledger(),
                    max_ledger: window.max_ledger(),
                }),
                min_seq_num: None,
                min_seq_age: XdrDuration(0),
                min_seq_ledger_gap: 0,
                extra_signers: VecM::default(),
            }),
            memo: Memo::None,
            operations: VecM::try_from(vec![operation]).map_err(XdrError::Xdr)?,
            ext: TransactionExt::V0,
        };
        Ok((tx, window))
    }

    fn unsigned(
        &self,
        operation: Operation,
        sequence: i64,
        latest_ledger: u32,
        fee: u32,
    ) -> Result<(Transaction, LedgerWindow), ChainError> {
        self.unsigned_with_poll(
            operation,
            sequence,
            latest_ledger,
            fee,
            self.config.poll_ledgers,
        )
    }

    /// Simulates `operation` as the signer at `sequence`. A refusal is
    /// `Simulation`, with the contract code when there is one.
    async fn simulate_call(
        &self,
        operation: &Operation,
        sequence: i64,
        latest_ledger: u32,
    ) -> Result<(SimulatedCall, u32), ChainError> {
        let (tx, _) = self.unsigned(operation.clone(), sequence, latest_ledger, 100)?;
        let envelope = TransactionEnvelope::Tx(TransactionV1Envelope {
            tx,
            signatures: VecM::default(),
        });
        let simulation = self.rpc.simulate(&envelope).await?;
        match simulation.outcome {
            SimulationOutcome::Success(call) => Ok((*call, simulation.latest_ledger)),
            SimulationOutcome::Failure {
                message,
                contract_error,
            } => Err(ChainError::Simulation {
                message,
                contract_error,
            }),
        }
    }

    /// Attaches what the simulation produced: the Soroban data, the
    /// authorisation entries (only when the operation has none of its own)
    /// and the total fee.
    fn assemble(
        mut tx: Transaction,
        call: &SimulatedCall,
        inclusion: u32,
    ) -> Result<Transaction, ChainError> {
        tx.fee = total_fee(inclusion, call.min_resource_fee)?;
        tx.ext = TransactionExt::V1(call.transaction_data.clone());
        let mut operations = tx.operations.to_vec();
        if let Some(Operation {
            body: OperationBody::InvokeHostFunction(invoke),
            ..
        }) = operations.first_mut()
        {
            if invoke.auth.is_empty() && !call.auth.is_empty() {
                invoke.auth = VecM::try_from(call.auth.clone()).map_err(XdrError::Xdr)?;
            }
        }
        tx.operations = VecM::try_from(operations).map_err(XdrError::Xdr)?;
        Ok(tx)
    }

    /// Restores the archived entries a simulation reported, consuming one
    /// sequence number, and waits for the restore to land. A `send` failure
    /// that does not prove the envelope was refused — a transport error, an
    /// HTTP or JSON-RPC error, a hash the RPC echoed wrongly — is reported
    /// as `RestoreUnknown` with the restore's handle, since the restore may
    /// still land at that sequence; only `BadSequence` and `Rejected`, which
    /// are refusals before the queue, propagate as themselves.
    async fn restore(
        &self,
        preamble: RestorePreamble,
        sequence: i64,
        latest_ledger: u32,
        inclusion: u32,
    ) -> Result<(), ChainError> {
        let operation = Operation {
            source_account: None,
            body: OperationBody::RestoreFootprint(RestoreFootprintOp {
                ext: ExtensionPoint::V0,
            }),
        };
        let fee = total_fee(inclusion, preamble.min_resource_fee)?;
        let (mut tx, window) = self.unsigned(operation, sequence, latest_ledger, fee)?;
        tx.ext = TransactionExt::V1(preamble.transaction_data);
        let envelope = self.signer.sign(&tx, self.network)?;
        let hash = TxHash(envelope.hash(self.network.id).map_err(XdrError::Xdr)?);
        let prepared = Prepared {
            envelope,
            hash,
            sequence,
            window,
            fee: i64::from(fee),
            resource_fee: preamble.min_resource_fee,
        };
        match self.send(&prepared).await {
            Ok(()) => {}
            Err(refused @ (ChainError::BadSequence | ChainError::Rejected(_))) => {
                return Err(refused)
            }
            Err(error) => {
                tracing::warn!(hash = %prepared.hash, %error, "restore send failed after the envelope may have been accepted");
                return Err(ChainError::RestoreUnknown {
                    hash: prepared.hash,
                    sequence: prepared.sequence,
                    window: prepared.window,
                });
            }
        }
        match self.wait(&prepared).await? {
            TxOutcome::Succeeded { .. } => Ok(()),
            TxOutcome::Unknown {
                hash,
                sequence,
                window,
            } => Err(ChainError::RestoreUnknown {
                hash,
                sequence,
                window,
            }),
            other => Err(ChainError::Restore(format!("{other:?}"))),
        }
    }

    /// Signs `tx` into either a plain v1 envelope or — when `priority` is
    /// [Priority::Escalated] and beating `u32::MAX` per operation requires an
    /// `i64` fee within `max_fee_stroops` — a CAP-15 `FeeBumpTransaction`.
    fn sign_for_priority(
        &self,
        tx: Transaction,
        call: &SimulatedCall,
        priority: Priority,
        desired_per_op: i64,
    ) -> Result<(TransactionEnvelope, i64), ChainError> {
        let resource_fee = call.min_resource_fee;
        if resource_fee < 0 {
            return Err(ChainError::Shape(format!(
                "simulation returned negative resource fee {resource_fee}"
            )));
        }
        match priority {
            Priority::Normal | Priority::High => {
                let inc = u32::try_from(desired_per_op).map_err(|_| {
                    ChainError::Shape(format!("inclusion fee {desired_per_op} does not fit u32"))
                })?;
                let tx = Self::assemble(tx, call, inc)?;
                let fee = i64::from(tx.fee);
                let envelope = self.signer.sign(&tx, self.network)?;
                Ok((envelope, fee))
            }
            Priority::Escalated(_) => {
                let cap = self
                    .config
                    .max_fee_stroops
                    .max(resource_fee.saturating_add(100));
                let desired_plain = desired_per_op.saturating_add(resource_fee);
                let max_plain_per_op = i64::from(u32::MAX).saturating_sub(resource_fee);

                // A CAP-15 FeeBumpTransaction counts as 2 operations (1 inner
                // op + wrapper), so its effective per-op bid is
                // `(outer_fee - resource_fee) / 2`. Only wrap in a fee-bump
                // when both the desired bid and the capped fee-bump per-op bid
                // strictly exceed what a plain `u32::MAX` tx achieves; below
                // that threshold a plain tx bids higher per op at half the
                // surge-pricing exposure.
                let capped_outer = desired_per_op
                    .saturating_mul(2)
                    .saturating_add(resource_fee)
                    .min(cap);
                let fee_bump_per_op = capped_outer.saturating_sub(resource_fee) / 2;

                if desired_plain > i64::from(u32::MAX) && fee_bump_per_op > max_plain_per_op {
                    // Inner tx carries a modest valid inclusion fee so CAP-15's
                    // `outer_per_op >= inner_per_op` always holds.
                    let inner_inclusion = self.config.high_fee.max(100);
                    let inner_tx = Self::assemble(tx, call, inner_inclusion)?;
                    let TransactionEnvelope::Tx(inner_v1) =
                        self.signer.sign(&inner_tx, self.network)?
                    else {
                        return Err(ChainError::Shape(
                            "signer did not return a v1 envelope for fee-bump inner tx".to_string(),
                        ));
                    };
                    let envelope =
                        self.signer
                            .sign_fee_bump(inner_v1, capped_outer, self.network)?;
                    Ok((envelope, capped_outer))
                } else {
                    let capped_plain = desired_plain.min(cap).min(i64::from(u32::MAX));
                    let plain_inc = u32::try_from(capped_plain.saturating_sub(resource_fee))
                        .map_err(|_| {
                            ChainError::Shape(format!(
                                "capped plain inclusion fee for total {capped_plain} does not fit u32"
                            ))
                        })?;
                    let tx = Self::assemble(tx, call, plain_inc)?;
                    let fee = i64::from(tx.fee);
                    let envelope = self.signer.sign(&tx, self.network)?;
                    Ok((envelope, fee))
                }
            }
        }
    }

    /// Steps 1 to 6 of the write path: sequence, build, simulate (restoring
    /// archived entries first when the simulation says so, then simulating
    /// again), assemble, fee, sign.
    pub async fn prepare(
        &self,
        operation: Operation,
        priority: Priority,
    ) -> Result<Prepared, ChainError> {
        self.prepare_with_poll(operation, priority, None).await
    }

    /// Like [Self::prepare], optionally overriding `TxConfig::poll_ledgers`
    /// (for example `Some(1)` in the critical auction block 190–205 window).
    pub async fn prepare_with_poll(
        &self,
        operation: Operation,
        priority: Priority,
        poll_ledgers: Option<u32>,
    ) -> Result<Prepared, ChainError> {
        let poll = poll_ledgers.unwrap_or(self.config.poll_ledgers).max(1);
        let account = self.rpc.account(self.signer.address()).await?;
        let fees = self.rpc.fee_stats().await?;
        let desired_per_op = self.inclusion_fee(&fees, priority);
        let mut sequence = account
            .sequence
            .checked_add(1)
            .ok_or_else(|| ChainError::Shape("the account sequence overflows i64".to_string()))?;
        let (mut call, mut latest_ledger) = self
            .simulate_call(&operation, sequence, account.latest_ledger)
            .await?;
        if let Some(preamble) = call.restore.take() {
            let restore_inc = u32::try_from(desired_per_op.min(i64::from(self.config.high_fee)))
                .unwrap_or(self.config.high_fee);
            self.restore(preamble, sequence, latest_ledger, restore_inc)
                .await?;
            sequence = sequence.checked_add(1).ok_or_else(|| {
                ChainError::Shape("the account sequence overflows i64".to_string())
            })?;
            (call, latest_ledger) = self
                .simulate_call(&operation, sequence, latest_ledger)
                .await?;
            if call.restore.is_some() {
                return Err(ChainError::Restore(
                    "archived entries remain after a restore".to_string(),
                ));
            }
        }
        let (tx, window) = self.unsigned_with_poll(operation, sequence, latest_ledger, 0, poll)?;
        let (envelope, fee) = self.sign_for_priority(tx, &call, priority, desired_per_op)?;
        let hash = TxHash(envelope.hash(self.network.id).map_err(XdrError::Xdr)?);
        Ok(Prepared {
            envelope,
            hash,
            sequence,
            window,
            fee,
            resource_fee: call.min_resource_fee,
        })
    }

    /// Asks the contract what it makes of `operation`, and does nothing
    /// else: it reads the source account, builds the transaction
    /// **unsigned**, simulates it, and returns the answer.
    ///
    /// This is the one path into this module that never produces a
    /// signature, never restores an archived entry and never calls
    /// `sendTransaction` — which is what makes it the path a dry-run may
    /// take. `prepare` and `submit` both sign, and `prepare` submits a
    /// `RestoreFootprint` transaction of its own when a simulation reports
    /// archived entries; a caller that must not spend this key's sequence
    /// number must call this instead of either. `DRY_RUN` is not read here
    /// — the caller owns that decision — so the guarantee this method
    /// offers is unconditional rather than a mode.
    ///
    /// A simulation reporting archived entries comes back as
    /// [`Judgment::NeedsRestore`]: not a refusal and not an error, because
    /// what the contract would say about the operation itself is simply
    /// unknown until those entries are restored, and restoring them is a
    /// submission, which this method does not make.
    ///
    /// # Errors
    ///
    /// [`ChainError`] when the operation could not be judged at all: the
    /// account read or the simulation request failed, or the sequence
    /// number overflows. A contract's refusal is not one of those — it is
    /// [`Judgment::Refused`], carrying the pool's error code when the
    /// refusal decoded to one.
    pub async fn simulate_only(&self, operation: &Operation) -> Result<Judgment, ChainError> {
        let account = self.rpc.account(self.signer.address()).await?;
        let sequence = account
            .sequence
            .checked_add(1)
            .ok_or_else(|| ChainError::Shape("the account sequence overflows i64".to_string()))?;
        match self
            .simulate_call(operation, sequence, account.latest_ledger)
            .await
        {
            Ok((call, _)) if call.restore.is_some() => Ok(Judgment::NeedsRestore),
            Ok(_) => Ok(Judgment::Accepted),
            Err(ChainError::Simulation {
                message,
                contract_error,
            }) => Ok(Judgment::Refused {
                contract_error,
                message,
            }),
            Err(other) => Err(other),
        }
    }
}

/// What the contract made of an operation it was shown but never asked to
/// sign — [`Submitter::simulate_only`]'s answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Judgment {
    /// The host ran the call and would let it through.
    Accepted,
    /// The host refused it: the pool's error code, when the refusal decoded
    /// to one, and the RPC's diagnostic text. A refusal with no code is a
    /// trap or a malformed envelope, which is a refusal all the same.
    Refused {
        /// The pool's error code, when the refusal carried one.
        contract_error: Option<u32>,
        /// The RPC's text, diagnostic log included.
        message: String,
    },
    /// The operation's footprint holds archived entries, so the host could
    /// not judge the call itself. Restoring them consumes a sequence number
    /// and costs a resource fee, so it is [`Submitter::submit`]'s business
    /// and never a simulate-only caller's.
    NeedsRestore,
}

/// What a `getTransaction` answer means for a transaction identified by
/// `hash` and bounded by `window`: a terminal outcome, or `None` while the
/// transaction may still land. Two things must both hold for a `NotFound`
/// to become `Expired`: the chain must have passed `window`'s upper bound
/// (`latest_ledger >= window.max_ledger()`), and the RPC's retention must
/// still reach back to its lower bound (`oldest_ledger <=
/// window.min_ledger()`) — otherwise the `NOT_FOUND` only reflects that the
/// RPC no longer holds the ledgers in question, not that the transaction
/// never applied, so this returns `None` and the caller keeps polling until
/// the wait cap yields `Unknown`. Takes the hash and window rather than a
/// whole `Prepared` so a caller resuming an `Unknown` outcome — which
/// carries only those fields, not a `Prepared` — can call it too.
#[must_use]
pub fn classify(
    status: TransactionStatus,
    hash: TxHash,
    window: LedgerWindow,
) -> Option<TxOutcome> {
    match status {
        TransactionStatus::Success {
            ledger,
            return_value,
            ..
        } => Some(TxOutcome::Succeeded {
            hash,
            ledger,
            return_value,
        }),
        TransactionStatus::Failed {
            ledger,
            result,
            contract_error,
            ..
        } => Some(TxOutcome::Failed {
            hash,
            ledger,
            contract_error,
            result,
        }),
        TransactionStatus::NotFound {
            latest_ledger,
            oldest_ledger,
        } if latest_ledger >= window.max_ledger() && oldest_ledger <= window.min_ledger() => {
            Some(TxOutcome::Expired {
                hash,
                window,
                latest_ledger,
            })
        }
        TransactionStatus::NotFound { .. } => None,
    }
}

/// Whether `error` is worth retrying while polling for a transaction's
/// outcome: a transport failure or an HTTP 429/5xx status can plausibly
/// resolve on the next poll of the same query. Anything else — a JSON-RPC
/// error object, an unreadable response body, or any other HTTP status —
/// means the request itself was rejected, and polling again cannot change
/// that, so `wait_for` stops polling immediately and reports `Unknown`
/// rather than retrying toward one at the wait cap.
fn is_transient(error: &ChainError) -> bool {
    matches!(
        error,
        ChainError::Transport(_) | ChainError::Http(429 | 500..=599)
    )
}

impl Submitter<'_> {
    /// `sendTransaction`, retrying a `TRY_AGAIN_LATER` once after a pause. A
    /// `TxBadSeq` rejection is `BadSequence`: the plan is stale and must be
    /// rebuilt, never resent. Any other rejection is `Rejected`. A `Pending`
    /// or `Duplicate` outcome is checked against the envelope's own hash: a
    /// mismatch is `Shape`, since the RPC returning a hash for a different
    /// transaction than the one just sent means this client's assumptions
    /// about the wire shape are wrong, which is worth failing loudly over
    /// rather than polling under the wrong hash forever.
    ///
    /// An `Err` from `send` does not prove the envelope was not forwarded:
    /// the request can fail (transport, an HTTP status, a JSON-RPC error, or
    /// the hash mismatch above) after the RPC has already queued it. The
    /// caller still holds `Prepared` either way; one that must be sure may
    /// `wait` on it before retrying, since a transaction that did land will
    /// be found under that hash regardless of what `send` returned.
    pub async fn send(&self, prepared: &Prepared) -> Result<(), ChainError> {
        let mut retried = false;
        loop {
            let status = self.rpc.send(&prepared.envelope).await?;
            match status.outcome {
                SendOutcome::Pending | SendOutcome::Duplicate => {
                    let (returned, expected) = (status.hash, prepared.hash);
                    if returned != expected {
                        return Err(ChainError::Shape(format!(
                            "sendTransaction returned hash {returned} for envelope hash {expected}"
                        )));
                    }
                    return Ok(());
                }
                SendOutcome::TryAgainLater if !retried => {
                    retried = true;
                    tokio::time::sleep(self.config.send_retry_pause).await;
                }
                SendOutcome::TryAgainLater => {
                    return Err(ChainError::Rejected("TRY_AGAIN_LATER twice".to_string()));
                }
                SendOutcome::Error {
                    result,
                    contract_error,
                } => {
                    if let Some(TransactionResult {
                        result: TransactionResultResult::TxBadSeq,
                        ..
                    }) = result
                    {
                        return Err(ChainError::BadSequence);
                    }
                    return Err(ChainError::Rejected(format!(
                        "{result:?} (contract error {contract_error:?})"
                    )));
                }
            }
        }
    }

    /// This is how a queue resumes an `Unknown` outcome from the hash,
    /// sequence and window it recorded before sending, after a restart or a
    /// send that timed out — the fields `Unknown` carries and `Prepared`
    /// does not outlive.
    ///
    /// Polls `getTransaction` until the outcome is terminal, the chain has
    /// passed the ledger bound and the RPC's retention still proves it
    /// (`Expired`), or the wait cap passes without a provable answer
    /// (`Unknown`, carrying the same fields for a later resumption). Only a
    /// transient failure — a transport error, or an HTTP 429/5xx status — is
    /// retried while polling; a permanent one — a JSON-RPC error object, a
    /// malformed response or any other HTTP status — stops polling right
    /// away and is reported as `Unknown` rather than propagated as an
    /// error, because only the chain itself can say what became of a
    /// transaction that may already have been sent, and polling the same
    /// query again cannot change what the RPC just said about it. This
    /// never returns `Err` while the transaction could still be in flight:
    /// the caller keeps the hash, sequence and window either way.
    pub async fn wait_for(
        &self,
        hash: TxHash,
        sequence: i64,
        window: LedgerWindow,
    ) -> Result<TxOutcome, ChainError> {
        // `wait_cap` is bounded by `TX_POLL_LEDGERS`'s ceiling, so the
        // addition cannot overflow; a checked add keeps that a configuration
        // fact rather than a panic if the ceiling ever moves.
        let deadline = Instant::now()
            .checked_add(self.config.wait_cap)
            .unwrap_or_else(Instant::now);
        loop {
            match self.rpc.transaction(&hash).await {
                Ok(status) => {
                    if let Some(outcome) = classify(status, hash, window) {
                        return Ok(outcome);
                    }
                }
                Err(error) if is_transient(&error) => {
                    tracing::warn!(%hash, %error, "getTransaction failed; polling again");
                }
                Err(error) => {
                    tracing::error!(
                        %hash,
                        %error,
                        "getTransaction failed permanently; the outcome is unknown"
                    );
                    return Ok(TxOutcome::Unknown {
                        hash,
                        sequence,
                        window,
                    });
                }
            }
            if Instant::now() >= deadline {
                return Ok(TxOutcome::Unknown {
                    hash,
                    sequence,
                    window,
                });
            }
            tokio::time::sleep(self.config.poll_interval).await;
        }
    }

    /// `wait_for` on the hash, sequence and window `prepared` carries.
    pub async fn wait(&self, prepared: &Prepared) -> Result<TxOutcome, ChainError> {
        self.wait_for(prepared.hash, prepared.sequence, prepared.window)
            .await
    }

    /// The whole write path: prepare, send, wait. A convenience: any error
    /// after `prepare` loses the handle — `send` failing for any reason
    /// (transport, an HTTP status, a JSON-RPC error, or a hash mismatch), or
    /// a restore inside `prepare` ending `Unknown`, whose handle then
    /// travels only inside `ChainError::RestoreUnknown` — while a permanent
    /// polling failure after a successful send does not, because `wait`
    /// reports it as `Unknown` rather than an `Err`. A submission queue uses
    /// `prepare`, records the returned `Prepared`, then calls `send` and
    /// `wait` itself, and resumes an interrupted submission with `wait_for`
    /// from the hash, sequence and window it persisted rather than
    /// resending a stale plan (section 8 of the spec).
    pub async fn submit(
        &self,
        operation: Operation,
        priority: Priority,
    ) -> Result<TxOutcome, ChainError> {
        let prepared = self.prepare(operation, priority).await?;
        tracing::info!(
            hash = %prepared.hash,
            sequence = prepared.sequence,
            max_ledger = prepared.window.max_ledger(),
            fee = prepared.fee,
            "sending transaction"
        );
        self.send(&prepared).await?;
        self.wait(&prepared).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chain::rpc::RpcClient;
    use crate::chain::script::{
        account_entry_b64, diagnostic_error_b64, meta_v4_b64, result_b64, scval_b64,
        transaction_data_b64, ScriptedRpc,
    };
    use crate::chain::xdr::encode::{address, from_base64, invoke_contract_op, to_base64};
    use serde_json::json;
    use stellar_xdr::{
        LedgerKey, LedgerKeyAccount, OperationBody, Preconditions, TransactionEnvelope,
        TransactionExt, TransactionResultResult, VecM,
    };

    const POOL: &str = "CAJJZSGMMM3PD7N33TAPHGBUGTB43OC73HVIK2L2G6BNGGGYOSSYBXBD";

    fn signer() -> Signer {
        let key = ed25519_dalek::SigningKey::from_bytes(&[9_u8; 32]);
        Signer::from_secret(&stellar_strkey::ed25519::PrivateKey(key.to_bytes()).to_string())
            .unwrap()
    }

    fn config() -> TxConfig {
        TxConfig {
            poll_interval: Duration::from_millis(5),
            send_retry_pause: Duration::from_millis(5),
            wait_cap: Duration::from_millis(200),
            ..TxConfig::new(5_000, 10_000, 3)
        }
    }

    fn operation() -> Operation {
        invoke_contract_op(POOL, "bad_debt", vec![address(signer().address()).unwrap()]).unwrap()
    }

    fn script_account(rpc: &ScriptedRpc, sequence: i64, ledger: u32) {
        let key = LedgerKey::Account(LedgerKeyAccount {
            account_id: signer().account_id(),
        });
        rpc.expect(
            "getLedgerEntries",
            json!({"latestLedger": ledger, "entries": [
                {"key": to_base64(&key).unwrap(), "xdr": account_entry_b64(signer().address(), sequence), "lastModifiedLedgerSeq": 1}
            ]}),
        );
    }

    fn script_fees(rpc: &ScriptedRpc, percentile_70: u32, percentile_90: u32) {
        rpc.expect(
            "getFeeStats",
            json!({"sorobanInclusionFee": {"p70": percentile_70.to_string(), "p90": percentile_90.to_string()},
                   "inclusionFee": {"p70": "100", "p90": "100"}, "latestLedger": 100}),
        );
    }

    fn script_simulation(
        rpc: &ScriptedRpc,
        resource_fee: i64,
        ledger: u32,
        restore_fee: Option<i64>,
    ) {
        let mut body = json!({"transactionData": transaction_data_b64(resource_fee), "events": [],
                              "minResourceFee": resource_fee.to_string(),
                              "results": [{"auth": [], "xdr": scval_b64(&ScVal::Void)}],
                              "latestLedger": ledger});
        if let Some(fee) = restore_fee {
            body["restorePreamble"] = json!({"minResourceFee": fee.to_string(), "transactionData": transaction_data_b64(fee)});
        }
        rpc.expect("simulateTransaction", body);
    }

    fn sent_transaction(rpc: &ScriptedRpc, index: usize) -> Transaction {
        let params = rpc.calls("sendTransaction");
        let envelope: TransactionEnvelope =
            from_base64(params[index]["transaction"].as_str().unwrap()).unwrap();
        let TransactionEnvelope::Tx(v1) = envelope else {
            panic!("expected a v1 envelope")
        };
        v1.tx
    }

    fn unix_now() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
    }

    #[tokio::test]
    async fn prepare_builds_a_bounded_signed_transaction_with_the_fee_policy() {
        let rpc = ScriptedRpc::start().await;
        script_account(&rpc, 41, 100);
        script_fees(&rpc, 200, 9_000);
        script_simulation(&rpc, 446_953, 100, None);
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = Submitter::new(&client, &network, &signer, config());

        let started = unix_now();
        let prepared = submitter
            .prepare(operation(), Priority::Normal)
            .await
            .unwrap();
        assert_eq!(prepared.sequence, 42);
        assert_eq!(
            prepared.window.max_ledger(),
            104,
            "latest 100 + poll 3 + 1, exclusive"
        );
        assert_eq!(
            prepared.fee,
            5_000 + 446_953,
            "p70 200 is below the 5000 floor"
        );
        assert_eq!(prepared.resource_fee, 446_953);
        let TransactionEnvelope::Tx(v1) = &prepared.envelope else {
            panic!("v1")
        };
        assert_eq!(v1.signatures.len(), 1);
        assert_eq!(v1.tx.seq_num.0, 42);
        assert_eq!(v1.tx.source_account, signer.muxed());
        assert_eq!(i64::from(v1.tx.fee), prepared.fee);
        let Preconditions::V2(cond) = &v1.tx.cond else {
            panic!("v2 preconditions")
        };
        let time = cond.time_bounds.as_ref().unwrap();
        assert_eq!(time.min_time.0, 0);
        // One clock read taken before `prepare`, and a minute of slack above
        // it, so a paused or slow run cannot fail this on timing.
        assert!(
            (started + TIME_BOUND_SECS..=started + TIME_BOUND_SECS + 60).contains(&time.max_time.0),
            "max_time {} is not within a minute above {started} + {TIME_BOUND_SECS}",
            time.max_time.0
        );
        let ledgers = cond.ledger_bounds.as_ref().unwrap();
        assert_eq!(
            (ledgers.min_ledger, ledgers.max_ledger),
            (100, 104),
            "the lower bound is the ledger the transaction was built against"
        );
        assert_eq!(prepared.window.min_ledger(), 100);
        let TransactionExt::V1(data) = &v1.tx.ext else {
            panic!("soroban data attached")
        };
        assert_eq!(data.resource_fee, 446_953);
        assert_eq!(prepared.hash.0, prepared.envelope.hash(network.id).unwrap());
        // The simulation saw the real source account and sequence, unsigned.
        let simulated: TransactionEnvelope = from_base64(
            rpc.calls("simulateTransaction")[0]["transaction"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        let TransactionEnvelope::Tx(sim) = simulated else {
            panic!("v1")
        };
        assert_eq!((sim.tx.seq_num.0, sim.signatures.len()), (42, 0));
        assert_eq!(sim.tx.source_account, signer.muxed());
        assert_eq!(rpc.remaining(), 0);
    }

    #[tokio::test]
    async fn the_inclusion_fee_is_the_percentile_floored_by_priority() {
        let rpc = ScriptedRpc::start().await;
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = Submitter::new(&client, &network, &signer, config());
        let fees = FeeStats {
            soroban_percentile_70: 7_000,
            soroban_percentile_90: 9_000,
            latest_ledger: 1,
        };
        assert_eq!(submitter.inclusion_fee(&fees, Priority::Normal), 7_000);
        assert_eq!(submitter.inclusion_fee(&fees, Priority::High), 10_000);
        let quiet = FeeStats {
            soroban_percentile_70: 100,
            soroban_percentile_90: 100,
            latest_ledger: 1,
        };
        assert_eq!(submitter.inclusion_fee(&quiet, Priority::Normal), 5_000);
        assert_eq!(submitter.inclusion_fee(&quiet, Priority::High), 10_000);
        let busy = FeeStats {
            soroban_percentile_70: 20_000,
            soroban_percentile_90: 30_000,
            latest_ledger: 1,
        };
        assert_eq!(submitter.inclusion_fee(&busy, Priority::High), 30_000);
    }

    #[tokio::test]
    async fn prepare_restores_archived_entries_then_simulates_again() {
        let rpc = ScriptedRpc::start().await;
        script_account(&rpc, 41, 100);
        script_fees(&rpc, 200, 200);
        script_simulation(&rpc, 10, 100, Some(77));
        rpc.expect(
            "sendTransaction",
            json!({"status": "PENDING", "hash": "$ENVELOPE_HASH", "latestLedger": 100}),
        );
        rpc.expect(
            "getTransaction",
            json!({"status": "SUCCESS", "latestLedger": 101, "oldestLedger": 1, "ledger": 101,
                   "resultXdr": result_b64(TransactionResultResult::TxSuccess(VecM::default())),
                   "resultMetaXdr": meta_v4_b64(None, vec![])}),
        );
        script_simulation(&rpc, 500, 101, None);
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = Submitter::new(&client, &network, &signer, config());

        let prepared = submitter
            .prepare(operation(), Priority::Normal)
            .await
            .unwrap();
        assert_eq!(prepared.sequence, 43, "the restore consumed sequence 42");
        assert_eq!(prepared.fee, 5_000 + 500);
        assert_eq!(
            prepared.window.max_ledger(),
            105,
            "bounded from the second simulation's ledger"
        );
        let restore = sent_transaction(&rpc, 0);
        assert_eq!(restore.seq_num.0, 42);
        assert!(matches!(
            restore.operations[0].body,
            OperationBody::RestoreFootprint(_)
        ));
        assert_eq!(restore.fee, 5_000 + 77);
        let TransactionExt::V1(data) = &restore.ext else {
            panic!("restore data attached")
        };
        assert_eq!(data.resource_fee, 77);
        assert_eq!(rpc.calls("simulateTransaction").len(), 2);
        assert_eq!(rpc.remaining(), 0);
    }

    #[tokio::test]
    async fn a_failed_restore_is_a_restore_error() {
        let rpc = ScriptedRpc::start().await;
        script_account(&rpc, 41, 100);
        script_fees(&rpc, 200, 200);
        script_simulation(&rpc, 10, 100, Some(77));
        rpc.expect(
            "sendTransaction",
            json!({"status": "PENDING", "hash": "$ENVELOPE_HASH", "latestLedger": 100}),
        );
        rpc.expect(
            "getTransaction",
            json!({"status": "FAILED", "latestLedger": 101, "oldestLedger": 1, "ledger": 101,
                   "resultXdr": result_b64(TransactionResultResult::TxInsufficientBalance),
                   "resultMetaXdr": meta_v4_b64(None, vec![])}),
        );
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = Submitter::new(&client, &network, &signer, config());
        assert!(matches!(
            submitter
                .prepare(operation(), Priority::Normal)
                .await
                .unwrap_err(),
            ChainError::Restore(_)
        ));
    }

    #[tokio::test]
    async fn a_restore_whose_send_fails_after_acceptance_returns_its_handle() {
        // The RPC queues the restore (PENDING) but echoes a hash that is not
        // the envelope's: `send` refuses, yet the restore may land at
        // sequence 42, so the caller gets its handle, not a shape error.
        let rpc = ScriptedRpc::start().await;
        script_account(&rpc, 41, 100);
        script_fees(&rpc, 200, 200);
        script_simulation(&rpc, 10, 100, Some(77));
        rpc.expect(
            "sendTransaction",
            json!({"status": "PENDING", "hash": "ab".repeat(32), "latestLedger": 100}),
        );
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = Submitter::new(&client, &network, &signer, config());
        let error = submitter
            .prepare(operation(), Priority::Normal)
            .await
            .unwrap_err();
        assert!(
            matches!(error, ChainError::RestoreUnknown { sequence: 42, .. }),
            "{error:?}"
        );
        assert!(rpc.calls("getTransaction").is_empty());
    }

    #[tokio::test]
    async fn a_restore_whose_outcome_is_unknown_returns_its_handle() {
        // A permanent `getTransaction` error after the restore was sent
        // means `wait` cannot say what became of it: `restore` must keep
        // the hash, sequence and window in `RestoreUnknown` rather than
        // flattening them into `Restore`'s opaque string, since the
        // transaction may still land and only those fields let a caller
        // resume it with `wait_for`.
        let rpc = ScriptedRpc::start().await;
        script_account(&rpc, 41, 100);
        script_fees(&rpc, 200, 200);
        script_simulation(&rpc, 10, 100, Some(77));
        rpc.expect(
            "sendTransaction",
            json!({"status": "PENDING", "hash": "$ENVELOPE_HASH", "latestLedger": 100}),
        );
        rpc.expect_error("getTransaction", -32_602, "invalid hash");
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = Submitter::new(&client, &network, &signer, config());

        let error = submitter
            .prepare(operation(), Priority::Normal)
            .await
            .unwrap_err();
        assert!(
            matches!(error, ChainError::RestoreUnknown { sequence: 42, .. }),
            "{error:?}"
        );
        assert_eq!(rpc.remaining(), 0);
    }

    #[tokio::test]
    async fn a_simulation_failure_surfaces_the_contract_error() {
        let rpc = ScriptedRpc::start().await;
        script_account(&rpc, 41, 100);
        script_fees(&rpc, 200, 200);
        rpc.expect(
            "simulateTransaction",
            json!({"error": "HostError: Error(Contract, #1212)", "events": [diagnostic_error_b64(1212)], "latestLedger": 100}),
        );
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = Submitter::new(&client, &network, &signer, config());
        let error = submitter
            .prepare(operation(), Priority::Normal)
            .await
            .unwrap_err();
        assert!(
            matches!(
                error,
                ChainError::Simulation {
                    contract_error: Some(1212),
                    ..
                }
            ),
            "{error:?}"
        );
        assert!(
            rpc.calls("sendTransaction").is_empty(),
            "nothing is sent after a failed simulation"
        );
    }

    /// The guarantee `simulate_only` exists for: a simulation whose
    /// footprint holds archived entries is reported, not acted on.
    /// `prepare` answers the same preamble by signing and sending a
    /// `RestoreFootprint` transaction; this path sends nothing, and never
    /// reads fee stats either, because it has no transaction to pay for.
    #[tokio::test]
    async fn simulate_only_reports_an_archived_footprint_and_restores_nothing() {
        let rpc = ScriptedRpc::start().await;
        script_account(&rpc, 41, 100);
        script_simulation(&rpc, 1_000, 100, Some(500));
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = Submitter::new(&client, &network, &signer, config());

        let judgment = submitter.simulate_only(&operation()).await.unwrap();

        assert_eq!(judgment, Judgment::NeedsRestore);
        assert!(
            rpc.calls("sendTransaction").is_empty(),
            "a simulate-only call never sends, a restore least of all"
        );
        assert!(
            rpc.calls("getFeeStats").is_empty(),
            "and never prices a transaction it is not going to build"
        );
        assert_eq!(
            rpc.calls("simulateTransaction").len(),
            1,
            "one simulation: there is no second one, because there was no \
             restore in between"
        );
    }

    /// The envelope it simulates carries no signature at all, and the
    /// contract's refusal comes back as a value rather than an error.
    #[tokio::test]
    async fn simulate_only_simulates_an_unsigned_envelope() {
        let rpc = ScriptedRpc::start().await;
        script_account(&rpc, 41, 100);
        rpc.expect(
            "simulateTransaction",
            json!({"error": "HostError: Error(Contract, #1214)", "events": [diagnostic_error_b64(1214)], "latestLedger": 100}),
        );
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = Submitter::new(&client, &network, &signer, config());

        let judgment = submitter.simulate_only(&operation()).await.unwrap();

        assert_eq!(
            judgment,
            Judgment::Refused {
                contract_error: Some(1214),
                message: "HostError: Error(Contract, #1214)".to_string(),
            }
        );
        let simulated = rpc.calls("simulateTransaction");
        let envelope: TransactionEnvelope =
            from_base64(simulated[0]["transaction"].as_str().unwrap()).unwrap();
        let TransactionEnvelope::Tx(v1) = envelope else {
            panic!("expected a v1 envelope")
        };
        assert!(
            v1.signatures.is_empty(),
            "the envelope this key was shown to the network in carries no \
             signature of its own"
        );
    }

    fn prepared(max_ledger: u32) -> Prepared {
        let envelope = crate::chain::xdr::encode::simulation_envelope(operation()).unwrap();
        Prepared {
            envelope,
            hash: TxHash([0x42; 32]),
            sequence: 42,
            window: LedgerWindow::try_new(100, max_ledger).unwrap(),
            fee: 100,
            resource_fee: 0,
        }
    }

    fn submitter_for<'a>(
        client: &'a RpcClient,
        network: &'a Network,
        signer: &'a Signer,
    ) -> Submitter<'a> {
        // The test config: millisecond pauses, a 200 ms wait cap.
        Submitter::new(client, network, signer, config())
    }

    #[tokio::test]
    async fn send_retries_try_again_later_exactly_once() {
        let hash = "42".repeat(32);
        let rpc = ScriptedRpc::start().await;
        rpc.expect(
            "sendTransaction",
            json!({"status": "TRY_AGAIN_LATER", "hash": hash, "latestLedger": 1}),
        );
        rpc.expect(
            "sendTransaction",
            json!({"status": "PENDING", "hash": hash, "latestLedger": 1}),
        );
        rpc.expect(
            "sendTransaction",
            json!({"status": "TRY_AGAIN_LATER", "hash": hash, "latestLedger": 1}),
        );
        rpc.expect(
            "sendTransaction",
            json!({"status": "TRY_AGAIN_LATER", "hash": hash, "latestLedger": 1}),
        );
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = submitter_for(&client, &network, &signer);
        submitter.send(&prepared(104)).await.unwrap();
        assert!(matches!(
            submitter.send(&prepared(104)).await.unwrap_err(),
            ChainError::Rejected(_)
        ));
        assert_eq!(rpc.calls("sendTransaction").len(), 4);
    }

    #[tokio::test]
    async fn a_bad_sequence_at_send_is_bad_sequence_and_other_rejections_are_rejected() {
        let hash = "42".repeat(32);
        let rpc = ScriptedRpc::start().await;
        rpc.expect(
            "sendTransaction",
            json!({"status": "ERROR", "hash": hash, "latestLedger": 1,
                   "errorResultXdr": result_b64(TransactionResultResult::TxBadSeq)}),
        );
        rpc.expect(
            "sendTransaction",
            json!({"status": "ERROR", "hash": hash, "latestLedger": 1,
                   "errorResultXdr": result_b64(TransactionResultResult::TxInsufficientFee)}),
        );
        rpc.expect(
            "sendTransaction",
            json!({"status": "DUPLICATE", "hash": hash, "latestLedger": 1}),
        );
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = submitter_for(&client, &network, &signer);
        assert!(matches!(
            submitter.send(&prepared(104)).await.unwrap_err(),
            ChainError::BadSequence
        ));
        assert!(matches!(
            submitter.send(&prepared(104)).await.unwrap_err(),
            ChainError::Rejected(_)
        ));
        submitter.send(&prepared(104)).await.unwrap();
    }

    #[tokio::test]
    async fn send_refuses_a_hash_that_is_not_the_envelopes() {
        // A `PENDING`/`DUPLICATE` outcome is trusted only when the RPC
        // echoes back the hash of the envelope this client actually sent;
        // any other hash means the wire shape is not what this client
        // assumes, which must fail loudly rather than poll under the wrong
        // hash forever.
        let rpc = ScriptedRpc::start().await;
        rpc.expect(
            "sendTransaction",
            json!({"status": "PENDING", "hash": "ab".repeat(32), "latestLedger": 1}),
        );
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = submitter_for(&client, &network, &signer);
        assert!(matches!(
            submitter.send(&prepared(104)).await.unwrap_err(),
            ChainError::Shape(_)
        ));
    }

    #[test]
    fn classify_decides_from_the_status_and_the_ledger_bound() {
        let prepared = prepared(104);
        let success = TransactionStatus::Success {
            ledger: 102,
            latest_ledger: 102,
            return_value: Some(ScVal::U32(7)),
        };
        assert!(matches!(
            classify(success, prepared.hash, prepared.window),
            Some(TxOutcome::Succeeded {
                ledger: 102,
                return_value: Some(ScVal::U32(7)),
                ..
            })
        ));
        let result: TransactionResult = from_base64(&result_b64(
            TransactionResultResult::TxFailed(VecM::default()),
        ))
        .unwrap();
        let failed = TransactionStatus::Failed {
            ledger: 103,
            latest_ledger: 103,
            result,
            contract_error: Some(1205),
        };
        assert!(matches!(
            classify(failed, prepared.hash, prepared.window),
            Some(TxOutcome::Failed {
                ledger: 103,
                contract_error: Some(1205),
                ..
            })
        ));
        assert!(classify(
            TransactionStatus::NotFound {
                latest_ledger: 103,
                oldest_ledger: 1
            },
            prepared.hash,
            prepared.window
        )
        .is_none());
        assert!(matches!(
            classify(
                TransactionStatus::NotFound {
                    latest_ledger: 104,
                    oldest_ledger: 1
                },
                prepared.hash,
                prepared.window
            ),
            Some(TxOutcome::Expired {
                latest_ledger: 104,
                ..
            })
        ));
    }

    #[test]
    fn classify_never_calls_a_transaction_expired_when_the_rpc_forgot_the_window() {
        // The chain has passed max_ledger (104), but the RPC's oldest_ledger
        // (103) has already moved past min_ledger (100): its NOT_FOUND
        // cannot distinguish "never applied" from "applied in a ledger this
        // RPC no longer retains", so classify refuses to call it Expired.
        let hash = TxHash([0x42; 32]);
        assert!(classify(
            TransactionStatus::NotFound {
                latest_ledger: 104,
                oldest_ledger: 103
            },
            hash,
            LedgerWindow::try_new(100, 104).unwrap()
        )
        .is_none());
    }

    #[test]
    fn a_ledger_window_must_not_be_empty_or_inverted() {
        assert!(matches!(
            LedgerWindow::try_new(5, 5),
            Err(ChainError::Config(_))
        ));
        assert!(matches!(
            LedgerWindow::try_new(6, 5),
            Err(ChainError::Config(_))
        ));
        assert!(LedgerWindow::try_new(5, 6).is_ok());
    }

    #[tokio::test]
    async fn wait_polls_until_a_terminal_status_or_expiry() {
        let rpc = ScriptedRpc::start().await;
        let not_found = |latest: u32| json!({"status": "NOT_FOUND", "latestLedger": latest, "oldestLedger": 1, "ledger": 0});
        rpc.expect("getTransaction", not_found(101));
        rpc.expect("getTransaction", not_found(102));
        rpc.expect(
            "getTransaction",
            json!({"status": "SUCCESS", "latestLedger": 102, "oldestLedger": 1, "ledger": 102,
                   "resultXdr": result_b64(TransactionResultResult::TxSuccess(VecM::default())),
                   "resultMetaXdr": meta_v4_b64(Some(ScVal::U32(7)), vec![])}),
        );
        rpc.expect("getTransaction", not_found(104));
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = submitter_for(&client, &network, &signer);
        let outcome = submitter.wait(&prepared(104)).await.unwrap();
        assert!(
            matches!(
                outcome,
                TxOutcome::Succeeded {
                    ledger: 102,
                    return_value: Some(ScVal::U32(7)),
                    ..
                }
            ),
            "{outcome:?}"
        );
        assert_eq!(rpc.calls("getTransaction").len(), 3);
        let expired = submitter.wait(&prepared(104)).await.unwrap();
        assert!(
            matches!(
                expired,
                TxOutcome::Expired {
                    window,
                    latest_ledger: 104,
                    ..
                } if window.max_ledger() == 104
            ),
            "{expired:?}"
        );
    }

    #[tokio::test]
    async fn wait_for_resumes_from_the_recorded_fields() {
        // No `Prepared` in sight: a queue resuming an `Unknown` outcome
        // after a restart has only the hash, sequence and bound it
        // persisted, not the envelope that produced them.
        let rpc = ScriptedRpc::start().await;
        rpc.expect(
            "getTransaction",
            json!({"status": "NOT_FOUND", "latestLedger": 101, "oldestLedger": 1, "ledger": 0}),
        );
        rpc.expect(
            "getTransaction",
            json!({"status": "SUCCESS", "latestLedger": 102, "oldestLedger": 1, "ledger": 102,
                   "resultXdr": result_b64(TransactionResultResult::TxSuccess(VecM::default())),
                   "resultMetaXdr": meta_v4_b64(Some(ScVal::U32(7)), vec![])}),
        );
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = submitter_for(&client, &network, &signer);
        let hash = TxHash([0x42; 32]);
        let window = LedgerWindow::try_new(100, 104).unwrap();
        let outcome = submitter.wait_for(hash, 42, window).await.unwrap();
        assert!(
            matches!(
                outcome,
                TxOutcome::Succeeded {
                    hash: resumed,
                    ledger: 102,
                    ..
                } if resumed == hash
            ),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn wait_for_reports_unknown_on_a_permanent_rpc_error() {
        // A JSON-RPC error object is not something polling again can fix,
        // and the transaction may already have been sent, so the handle
        // (hash, sequence, window) must survive as `Unknown` rather than
        // being discarded behind an `Err`.
        let rpc = ScriptedRpc::start().await;
        rpc.expect_error("getTransaction", -32_602, "invalid hash");
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = submitter_for(&client, &network, &signer);
        let hash = TxHash([0x42; 32]);
        let window = LedgerWindow::try_new(100, 104).unwrap();
        let outcome = submitter.wait_for(hash, 42, window).await.unwrap();
        assert!(
            matches!(
                outcome,
                TxOutcome::Unknown {
                    hash: reported,
                    ..
                } if reported == hash
            ),
            "{outcome:?}"
        );
        assert_eq!(rpc.calls("getTransaction").len(), 1);
    }

    #[tokio::test]
    async fn wait_reports_a_failed_transaction_with_its_contract_error() {
        let rpc = ScriptedRpc::start().await;
        let failed = TransactionResultResult::TxFailed(VecM::default());
        rpc.expect(
            "getTransaction",
            json!({"status": "FAILED", "latestLedger": 103, "oldestLedger": 1, "ledger": 103,
                   "resultXdr": result_b64(failed), "resultMetaXdr": meta_v4_b64(None, vec![]),
                   "diagnosticEventsXdr": [diagnostic_error_b64(1205)]}),
        );
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = submitter_for(&client, &network, &signer);
        let outcome = submitter.wait(&prepared(104)).await.unwrap();
        assert!(
            matches!(
                outcome,
                TxOutcome::Failed {
                    ledger: 103,
                    contract_error: Some(1205),
                    ..
                }
            ),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn wait_is_unknown_when_the_rpc_cannot_answer_for_the_whole_window() {
        // Nothing scripted: every poll is an HTTP 500, which is transient
        // from the caller's point of view, so wait keeps trying until its cap.
        let rpc = ScriptedRpc::start().await;
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = submitter_for(&client, &network, &signer);
        let started = Instant::now();
        let outcome = submitter.wait(&prepared(104)).await.unwrap();
        assert!(
            matches!(
                outcome,
                TxOutcome::Unknown {
                    sequence: 42,
                    window,
                    ..
                } if window.max_ledger() == 104
            ),
            "{outcome:?}"
        );
        assert!(started.elapsed() >= Duration::from_millis(200));
        assert!(rpc.calls("getTransaction").len() >= 2);
    }

    #[tokio::test]
    async fn submit_runs_the_whole_path() {
        let rpc = ScriptedRpc::start().await;
        script_account(&rpc, 41, 100);
        script_fees(&rpc, 200, 200);
        script_simulation(&rpc, 300, 100, None);
        rpc.expect(
            "sendTransaction",
            json!({"status": "PENDING", "hash": "$ENVELOPE_HASH", "latestLedger": 100}),
        );
        rpc.expect(
            "getTransaction",
            json!({"status": "SUCCESS", "latestLedger": 101, "oldestLedger": 1, "ledger": 101,
                   "resultXdr": result_b64(TransactionResultResult::TxSuccess(VecM::default())),
                   "resultMetaXdr": meta_v4_b64(Some(ScVal::I32(-1)), vec![])}),
        );
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let submitter = submitter_for(&client, &network, &signer);
        let outcome = submitter.submit(operation(), Priority::High).await.unwrap();
        let TxOutcome::Succeeded {
            ledger,
            return_value,
            hash,
        } = outcome
        else {
            panic!("succeeded")
        };
        assert_eq!((ledger, return_value), (101, Some(ScVal::I32(-1))));
        // The hash polled is the hash of the envelope that was sent.
        let sent = sent_transaction(&rpc, 0);
        assert_eq!(sent.fee, 10_000 + 300);
        assert_eq!(rpc.calls("getTransaction")[0]["hash"], hash.to_hex());
        assert_eq!(rpc.remaining(), 0);
    }

    #[tokio::test]
    async fn escalated_above_u32_wraps_in_fee_bump_and_respects_griefing_cap() {
        let rpc = ScriptedRpc::start().await;
        // 1. Desired per-op bid 500 XLM (5_000_000_000) with cap 1_200 XLM ->
        //    outer fee-bump = 2 * 500 XLM + 300 resource = 10_000_000_300 stroops.
        script_account(&rpc, 41, 100);
        script_fees(&rpc, 200, 200);
        script_simulation(&rpc, 300, 100, None);
        // 2. Desired per-op bid 50_000 XLM with same 1_200 XLM cap ->
        //    strictly capped at 1_200 XLM (12_000_000_000 stroops)!
        script_account(&rpc, 42, 101);
        script_fees(&rpc, 200, 200);
        script_simulation(&rpc, 300, 101, None);

        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        let cap: i64 = 12_000_000_000; // 1_200 XLM
        let submitter = Submitter::new(
            &client,
            &network,
            &signer,
            config().with_max_fee_stroops(cap),
        );

        let p1 = submitter
            .prepare_with_poll(operation(), Priority::Escalated(5_000_000_000), Some(1))
            .await
            .unwrap();
        assert_eq!(p1.fee, 10_000_000_300);
        assert_eq!(p1.window.min_ledger(), 100);
        assert_eq!(p1.window.max_ledger(), 102);
        let TransactionEnvelope::TxFeeBump(fb1) = &p1.envelope else {
            panic!("expected TxFeeBump envelope when escalated > u32::MAX");
        };
        assert_eq!(fb1.tx.fee, 10_000_000_300);
        assert_eq!(p1.hash.0, fb1.tx.hash(network.id).unwrap());

        let p2 = submitter
            .prepare_with_poll(operation(), Priority::Escalated(500_000_000_000), Some(1))
            .await
            .unwrap();
        assert_eq!(p2.fee, cap);
        let TransactionEnvelope::TxFeeBump(fb2) = &p2.envelope else {
            panic!("expected capped TxFeeBump envelope");
        };
        assert_eq!(fb2.tx.fee, cap);
        assert_eq!(rpc.remaining(), 0);
    }

    #[tokio::test]
    async fn escalated_below_u32_stays_plain_tx_and_caps_at_max_fee_stroops() {
        let rpc = ScriptedRpc::start().await;
        script_account(&rpc, 41, 100);
        script_fees(&rpc, 200, 200);
        script_simulation(&rpc, 300, 100, None);
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let (network, signer) = (Network::testnet(), signer());
        // Default cap is 50 XLM (500_000_000 stroops).
        let submitter = Submitter::new(&client, &network, &signer, config());
        let p = submitter
            .prepare_with_poll(operation(), Priority::Escalated(9_000_000_000), Some(1))
            .await
            .unwrap();
        assert_eq!(p.fee, DEFAULT_MAX_FEE_STROOPS);
        assert!(matches!(p.envelope, TransactionEnvelope::Tx(_)));
        assert_eq!(p.window.max_ledger(), 102);
    }
}
