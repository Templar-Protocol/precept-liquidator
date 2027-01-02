//! Near-real-time detection of Soroban footprint-locking censorship and
//! aging liquidation auctions.
//!
//! Under Stellar CAP-63 (`ParallelTxsComponent`), any transaction may declare
//! arbitrary unused `read_write` keys in its footprint alongside up to
//! `tx_max_instructions` (400M on mainnet). Two high-bid `noop()` calls
//! declaring `289.5M` instructions each on a pool's `Auction(0, user)` key
//! serialize across sequential stages (`579M / 580M`), crowding out
//! legitimate fills while paying ~`0.009 XLM` due to uniform surge-fee
//! refunds across parallel clusters.
//!
//! This module provides:
//! 1. Pure XDR inspection ([inspect_envelope]) flagging non-pool Soroban
//!    transactions declaring `> min_instructions` (default `100_000_000`)
//!    with a monitored pool's `Auction` or `Positions` key in
//!    `footprint.read_write`.
//! 2. A thread-safe [ConflictTracker] shared with [crate::filler::Filler] so
//!    observed conflicting per-op inclusion bids feed bounded fee escalation.
//! 3. [CensorshipMonitor], run on every [LedgerTick] in both trading and
//!    `ALERT_ONLY` modes, emitting `Severity::High` alerts and Prometheus
//!    metrics for both aging open auctions (`> +190` ledgers) and detected
//!    footprint-lock transactions.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use stellar_xdr::{
    HostFunction, InvokeHostFunctionOp, LedgerKey, LedgerKeyContractData, OperationBody, ScVal,
    Transaction, TransactionEnvelope, TransactionExt,
};

use crate::chain::rpc::RpcClient;
use crate::chain::xdr::AuctionType;
use crate::chain::TxHash;
use crate::ledger::LedgerTick;
use crate::metrics::Metrics;
use crate::notifier::{Notification, NotificationKind, Notifier, Severity};
use crate::store::{Store, StoreError};

/// Default open-auction age threshold (in ledgers) above which a
/// `Severity::High` [NotificationKind::AuctionAging] alert fires.
pub const DEFAULT_AUCTION_AGE_ALERT_LEDGERS: u32 = 190;

/// Default declared-instruction threshold above which a non-pool
/// transaction declaring a monitored pool's `Auction` or `Positions` key in
/// `footprint.read_write` triggers [NotificationKind::FootprintLockDetected].
pub const DEFAULT_FOOTPRINT_LOCK_MIN_INSTRUCTIONS: u32 = 100_000_000;

/// Default number of ledgers an observed conflicting inclusion bid stays
/// active for bounded fee escalation.
pub const DEFAULT_CONFLICT_TTL_LEDGERS: u32 = 10;

/// Maximum ledgers scanned per tick by [CensorshipMonitor] so a lagging
/// node or burst cannot stall the monitor loop.
const MAX_SCAN_LEDGERS_PER_TICK: u32 = 5;

/// Page size requested from `getTransactions`.
const TX_PAGE_LIMIT: u32 = 200;

/// Maximum `getTransactions` pages fetched in a single tick.
const MAX_PAGES_PER_TICK: usize = 5;

/// Which Precept storage key family a non-pool transaction write-locked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum FootprintKeyKind {
    /// `["Auction", { auct_type, user }]` temporary storage key (v0.1).
    Auction,
    /// `["Positions", user]` persistent storage key (v0.1 and v1).
    Positions,
}

impl FootprintKeyKind {
    /// Stable Prometheus label value for this key kind.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auction => "auction",
            Self::Positions => "positions",
        }
    }
}

/// One detected high-instruction non-pool `footprint.read_write` lock on a
/// monitored pool's `Auction` or `Positions` key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FootprintLock {
    /// Ledger the transaction closed in.
    pub ledger: u32,
    /// Transaction hash.
    pub tx_hash: TxHash,
    /// Monitored pool contract address (`C…`).
    pub pool: String,
    /// Target borrower address (`G…` or `C…`).
    pub account: String,
    /// Whether the locked key was `Auction` or `Positions`.
    pub key_kind: FootprintKeyKind,
    /// Declared Soroban CPU instructions on the transaction.
    pub instructions: u32,
    /// Effective per-operation inclusion-fee bid in stroops (`i64`).
    pub per_op_inclusion_bid: i64,
    /// Total outer envelope max fee in stroops (`i64`).
    pub max_fee: i64,
    /// Contract address actually invoked by the transaction, when it was an
    /// `InvokeContract` call (distinct from `pool`).
    pub invoked_contract: Option<String>,
}

/// Inspects one decoded `TransactionEnvelope` for high-instruction
/// (`> min_instructions`) non-pool transactions declaring any monitored
/// pool's `Auction` or `Positions` key in `footprint.read_write`.
///
/// Transactions that legitimately invoke the pool contract directly are
/// excluded.
#[must_use]
pub fn inspect_envelope(
    ledger: u32,
    tx_hash: TxHash,
    envelope: &TransactionEnvelope,
    monitored_pools: &BTreeSet<String>,
    min_instructions: u32,
) -> Vec<FootprintLock> {
    let Some((inner, max_fee, op_count)) = unwrap_tx(envelope) else {
        return Vec::new();
    };
    let TransactionExt::V1(soroban) = &inner.ext else {
        return Vec::new();
    };
    let instructions = soroban.resources.instructions;
    if instructions <= min_instructions {
        return Vec::new();
    }

    let invoked = invoked_contracts(inner);
    let primary_invoked = invoked.iter().next().cloned();
    let inclusion_total = max_fee.saturating_sub(soroban.resource_fee).max(0);
    let per_op_inclusion_bid = inclusion_total / op_count.max(1);

    let mut locks = Vec::new();
    for key in soroban.resources.footprint.read_write.as_slice() {
        let LedgerKey::ContractData(LedgerKeyContractData {
            contract,
            key: data_key,
            ..
        }) = key
        else {
            continue;
        };
        let pool = contract.to_string();
        if !monitored_pools.contains(&pool) {
            continue;
        }
        // Legitimate direct pool invocations (such as real liquidations or
        // large borrows) are not non-pool footprint locks.
        if invoked.contains(&pool) {
            continue;
        }
        let Some((key_kind, account)) = parse_pool_target_key(data_key) else {
            continue;
        };
        locks.push(FootprintLock {
            ledger,
            tx_hash,
            pool,
            account,
            key_kind,
            instructions,
            per_op_inclusion_bid,
            max_fee,
            invoked_contract: primary_invoked.clone(),
        });
    }
    locks
}

/// Unwraps a v1 or fee-bump envelope into `(inner_tx, outer_fee, op_count)`.
/// Per CAP-15, a fee-bump envelope counts as `inner.operations.len() + 1`
/// operations when Stellar computes its per-operation inclusion-fee bid.
fn unwrap_tx(envelope: &TransactionEnvelope) -> Option<(&Transaction, i64, i64)> {
    match envelope {
        TransactionEnvelope::Tx(v1) => {
            let ops = i64::try_from(v1.tx.operations.len()).unwrap_or(1).max(1);
            Some((&v1.tx, i64::from(v1.tx.fee), ops))
        }
        TransactionEnvelope::TxFeeBump(fb) => {
            let stellar_xdr::FeeBumpTransactionInnerTx::Tx(v1) = &fb.tx.inner_tx;
            let inner_ops = i64::try_from(v1.tx.operations.len()).unwrap_or(1).max(1);
            Some((&v1.tx, fb.tx.fee, inner_ops.saturating_add(1)))
        }
        TransactionEnvelope::TxV0(_) => None,
    }
}

/// Collects every contract address directly invoked by `InvokeContract`
/// operations in `tx`.
fn invoked_contracts(tx: &Transaction) -> BTreeSet<String> {
    let mut contracts = BTreeSet::new();
    for op in tx.operations.as_slice() {
        if let OperationBody::InvokeHostFunction(InvokeHostFunctionOp {
            host_function: HostFunction::InvokeContract(args),
            ..
        }) = &op.body
        {
            contracts.insert(args.contract_address.to_string());
        }
    }
    contracts
}

/// Parses Precept's `["Auction", { auct_type, user }]` or
/// `["Positions", user]` contract-data key shapes.
fn parse_pool_target_key(key: &ScVal) -> Option<(FootprintKeyKind, String)> {
    let ScVal::Vec(Some(items)) = key else {
        return None;
    };
    let [ScVal::Symbol(tag), second] = items.as_slice() else {
        return None;
    };
    match tag.0.as_slice() {
        b"Positions" => {
            let ScVal::Address(user) = second else {
                return None;
            };
            Some((FootprintKeyKind::Positions, user.to_string()))
        }
        b"Auction" => {
            let ScVal::Map(Some(entries)) = second else {
                return None;
            };
            for entry in entries.as_slice() {
                if let (ScVal::Symbol(k), ScVal::Address(user)) = (&entry.key, &entry.val) {
                    if k.0.as_slice() == b"user" {
                        return Some((FootprintKeyKind::Auction, user.to_string()));
                    }
                }
            }
            None
        }
        _ => None,
    }
}

/// One observed conflicting footprint-lock bid for `(pool, account)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObservedConflict {
    /// Most recent ledger a conflicting lock was seen in.
    pub ledger: u32,
    /// Highest effective per-op inclusion bid (stroops) observed at or near
    /// `ledger`.
    pub max_per_op_bid: i64,
    /// Declared instructions of the conflicting transaction.
    pub instructions: u32,
    /// Key kind targeted.
    pub key_kind: FootprintKeyKind,
}

/// Thread-safe cache of recent conflicting footprint-lock bids, written by
/// [CensorshipMonitor] and read by [crate::filler::Filler] when choosing an
/// escalated inclusion-fee bid.
#[derive(Debug, Default)]
pub struct ConflictTracker {
    entries: Mutex<BTreeMap<(String, String), ObservedConflict>>,
}

impl ConflictTracker {
    /// An empty tracker.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records an observed [FootprintLock], retaining the highest per-op bid
    /// on the latest ledger.
    pub fn record(&self, lock: &FootprintLock) {
        let mut map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let key = (lock.pool.clone(), lock.account.clone());
        match map.get_mut(&key) {
            Some(existing) if existing.ledger > lock.ledger => {}
            Some(existing) if existing.ledger == lock.ledger => {
                existing.max_per_op_bid = existing.max_per_op_bid.max(lock.per_op_inclusion_bid);
                existing.instructions = existing.instructions.max(lock.instructions);
            }
            _ => {
                map.insert(
                    key,
                    ObservedConflict {
                        ledger: lock.ledger,
                        max_per_op_bid: lock.per_op_inclusion_bid,
                        instructions: lock.instructions,
                        key_kind: lock.key_kind,
                    },
                );
            }
        }
    }

    /// Returns the active conflicting per-op inclusion bid (stroops) for
    /// `(pool, account)` if an observation exists within `ttl_ledgers` of
    /// `current_ledger`.
    #[must_use]
    pub fn active_bid(
        &self,
        pool: &str,
        account: &str,
        current_ledger: u32,
        ttl_ledgers: u32,
    ) -> Option<i64> {
        let map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let obs = map.get(&(pool.to_string(), account.to_string()))?;
        if current_ledger.saturating_sub(obs.ledger) <= ttl_ledgers {
            Some(obs.max_per_op_bid)
        } else {
            None
        }
    }

    /// Drops observations older than `ttl_ledgers` relative to `current_ledger`.
    pub fn prune(&self, current_ledger: u32, ttl_ledgers: u32) {
        let mut map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        map.retain(|_, obs| current_ledger.saturating_sub(obs.ledger) <= ttl_ledgers);
    }
}

/// Configuration for [CensorshipMonitor].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CensorshipConfig {
    /// Open-auction age threshold (ledgers) above which [NotificationKind::AuctionAging] fires.
    pub auction_age_alert_ledgers: u32,
    /// Declared-instruction threshold above which non-pool `footprint.read_write` locks alert.
    pub footprint_lock_min_instructions: u32,
    /// Ledgers an observed conflicting bid stays active in [ConflictTracker].
    pub conflict_ttl_ledgers: u32,
}

impl Default for CensorshipConfig {
    fn default() -> Self {
        Self {
            auction_age_alert_ledgers: DEFAULT_AUCTION_AGE_ALERT_LEDGERS,
            footprint_lock_min_instructions: DEFAULT_FOOTPRINT_LOCK_MIN_INSTRUCTIONS,
            conflict_ttl_ledgers: DEFAULT_CONFLICT_TTL_LEDGERS,
        }
    }
}

/// Per-run cursor state for [CensorshipMonitor].
#[derive(Debug, Default)]
pub struct MonitorState {
    last_scanned_ledger: Option<u32>,
}

/// What one [CensorshipMonitor::tick] observed.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct MonitorSummary {
    /// Open user-liquidation auctions exceeding `auction_age_alert_ledgers`.
    pub aging_auctions: usize,
    /// High-instruction non-pool footprint locks detected this tick.
    pub footprint_locks: usize,
    /// Transactions inspected via `getTransactions` this tick.
    pub transactions_scanned: usize,
}

/// Near-real-time monitor for aging auctions (`> +190` ledgers) and
/// high-instruction (`> 100M`) non-pool `footprint.read_write` locks.
pub struct CensorshipMonitor<'a> {
    rpc: &'a RpcClient,
    store: &'a Store,
    pools: BTreeSet<String>,
    config: CensorshipConfig,
    conflicts: Arc<ConflictTracker>,
    notifier: Arc<Notifier>,
    metrics: Arc<Metrics>,
}

impl<'a> CensorshipMonitor<'a> {
    /// Creates a monitor covering `pools`, updating `conflicts`, `metrics`,
    /// and emitting `Severity::High` alerts through `notifier`.
    #[must_use]
    pub fn new(
        rpc: &'a RpcClient,
        store: &'a Store,
        pools: Vec<String>,
        config: CensorshipConfig,
        conflicts: Arc<ConflictTracker>,
        notifier: Arc<Notifier>,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            rpc,
            store,
            pools: pools.into_iter().collect(),
            config,
            conflicts,
            notifier,
            metrics,
        }
    }

    /// Runs one per-ledger check: open-auction age across monitored pools,
    /// followed by a bounded `getTransactions` scan for footprint locks.
    ///
    /// RPC errors in `getTransactions` are logged and swallowed so a missing
    /// RPC method or transient outage never brings down the bot; store errors
    /// propagate like every other task.
    pub async fn tick(
        &self,
        state: &mut MonitorState,
        tick: LedgerTick,
    ) -> Result<MonitorSummary, StoreError> {
        let mut summary = MonitorSummary::default();
        self.conflicts
            .prune(tick.sequence, self.config.conflict_ttl_ledgers);
        summary.aging_auctions = self.check_open_auctions(tick).await?;
        self.scan_footprint_locks(state, tick, &mut summary).await;
        Ok(summary)
    }

    async fn check_open_auctions(&self, tick: LedgerTick) -> Result<usize, StoreError> {
        let mut aging = 0;
        for pool in &self.pools {
            let rows = self.store.open_auctions(pool).await?;
            let mut max_age: u32 = 0;
            for row in &rows {
                if row.auction_type != AuctionType::UserLiquidation {
                    continue;
                }
                let age = tick.sequence.saturating_sub(row.start_ledger);
                max_age = max_age.max(age);
                if age > self.config.auction_age_alert_ledgers {
                    aging += 1;
                    self.notifier.notify(Notification {
                        kind: NotificationKind::AuctionAging,
                        severity: Severity::High,
                        pool: row.pool.clone(),
                        account: Some(row.account.clone()),
                        message: format!(
                            "open liquidation auction aged +{age} ledgers (start_ledger={}, current_ledger={}, threshold=+{}; bid decay begins at +200)",
                            row.start_ledger, tick.sequence, self.config.auction_age_alert_ledgers,
                        ),
                        cooldown_scope: None,
                    });
                }
            }
            self.metrics.max_open_auction_age(pool, max_age);
        }
        Ok(aging)
    }

    async fn scan_footprint_locks(
        &self,
        state: &mut MonitorState,
        tick: LedgerTick,
        summary: &mut MonitorSummary,
    ) {
        if tick.sequence == 0 || self.pools.is_empty() {
            return;
        }
        let lookback_floor = tick.sequence.saturating_sub(MAX_SCAN_LEDGERS_PER_TICK - 1);
        let start_ledger = match state.last_scanned_ledger {
            Some(last) if last >= tick.sequence => return,
            Some(last) => last.saturating_add(1).max(lookback_floor),
            None => tick.sequence,
        };

        let mut cursor: Option<String> = None;
        let mut highest_seen = state.last_scanned_ledger.unwrap_or(0);
        for page_idx in 0..MAX_PAGES_PER_TICK {
            let page = if page_idx == 0 {
                self.rpc
                    .transactions(Some(start_ledger), None, TX_PAGE_LIMIT)
                    .await
            } else if let Some(cur) = cursor.as_deref() {
                self.rpc.transactions(None, Some(cur), TX_PAGE_LIMIT).await
            } else {
                break;
            };
            let page = match page {
                Ok(page) => page,
                Err(error) => {
                    tracing::warn!(
                        start_ledger,
                        %error,
                        "footprint-lock scan could not read getTransactions; retrying next tick"
                    );
                    return;
                }
            };
            let count = page.transactions.len();
            summary.transactions_scanned += count;
            for tx in &page.transactions {
                highest_seen = highest_seen.max(tx.ledger);
                for lock in inspect_envelope(
                    tx.ledger,
                    tx.tx_hash,
                    &tx.envelope,
                    &self.pools,
                    self.config.footprint_lock_min_instructions,
                ) {
                    summary.footprint_locks += 1;
                    self.record_lock(lock);
                }
            }
            if count < TX_PAGE_LIMIT as usize || highest_seen >= tick.sequence {
                break;
            }
            cursor = page.cursor;
            if cursor.is_none() {
                break;
            }
        }
        state.last_scanned_ledger = Some(highest_seen.max(tick.sequence));
    }

    fn record_lock(&self, lock: FootprintLock) {
        self.conflicts.record(&lock);
        self.metrics
            .footprint_lock_detected(&lock.pool, lock.key_kind.as_str());
        let invoked = lock.invoked_contract.as_deref().unwrap_or("<non-contract>");
        tracing::warn!(
            pool = %lock.pool,
            account = %lock.account,
            key_kind = lock.key_kind.as_str(),
            ledger = lock.ledger,
            tx_hash = %lock.tx_hash,
            instructions = lock.instructions,
            per_op_inclusion_bid = lock.per_op_inclusion_bid,
            max_fee = lock.max_fee,
            invoked_contract = invoked,
            "detected high-instruction non-pool footprint.read_write lock"
        );
        self.notifier.notify(Notification {
            kind: NotificationKind::FootprintLockDetected,
            severity: Severity::High,
            pool: lock.pool,
            account: Some(lock.account),
            message: format!(
                "footprint.read_write lock on {} key: ledger={} tx={} instructions={} per_op_bid={} max_fee={} invoked={}",
                lock.key_kind.as_str(),
                lock.ledger,
                lock.tx_hash,
                lock.instructions,
                lock.per_op_inclusion_bid,
                lock.max_fee,
                invoked,
            ),
            cooldown_scope: None,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chain::script::ScriptedRpc;
    use crate::chain::xdr::encode::{from_base64, invoke_contract_op, to_base64};
    use crate::chain::xdr::keys;
    use crate::harness::RecordingChannel;
    use crate::store::TrackedAuction;
    use serde_json::json;
    use std::time::Duration;
    use stellar_xdr::{
        LedgerFootprint, Memo, MuxedAccount, Preconditions, SequenceNumber, SorobanResources,
        SorobanTransactionData, SorobanTransactionDataExt, TransactionV1Envelope, Uint256, VecM,
    };

    /// Actual Stellar mainnet censorship transaction
    /// `3c8e1cc3b302b17c61e9aa08ca29b6d958ed1c56bae60da6145fcf5363c17766`
    /// from ledger `66308171` targeting Blend Fixed v2.1 `Auction(0, GCXEM...)`.
    const MAINNET_NOOP_FEE_BUMP_XDR: &str = "AAAABQAAAAA9FLcc02Q82cE+0jABBSgd//bJ+Pev1T2VMkh58jJUMQAAAAGbR21yAAAAAgAAAAA9FLcc02Q82cE+0jABBSgd//bJ+Pev1T2VMkh58jJUMbkUUrID872dAAAAlgAAAAEAAAAAAAAAAAAAAADubJVBAAAAAAAAAAEAAAAAAAAAGAAAAAAAAAABbgUou3VpdRCF88wP9C2LlOi3xdLmAQr/Cr99cvc/qscAAAAEbm9vcAAAAAAAAAAAAAAAAQAAAAAAAAACAAAABgAAAAFuBSi7dWl1EIXzzA/0LYuU6LfF0uYBCv8Kv31y9z+qxwAAABQAAAABAAAAB8S/vUUTysXMUUaOkMOyedGYciu9B9t/LUa5G3LI/iWBAAAAAQAAAAYAAAABQKBmhEhAUGhiMGMtWUmeytQxITzKv/gY/dgKkQ2DWogAAAAQAAAAAQAAAAIAAAAPAAAAB0F1Y3Rpb24AAAAAEQAAAAEAAAACAAAADwAAAAlhdWN0X3R5cGUAAAAAAAADAAAAAAAAAA8AAAAEdXNlcgAAABIAAAAAAAAAAK5GLp0BjEmUJUAPY7NOXYDOF7HvevpcKSwQdDvZ1LXEAAAAABFBa2AAAAu4AAAEsAAAAAAAAchyAAAAAfIyVDEAAABAgmOouc7l72tQtDNCxD+GPT2E9LJn0L2I0ji4Dgx41ic2kM7lhCST9jBubuAmEnLK/FA6w+veEc6FwGoyEs4OBAAAAAAAAAAB8jJUMQAAAEC/rMJ6OiQKA7W/W8450QK/SXP0IaQpgSmmvMoCMSTdqoIPp6VHLLrNWyomAIOl4RdjMq5jzzRD0WPXIFPmGD4F";
    const BLEND_FIXED_V21: &str = "CBAKAZUEJBAFA2DCGBRS2WKJT3FNIMJBHTFL76AY7XMAVEINQNNIQWAO";
    const GCXEM: &str = "GCXEMLU5AGGETFBFIAHWHM2OLWAM4F5R555PUXBJFQIHIO6Z2S24J3SZ";
    const NOOP_CONTRACT: &str = "CBXAKKF3OVUXKEEF6PGA75BNROKORN6F2LTACCX7BK7X24XXH6VMPLZJ";
    const PRECEPT_USPC_POOL: &str = "CAQUAPB65UWMBBXGLANN7PCJ5XI6W2RKNMP6EAD3BIWD2RYEU6G755NZ";

    fn synthetic_soroban_envelope(
        invoked_contract: &str,
        rw_key: LedgerKey,
        instructions: u32,
        fee: u32,
        resource_fee: i64,
    ) -> TransactionEnvelope {
        let op = invoke_contract_op(invoked_contract, "noop", vec![]).unwrap();
        let tx = Transaction {
            source_account: MuxedAccount::Ed25519(Uint256([3; 32])),
            fee,
            seq_num: SequenceNumber(1),
            cond: Preconditions::None,
            memo: Memo::None,
            operations: VecM::try_from(vec![op]).unwrap(),
            ext: TransactionExt::V1(SorobanTransactionData {
                ext: SorobanTransactionDataExt::V0,
                resources: SorobanResources {
                    footprint: LedgerFootprint {
                        read_only: VecM::default(),
                        read_write: VecM::try_from(vec![rw_key]).unwrap(),
                    },
                    instructions,
                    disk_read_bytes: 0,
                    write_bytes: 0,
                },
                resource_fee,
            }),
        };
        TransactionEnvelope::Tx(TransactionV1Envelope {
            tx,
            signatures: VecM::default(),
        })
    }

    #[test]
    fn detects_real_mainnet_mootz_noop_fee_bump_attack_vector() {
        let env: TransactionEnvelope = from_base64(MAINNET_NOOP_FEE_BUMP_XDR).unwrap();
        let pools = BTreeSet::from([BLEND_FIXED_V21.to_string()]);
        let hash =
            TxHash::from_hex("3c8e1cc3b302b17c61e9aa08ca29b6d958ed1c56bae60da6145fcf5363c17766")
                .unwrap();
        let locks = inspect_envelope(
            66_308_171,
            hash,
            &env,
            &pools,
            DEFAULT_FOOTPRINT_LOCK_MIN_INSTRUCTIONS,
        );
        assert_eq!(locks.len(), 1);
        let lock = &locks[0];
        assert_eq!(lock.pool, BLEND_FIXED_V21);
        assert_eq!(lock.account, GCXEM);
        assert_eq!(lock.key_kind, FootprintKeyKind::Auction);
        assert_eq!(lock.instructions, 289_500_000);
        assert_eq!(lock.max_fee, 6_900_116_850);
        // 2-op fee-bump: (6_900_116_850 - 116_850) / 2 = 3_450_000_000 stroops/op
        assert_eq!(lock.per_op_inclusion_bid, 3_450_000_000);
        assert_eq!(lock.invoked_contract.as_deref(), Some(NOOP_CONTRACT));
    }

    #[test]
    fn detects_non_pool_positions_lock_and_ignores_direct_pool_and_low_instructions() {
        let pools = BTreeSet::from([PRECEPT_USPC_POOL.to_string()]);
        let pos_key = keys::positions(PRECEPT_USPC_POOL, GCXEM).unwrap();

        // 1. Non-pool high-instruction lock on Positions(user): FLAGGED.
        let attack = synthetic_soroban_envelope(
            NOOP_CONTRACT,
            pos_key.clone(),
            289_500_000,
            500_100_000,
            100_000,
        );
        let locks = inspect_envelope(100, TxHash([1; 32]), &attack, &pools, 100_000_000);
        assert_eq!(locks.len(), 1);
        assert_eq!(locks[0].key_kind, FootprintKeyKind::Positions);
        assert_eq!(locks[0].account, GCXEM);
        assert_eq!(locks[0].per_op_inclusion_bid, 500_000_000);

        // 2. Direct invocation of the pool itself: IGNORED.
        let direct = synthetic_soroban_envelope(
            PRECEPT_USPC_POOL,
            pos_key.clone(),
            289_500_000,
            500_100_000,
            100_000,
        );
        assert!(inspect_envelope(100, TxHash([2; 32]), &direct, &pools, 100_000_000).is_empty());

        // 3. Below or at 100M instruction threshold: IGNORED.
        let small =
            synthetic_soroban_envelope(NOOP_CONTRACT, pos_key, 100_000_000, 500_100_000, 100_000);
        assert!(inspect_envelope(100, TxHash([3; 32]), &small, &pools, 100_000_000).is_empty());
    }

    #[test]
    fn conflict_tracker_retains_max_bid_and_expires_after_ttl() {
        let tracker = ConflictTracker::new();
        let make = |ledger, bid| FootprintLock {
            ledger,
            tx_hash: TxHash([1; 32]),
            pool: PRECEPT_USPC_POOL.to_string(),
            account: GCXEM.to_string(),
            key_kind: FootprintKeyKind::Auction,
            instructions: 289_500_000,
            per_op_inclusion_bid: bid,
            max_fee: bid * 2,
            invoked_contract: Some(NOOP_CONTRACT.to_string()),
        };
        tracker.record(&make(100, 1_000_000));
        tracker.record(&make(100, 3_450_000_000));
        tracker.record(&make(100, 500_000));
        assert_eq!(
            tracker.active_bid(PRECEPT_USPC_POOL, GCXEM, 105, 10),
            Some(3_450_000_000)
        );
        assert_eq!(tracker.active_bid(PRECEPT_USPC_POOL, GCXEM, 111, 10), None);
        tracker.prune(111, 10);
        assert_eq!(tracker.active_bid(PRECEPT_USPC_POOL, GCXEM, 100, 10), None);
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn monitor_tick_alerts_on_aging_auction_and_footprint_lock_and_populates_conflicts(
        db: sqlx::PgPool,
    ) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        let auct_key =
            keys::auction(PRECEPT_USPC_POOL, GCXEM, AuctionType::UserLiquidation).unwrap();
        let attack_env =
            synthetic_soroban_envelope(NOOP_CONTRACT, auct_key, 289_500_000, 400_100_000, 100_000);
        let mut bid = BTreeMap::new();
        bid.insert(PRECEPT_USPC_POOL.to_string(), 1000_i128);
        store
            .upsert_auction(&TrackedAuction {
                pool: PRECEPT_USPC_POOL.to_string(),
                account: GCXEM.to_string(),
                auction_type: AuctionType::UserLiquidation,
                start_ledger: 1_000,
                bid,
                lot: BTreeMap::new(),
                fill_ledger: None,
                percent: None,
                updated_ledger: 1_000,
            })
            .await
            .unwrap();

        let rpc = ScriptedRpc::start().await;
        let tx_hash = TxHash([0xaa; 32]);
        rpc.expect(
            "getTransactions",
            json!({
                "latestLedger": 1_191,
                "oldestLedger": 1_000,
                "transactions": [{
                    "ledger": 1_191,
                    "txHash": tx_hash.to_hex(),
                    "status": "SUCCESS",
                    "feeBump": false,
                    "envelopeXdr": to_base64(&attack_env).unwrap(),
                }]
            }),
        );
        let client = RpcClient::new(&rpc.url(), None).unwrap();
        let channel = Arc::new(RecordingChannel::new(false));
        let notifier = Arc::new(Notifier::new(
            Box::new(Arc::clone(&channel)),
            Duration::from_secs(60),
        ));
        let metrics = Arc::new(Metrics::new());
        let conflicts = Arc::new(ConflictTracker::new());
        let monitor = CensorshipMonitor::new(
            &client,
            &store,
            vec![PRECEPT_USPC_POOL.to_string()],
            CensorshipConfig::default(),
            Arc::clone(&conflicts),
            Arc::clone(&notifier),
            Arc::clone(&metrics),
        );

        let mut state = MonitorState::default();
        let summary = monitor
            .tick(
                &mut state,
                LedgerTick {
                    sequence: 1_191,
                    close_time: 10_000,
                },
            )
            .await
            .unwrap();
        notifier.drain(Duration::from_secs(2)).await;

        assert_eq!(summary.aging_auctions, 1);
        assert_eq!(summary.footprint_locks, 1);
        assert_eq!(summary.transactions_scanned, 1);
        assert_eq!(
            conflicts.active_bid(PRECEPT_USPC_POOL, GCXEM, 1_191, 10),
            Some(400_000_000)
        );
        let delivered = channel.sent();
        assert!(delivered
            .iter()
            .any(|n| n.kind == NotificationKind::AuctionAging
                && n.severity == Severity::High
                && n.pool == PRECEPT_USPC_POOL));
        assert!(delivered
            .iter()
            .any(|n| n.kind == NotificationKind::FootprintLockDetected
                && n.severity == Severity::High
                && n.pool == PRECEPT_USPC_POOL));
        let rendered = metrics.render();
        assert!(rendered.contains(
            r#"max_open_auction_age_ledgers{pool="CAQUAPB65UWMBBXGLANN7PCJ5XI6W2RKNMP6EAD3BIWD2RYEU6G755NZ"} 191"#
        ));
        assert!(rendered.contains(
            r#"footprint_locks_detected_total{pool="CAQUAPB65UWMBBXGLANN7PCJ5XI6W2RKNMP6EAD3BIWD2RYEU6G755NZ",key_kind="auction"} 1"#
        ));
        Ok(())
    }
}
