//! Sells seized collateral after the unwind has withdrawn it.
//!
//! A fill's lot is b-tokens. The unwind turns them into underlying in the
//! filler's wallet, and only then can a swap spend them. This pass runs
//! after the unwind pass of the same tick. It never fails the fill: a
//! missing route, a missing trustline or a quote the oracle will not
//! accept is a skipped row and a notification.
//!
//! Idempotency is the `swaps` table. A row is claimed (`pending` to
//! `submitted`) before it is enqueued, and goes back to `pending` only
//! after a failure that provably sent nothing. Once the startup gate is
//! open, a claim still `submitted` from earlier — a restart, a queue that
//! closed before it answered, an outcome left unknown — is marked failed
//! once, its hash kept when it has one, and never sent again: nothing
//! proves it was not sent.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::watch;

use crate::chain::pool::PoolReader;
use crate::chain::rpc::RpcClient;
use crate::chain::tx::{Priority, TxOutcome};
use crate::config::{PoolConfig, SwapConfig};
use crate::ledger::LedgerTick;
use crate::math::fill::to_oracle_units;
use crate::math::Reserve;
use crate::notifier::{Notification, NotificationKind, Notifier, Severity};
use crate::queue::{QueueError, Submission, SubmissionQueue};
use crate::store::{NewSwap, Store, StoreError, SwapRow, UnswappedFill};

use super::api::{QuoteError, SwapClient, SwapQuote};
use super::bound::{self, BoundError, DestMin};
use super::check::{self, ExpectedSwap, VerifyError};

/// Quote and submit attempts before a swap is given up. A balance that is
/// not in the wallet yet does not count: the unwind may still be moving it.
const MAX_ATTEMPTS: i32 = 3;

/// Retries the queue gives a swap whose send provably sent nothing. The
/// same budget an unwind gets.
const SWAP_RETRIES: u32 = 2;

/// The `asset_in` of a fill that had no collateral to sell. One such row
/// stops the fill being discovered again.
const NOTHING: &str = "-";

const PENDING: &str = "pending";
const SUBMITTED: &str = "submitted";
const COMPLETED: &str = "completed";
const SKIPPED: &str = "skipped";
const LOGGED: &str = "logged";
const FAILED: &str = "failed";

/// How many times a tick may find the collateral still not spendable
/// before it says so. The row stays pending either way.
const WAIT_NOTICE: i32 = 12;

/// Quotes the swaps API and submits what it builds on the filler's queue.
pub struct SwapEngine {
    client: SwapClient,
    /// The filler's `G…` address. A dry run sends it as `sourceAccount`
    /// so the service builds a transaction to validate. Absent, a dry
    /// run skips the swap.
    filler: Option<String>,
    network_passphrase: String,
    /// The native SAC, so XLM is requested as `native` and the reserve
    /// applies to it.
    native_contract: String,
    slippage_bps: u32,
    /// `SWAP_XLM_RESERVE`, in stroops.
    xlm_reserve: i128,
    /// `XLM_FEE_RESERVE`, in stroops. The native floor is the greater of
    /// the two.
    xlm_fee_reserve: i128,
    /// `SWAP_MIN_VALUE_USD`, 7 decimals. Zero disables the dust floor.
    min_value_usd: i128,
    dry_run: bool,
    notifier: std::sync::Arc<Notifier>,
    /// Set once a pass has quoted a swap. A quote can take the API's whole
    /// timeout and a swap waits on its on-chain outcome, both inside the
    /// filler's tick, so one per tick keeps a burst of fills from waiting
    /// behind sales that can always wait.
    quoted: AtomicBool,
    /// Set once a pass has sent a swap, or may have. The filler then
    /// re-reads its wallet before the next plan, as after a fill or an
    /// unwind: the sale moved two of its balances.
    sent: AtomicBool,
}

impl SwapEngine {
    /// Builds the client from `config`. `filler` is the address the
    /// transaction must pay, and the account whose balances are read.
    ///
    /// # Errors
    ///
    /// [`LiquidatorError`](crate::LiquidatorError) when the HTTP client
    /// cannot be built. The key is not in the message.
    pub fn try_new(
        config: &SwapConfig,
        filler: Option<String>,
        network_passphrase: String,
        native_contract: String,
        xlm_fee_reserve: u64,
        notifier: std::sync::Arc<Notifier>,
    ) -> Result<Self, crate::LiquidatorError> {
        let Some(api_key) = config.api_key.clone() else {
            return Err(crate::LiquidatorError::Config(
                "SWAP_ENABLED requires SWAP_API_KEY".to_string(),
            ));
        };
        let client = SwapClient::new(&config.api_url, api_key).map_err(|error| {
            crate::LiquidatorError::Config(format!(
                "the swaps API client could not be built: {error}"
            ))
        })?;
        Ok(Self {
            client,
            filler,
            network_passphrase,
            native_contract,
            slippage_bps: config.max_slippage_bps,
            xlm_reserve: config.xlm_reserve,
            xlm_fee_reserve: i128::from(xlm_fee_reserve),
            min_value_usd: config.min_value_usd,
            dry_run: config.dry_run,
            notifier,
            quoted: AtomicBool::new(false),
            sent: AtomicBool::new(false),
        })
    }

    /// One tick: close unresolved live claims, record swaps for new fills
    /// matching this engine's mode, then quote and maybe submit every pending
    /// row of this mode.
    ///
    /// `execute` is the filler's startup gate. Before it opens, an armed
    /// bot leaves rows pending and sends nothing. A dry run asks for the
    /// filler's unsigned transaction, runs the same check a signature
    /// would, logs that, and never submits. It does this whether or not
    /// `execute` is set.
    ///
    /// # Errors
    ///
    /// [`StoreError`] only. A quote, a chain read or a refused transaction
    /// is recorded on the row and logged. The fill is not retried.
    #[allow(clippy::too_many_arguments)]
    pub async fn pass(
        &self,
        store: &Store,
        rpc: &RpcClient,
        pools: &[PoolConfig],
        tick: LedgerTick,
        queue: Option<&SubmissionQueue>,
        execute: bool,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<bool, StoreError> {
        self.quoted.store(false, Ordering::Relaxed);
        self.sent.store(false, Ordering::Relaxed);
        // Behind the startup gate: during that delay an earlier process may
        // still be waiting on a claim of its own.
        if !self.dry_run && execute {
            self.close_unresolved(store).await?;
        }
        self.discover(store).await?;
        let pending = store.pending_swaps(self.dry_run).await?;
        if pending.is_empty() {
            return Ok(false);
        }
        for pool in pools {
            let rows: Vec<&SwapRow> = pending
                .iter()
                .filter(|row| row.pool == pool.address && row.asset_in != NOTHING)
                .collect();
            if rows.is_empty() {
                continue;
            }
            match self
                .pass_pool(store, rpc, pool, tick, &rows, queue, execute, shutdown)
                .await
            {
                Ok(()) => {}
                Err(ChainOrStore::Store(error)) => return Err(error),
                Err(error) => tracing::warn!(
                    pool = pool.address,
                    %error,
                    "swap pass could not read the pool; the fills are unchanged"
                ),
            }
        }
        Ok(self.sent.load(Ordering::Relaxed))
    }

    async fn close_unresolved(&self, store: &Store) -> Result<(), StoreError> {
        // Every row is finished here, so it is reported once and never
        // sent again. One with a hash may have landed: the hash stays on
        // the row for the operator to check.
        for row in store.submitted_swaps().await? {
            let hash = row.swap_tx_hash.as_deref();
            let detail = match hash {
                None => "the swap was claimed and its outcome was never recorded; not retrying"
                    .to_string(),
                Some(hash) => format!(
                    "the swap transaction {hash} has no recorded outcome; check it on chain, \
                     it is not sent again"
                ),
            };
            store
                .finish_swap(&row.fill_key, &row.asset_in, FAILED, hash, &detail)
                .await?;
            self.notify(
                &row.pool,
                &row.asset_in,
                NotificationKind::SwapFailed,
                Severity::High,
                detail,
            );
        }
        Ok(())
    }

    async fn discover(&self, store: &Store) -> Result<(), StoreError> {
        for fill in store.fills_awaiting_swap(self.dry_run).await? {
            if fill.dry_run != self.dry_run {
                continue;
            }
            let Some(fill_key) = fill_key(&fill) else {
                continue;
            };
            let swaps = rows_for_fill(&fill_key, &fill);
            if swaps.iter().all(|swap| swap.asset_in == NOTHING) {
                tracing::info!(
                    pool = fill.pool,
                    fill = fill_key,
                    "fill has no non-bid collateral to swap"
                );
            }
            store.insert_swaps(&swaps).await?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn pass_pool(
        &self,
        store: &Store,
        rpc: &RpcClient,
        pool: &PoolConfig,
        tick: LedgerTick,
        rows: &[&SwapRow],
        queue: Option<&SubmissionQueue>,
        execute: bool,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<(), ChainOrStore> {
        let reader = PoolReader::new(rpc, &pool.address);
        let snapshot = reader.snapshot(&[]).await?;
        let accrued = snapshot.accrued_reserves(tick.close_time)?;
        let mut balances = BTreeMap::new();
        if !self.dry_run {
            if let Some(filler) = &self.filler {
                for row in rows {
                    if balances.contains_key(&row.asset_in) {
                        continue;
                    }
                    match reader.balance(&row.asset_in, filler).await {
                        Ok((_, balance)) => {
                            balances.insert(row.asset_in.clone(), balance);
                        }
                        Err(error) => {
                            tracing::warn!(
                                pool = pool.address,
                                asset = row.asset_in,
                                %error,
                                "swap pass could not read a wallet balance"
                            );
                        }
                    }
                }
            }
        }
        for row in rows {
            // Shutdown can begin during the reads above. A swap already
            // enqueued still reports its outcome; no new one starts.
            if *shutdown.borrow() {
                break;
            }
            self.one(
                store,
                row,
                &accrued,
                &snapshot.prices,
                &mut balances,
                queue,
                execute,
            )
            .await?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn one(
        &self,
        store: &Store,
        row: &SwapRow,
        reserves: &BTreeMap<u32, Reserve>,
        prices: &crate::math::OraclePrices,
        balances: &mut BTreeMap<String, i128>,
        queue: Option<&SubmissionQueue>,
        execute: bool,
    ) -> Result<(), StoreError> {
        // The rest stay pending for a later tick, untouched, and so does
        // every armed row until the startup gate opens: nothing before the
        // gate may finish a row it would have sent.
        if self.quoted.load(Ordering::Relaxed) || (!self.dry_run && !execute) {
            return Ok(());
        }
        let Some(reserve) = reserves
            .values()
            .find(|reserve| reserve.asset == row.asset_in)
        else {
            return self
                .skip(store, row, "the collateral is not a reserve of this pool")
                .await;
        };
        let seized = match reserve.to_asset_from_b_token(row.b_tokens) {
            Ok(seized) => seized,
            Err(error) => {
                return self
                    .skip(
                        store,
                        row,
                        &format!("the lot could not be converted: {error}"),
                    )
                    .await;
            }
        };
        if seized == 0 {
            return self
                .skip(store, row, "the lot converts to no underlying")
                .await;
        }
        let Ok(price) = prices.price(&row.asset_in) else {
            return self
                .wait(store, row, "the collateral has no oracle price")
                .await;
        };
        let Ok(out_price) = prices.price(&row.asset_out) else {
            return self
                .wait(store, row, "the bid asset has no oracle price")
                .await;
        };
        let value = match bound::oracle_value(seized, price, reserve.scalar) {
            Ok(value) => value,
            Err(error) => {
                return self
                    .skip(
                        store,
                        row,
                        &format!("the collateral has no oracle value: {error}"),
                    )
                    .await;
            }
        };
        let dust = match to_oracle_units(self.min_value_usd, prices.scalar()) {
            Ok(dust) => dust,
            Err(error) => {
                return self
                    .skip(
                        store,
                        row,
                        &format!("the dust floor could not be scaled: {error}"),
                    )
                    .await;
            }
        };
        if bound::below_dust(value, dust) {
            return self
                .skip(store, row, "the collateral is under SWAP_MIN_VALUE_USD")
                .await;
        }
        let out_reserve = reserves
            .values()
            .find(|reserve| reserve.asset == row.asset_out);
        let Some(out_reserve) = out_reserve else {
            return self
                .skip(store, row, "the bid asset is not a reserve of this pool")
                .await;
        };
        let keep = self.native_floor(&row.asset_in);
        let balance = if !self.dry_run && self.filler.is_some() {
            let Some(balance) = balances.get(&row.asset_in).copied() else {
                return self
                    .wait(store, row, "the wallet balance could not be read")
                    .await;
            };
            balance
        } else {
            seized.saturating_add(keep)
        };
        let amount = bound::spendable(balance, seized, keep);
        if amount == 0 {
            return self
                .wait(
                    store,
                    row,
                    "the wallet does not hold the collateral above the XLM reserve",
                )
                .await;
        }
        if amount < seized {
            let spendable_value = match bound::oracle_value(amount, price, reserve.scalar) {
                Ok(value) => value,
                Err(error) => {
                    return self
                        .skip(
                            store,
                            row,
                            &format!("the spendable collateral has no oracle value: {error}"),
                        )
                        .await;
                }
            };
            if bound::below_dust(spendable_value, dust) {
                return self
                    .wait(
                        store,
                        row,
                        "the spendable collateral is still under SWAP_MIN_VALUE_USD",
                    )
                    .await;
            }
        }
        if self.dry_run && self.filler.is_none() {
            return self
                .skip(
                    store,
                    row,
                    "dry run has no filler account, so no transaction was built",
                )
                .await;
        }
        let submit = execute && !self.dry_run && queue.is_some() && self.filler.is_some();
        // A dry run sends the filler as sourceAccount too, so the service
        // builds the same unsigned transaction an armed run would sign.
        let source = if self.dry_run || submit {
            self.filler.as_deref()
        } else {
            None
        };
        self.quoted.store(true, Ordering::Relaxed);
        let quote = match self
            .client
            .quote(
                &self.asset_param(&row.asset_in),
                &self.asset_param(&row.asset_out),
                amount,
                self.slippage_bps,
                source,
            )
            .await
        {
            Ok(quote) => quote,
            Err(error) => return self.quote_failed(store, row, &error).await,
        };
        let quote = match self.align_quote(
            row,
            amount,
            quote,
            reserve.config.decimals,
            out_reserve.config.decimals,
        ) {
            Ok(quote) => quote,
            Err(reason) => return self.skip(store, row, &reason).await,
        };
        let initial_bound = match self.compute_bound(
            amount,
            price,
            reserve.scalar,
            out_price,
            out_reserve.scalar,
            quote.amount_out,
        ) {
            Ok(bound) => bound,
            Err(reason) => return self.skip(store, row, &reason).await,
        };
        let (quote, tightened) = match self
            .tighten(
                row,
                amount,
                source,
                quote,
                &initial_bound,
                reserve.config.decimals,
                out_reserve.config.decimals,
            )
            .await
        {
            Ok(pair) => pair,
            Err(TightenError::Quote(error)) => return self.quote_failed(store, row, &error).await,
            Err(TightenError::Skip(reason)) => return self.skip(store, row, &reason).await,
        };
        let bound = if tightened {
            match self.compute_bound(
                amount,
                price,
                reserve.scalar,
                out_price,
                out_reserve.scalar,
                quote.amount_out,
            ) {
                Ok(bound) => bound,
                Err(reason) => return self.skip(store, row, &reason).await,
            }
        } else {
            initial_bound
        };
        if quote.amount_out_min < bound.required {
            return self
                .skip(
                    store,
                    row,
                    "the quoted minimum out is below the oracle floor",
                )
                .await;
        }
        tracing::info!(
            pool = row.pool,
            asset_in = row.asset_in,
            asset_out = row.asset_out,
            amount,
            amount_out = quote.amount_out,
            dest_min = bound.required,
            path = quote.path,
            source = quote.source,
            dry_run = self.dry_run,
            "swap planned"
        );
        if self.dry_run {
            return self
                .record_dry_run(store, row, amount, &quote, bound.required)
                .await;
        }
        if !submit {
            return Ok(());
        }
        self.submit(store, row, amount, &quote, bound.required, balances, queue)
            .await
    }

    /// Checks the unsigned transaction a dry run had built, logs that it
    /// passed, and stores the row as logged. Nothing is signed or enqueued.
    async fn record_dry_run(
        &self,
        store: &Store,
        row: &SwapRow,
        amount: i128,
        quote: &SwapQuote,
        dest_min: i128,
    ) -> Result<(), StoreError> {
        let Some(filler) = &self.filler else {
            return self
                .skip(
                    store,
                    row,
                    "dry run has no filler account, so no transaction was built",
                )
                .await;
        };
        let Some(built) = &quote.transaction else {
            return self
                .skip(store, row, "the quote built no transaction")
                .await;
        };
        if let Err(error) = check::verify_swap(
            &built.operation_xdr,
            &ExpectedSwap {
                network_passphrase: &self.network_passphrase,
                quoted_passphrase: &built.network_passphrase,
                source: &quote.source,
                filler,
                asset_in: &row.asset_in,
                asset_out: &row.asset_out,
                amount_in: amount,
                amount_out_min: quote.amount_out_min,
                dest_min,
            },
        ) {
            return self.skip(store, row, &verify_text(&error)).await;
        }
        tracing::info!(
            pool = row.pool,
            asset_in = row.asset_in,
            asset_out = row.asset_out,
            amount,
            amount_out = quote.amount_out,
            dest_min,
            path = quote.path,
            source = quote.source,
            "dry-run swap transaction validated"
        );
        store
            .finish_swap(
                &row.fill_key,
                &row.asset_in,
                LOGGED,
                None,
                &format!(
                    "dry run: validated, out {} min {} via {}",
                    quote.amount_out, dest_min, quote.path
                ),
            )
            .await?;
        Ok(())
    }

    fn compute_bound(
        &self,
        amount: i128,
        price_in: i128,
        scalar_in: i128,
        price_out: i128,
        scalar_out: i128,
        path_out: i128,
    ) -> Result<DestMin, String> {
        match bound::dest_min(
            amount,
            price_in,
            scalar_in,
            price_out,
            scalar_out,
            path_out,
            self.slippage_bps,
        ) {
            Ok(bound) => Ok(bound),
            Err(BoundError::QuoteBelowOracle) => {
                Err("the path quote is worse than the oracle by more than the slippage".to_string())
            }
            Err(BoundError::Math(error)) => {
                Err(format!("the minimum out could not be computed: {error}"))
            }
        }
    }

    fn align_quote(
        &self,
        row: &SwapRow,
        amount: i128,
        quote: SwapQuote,
        decimals_in: u32,
        decimals_out: u32,
    ) -> Result<SwapQuote, String> {
        if quote.needs_trustline {
            return Err(
                "the filler has no trustline for the asset bought; none is added".to_string(),
            );
        }
        if quote.asset_in_contract != row.asset_in || quote.asset_out_contract != row.asset_out {
            return Err("the quote priced different assets than the fill".to_string());
        }
        if quote.asset_in_decimals != decimals_in || quote.asset_out_decimals != decimals_out {
            return Err(
                "the quote's decimals do not match the pool reserve's own decimals".to_string(),
            );
        }
        if quote.amount_in != amount {
            return Err("the quote priced a different amount than the wallet can sell".to_string());
        }
        if quote.amount_out < quote.amount_out_min {
            return Err("the quote minimum out exceeds its quoted output".to_string());
        }
        if quote.slippage_bps > self.slippage_bps {
            return Err("the quote applied more slippage than SWAP_MAX_SLIPPAGE_BPS".to_string());
        }
        Ok(quote)
    }

    /// Re-quotes once, tighter, when the service's minimum is under the
    /// floor this bot will sign. The floor itself does not change. Returns
    /// whether a tighter re-quote was issued.
    #[allow(clippy::too_many_arguments)]
    async fn tighten(
        &self,
        row: &SwapRow,
        amount: i128,
        source: Option<&str>,
        quote: SwapQuote,
        bound: &DestMin,
        decimals_in: u32,
        decimals_out: u32,
    ) -> Result<(SwapQuote, bool), TightenError> {
        if quote.amount_out_min >= bound.required {
            return Ok((quote, false));
        }
        let Some(tighter) = bound::slippage_to_hold(quote.amount_out, bound.required) else {
            return Err(TightenError::Skip(
                "no slippage the API accepts keeps the oracle floor".to_string(),
            ));
        };
        if tighter >= self.slippage_bps {
            return Err(TightenError::Skip(
                "the quoted minimum out is below the oracle floor".to_string(),
            ));
        }
        let quote = self
            .client
            .quote(
                &self.asset_param(&row.asset_in),
                &self.asset_param(&row.asset_out),
                amount,
                tighter,
                source,
            )
            .await
            .map_err(TightenError::Quote)?;
        let quote = self
            .align_quote(row, amount, quote, decimals_in, decimals_out)
            .map_err(TightenError::Skip)?;
        Ok((quote, true))
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn submit(
        &self,
        store: &Store,
        row: &SwapRow,
        amount: i128,
        quote: &SwapQuote,
        dest_min: i128,
        balances: &mut BTreeMap<String, i128>,
        queue: Option<&SubmissionQueue>,
    ) -> Result<(), StoreError> {
        let Some(built) = &quote.transaction else {
            return self
                .skip(store, row, "the quote built no transaction")
                .await;
        };
        let Some(filler) = &self.filler else {
            return self
                .skip(store, row, "there is no filler account to sign with")
                .await;
        };
        let operation = match check::verify_swap(
            &built.operation_xdr,
            &ExpectedSwap {
                network_passphrase: &self.network_passphrase,
                quoted_passphrase: &built.network_passphrase,
                source: &quote.source,
                filler,
                asset_in: &row.asset_in,
                asset_out: &row.asset_out,
                amount_in: amount,
                amount_out_min: quote.amount_out_min,
                dest_min,
            },
        ) {
            Ok(operation) => operation,
            Err(error) => return self.skip(store, row, &verify_text(&error)).await,
        };
        let Some(attempts) = store.claim_swap(&row.fill_key, &row.asset_in).await? else {
            tracing::warn!(
                pool = row.pool,
                asset = row.asset_in,
                "the swap was no longer pending when it was claimed"
            );
            return Ok(());
        };
        let Some(queue) = queue else {
            store
                .release_swap(&row.fill_key, &row.asset_in, "no submission queue", true)
                .await?;
            return Ok(());
        };
        let outcome = queue
            .enqueue(Submission {
                operation,
                priority: Priority::Normal,
                label: format!("swap {} to {}", row.asset_in, row.asset_out),
                retries: SWAP_RETRIES,
                poll_ledgers: None,
            })
            .await;
        if may_have_sent(&outcome) {
            self.sent.store(true, Ordering::Relaxed);
        }
        match &outcome {
            Ok(TxOutcome::Succeeded { .. }) => {
                let hash = outcome_hash(outcome.as_ref().ok());
                if let Some(balance) = balances.get_mut(&row.asset_in) {
                    *balance = balance.saturating_sub(amount);
                }
                store
                    .finish_swap(
                        &row.fill_key,
                        &row.asset_in,
                        COMPLETED,
                        hash.as_deref(),
                        "landed",
                    )
                    .await?;
            }
            Ok(TxOutcome::Unknown { .. }) => {
                let hash = outcome_hash(outcome.as_ref().ok());
                if let Some(balance) = balances.get_mut(&row.asset_in) {
                    *balance = balance.saturating_sub(amount);
                }
                store
                    .finish_swap(
                        &row.fill_key,
                        &row.asset_in,
                        SUBMITTED,
                        hash.as_deref(),
                        "the outcome is unknown; not sent again",
                    )
                    .await?;
                self.notify(
                    &row.pool,
                    &row.asset_in,
                    NotificationKind::SwapFailed,
                    Severity::High,
                    "a swap was submitted and its outcome is unknown".to_string(),
                );
            }
            Ok(other) => {
                let hash = other.hash().to_hex();
                let detail = format!("the swap transaction {hash} {}", other.status());
                self.after_attempt(store, row, attempts, Some(&hash), &detail)
                    .await?;
            }
            Err(QueueError::Chain(error)) => {
                let detail = format!("the swap was not sent: {error}");
                self.after_attempt(store, row, attempts, None, &detail)
                    .await?;
            }
            Err(QueueError::ShuttingDown) => {
                // Dequeued after shutdown began and never attempted.
                store
                    .release_swap(
                        &row.fill_key,
                        &row.asset_in,
                        "the bot was shutting down; not attempted",
                        true,
                    )
                    .await?;
            }
            Err(QueueError::Closed) => {
                // The worker is gone, and it may have sent this swap before
                // its reply was lost. The claim stays `submitted`, so
                // recovery fails it once rather than sending it again.
                tracing::warn!(
                    pool = row.pool,
                    asset = row.asset_in,
                    "the swap queue closed before it answered; the claim is kept"
                );
            }
        }
        Ok(())
    }

    async fn after_attempt(
        &self,
        store: &Store,
        row: &SwapRow,
        attempts: i32,
        tx_hash: Option<&str>,
        detail: &str,
    ) -> Result<(), StoreError> {
        if attempts >= MAX_ATTEMPTS {
            store
                .finish_swap(&row.fill_key, &row.asset_in, FAILED, tx_hash, detail)
                .await?;
            self.notify(
                &row.pool,
                &row.asset_in,
                NotificationKind::SwapFailed,
                Severity::High,
                detail.to_string(),
            );
        } else {
            store
                .release_swap(&row.fill_key, &row.asset_in, detail, false)
                .await?;
        }
        Ok(())
    }

    async fn quote_failed(
        &self,
        store: &Store,
        row: &SwapRow,
        error: &QuoteError,
    ) -> Result<(), StoreError> {
        let detail = error.to_string();
        if error.terminal() {
            return self.skip(store, row, &detail).await;
        }
        let attempts = store
            .note_swap_attempt(&row.fill_key, &row.asset_in, &detail, MAX_ATTEMPTS)
            .await?;
        tracing::warn!(
            pool = row.pool,
            asset = row.asset_in,
            attempts,
            %error,
            "swap quote failed"
        );
        // `note_swap_attempt` has already failed the row at the cap.
        if attempts >= MAX_ATTEMPTS {
            self.notify(
                &row.pool,
                &row.asset_in,
                NotificationKind::SwapFailed,
                Severity::High,
                detail,
            );
        }
        Ok(())
    }

    async fn skip(&self, store: &Store, row: &SwapRow, detail: &str) -> Result<(), StoreError> {
        tracing::warn!(
            pool = row.pool,
            asset = row.asset_in,
            detail,
            "swap skipped"
        );
        store
            .finish_swap(&row.fill_key, &row.asset_in, SKIPPED, None, detail)
            .await?;
        self.notify(
            &row.pool,
            &row.asset_in,
            NotificationKind::SwapSkipped,
            Severity::Medium,
            detail.to_string(),
        );
        Ok(())
    }

    async fn wait(&self, store: &Store, row: &SwapRow, detail: &str) -> Result<(), StoreError> {
        let waits = store.note_swap_wait(&row.fill_key, &row.asset_in).await?;
        tracing::debug!(
            pool = row.pool,
            asset = row.asset_in,
            waits,
            detail,
            "swap waiting"
        );
        if waits == WAIT_NOTICE {
            self.notify(
                &row.pool,
                &row.asset_in,
                NotificationKind::SwapSkipped,
                Severity::Medium,
                detail.to_string(),
            );
        }
        Ok(())
    }

    fn native_floor(&self, asset: &str) -> i128 {
        if asset == self.native_contract {
            self.xlm_reserve.max(self.xlm_fee_reserve)
        } else {
            0
        }
    }

    fn asset_param(&self, contract: &str) -> String {
        if contract == self.native_contract {
            "native".to_string()
        } else {
            contract.to_string()
        }
    }

    fn notify(
        &self,
        pool: &str,
        asset: &str,
        kind: NotificationKind,
        severity: Severity,
        message: String,
    ) {
        self.notifier.notify(Notification {
            kind,
            severity,
            pool: pool.to_string(),
            account: Some(asset.to_string()),
            message,
            cooldown_scope: None,
        });
    }
}

enum TightenError {
    Quote(QuoteError),
    Skip(String),
}

/// The key a fill's swaps are stored under. An armed fill with no hash has
/// none: claiming it would not survive a restart that sees the same fill
/// again under a different key.
fn fill_key(fill: &UnswappedFill) -> Option<String> {
    if fill.dry_run {
        Some(format!("dry-run:{}", fill.id))
    } else {
        fill.tx_hash.clone().filter(|hash| !hash.is_empty())
    }
}

/// One pending row per lot asset that is not itself the bid. A fill with
/// nothing to sell gets the sentinel, so discovery does not repeat it.
/// `true` when a swap may have moved the wallet: it landed, failed (the fee
/// was charged), may still land, or its reply was lost after a send.
/// `Expired` and every other queue error provably sent nothing.
fn may_have_sent(outcome: &Result<TxOutcome, QueueError>) -> bool {
    matches!(
        outcome,
        Ok(TxOutcome::Succeeded { .. } | TxOutcome::Failed { .. } | TxOutcome::Unknown { .. })
            | Err(QueueError::Closed)
    )
}

fn rows_for_fill(fill_key: &str, fill: &UnswappedFill) -> Vec<NewSwap> {
    // `bid` is the scaled bid, which a fill at the end of the ramp leaves
    // empty; `bid_asset` is the auction's own, recorded at fill time.
    let Some(asset_out) = fill.bid_asset.clone().or_else(|| single_bid(&fill.bid)) else {
        return vec![NewSwap {
            fill_key: fill_key.to_string(),
            pool: fill.pool.clone(),
            asset_in: NOTHING.to_string(),
            asset_out: NOTHING.to_string(),
            b_tokens: 0,
            dry_run: fill.dry_run,
            status: SKIPPED.to_string(),
            detail: Some("the fill does not have exactly one bid asset".to_string()),
        }];
    };
    let mut rows: Vec<NewSwap> = fill
        .lot
        .iter()
        .filter(|(asset, amount)| *asset != &asset_out && **amount > 0)
        .map(|(asset, amount)| NewSwap {
            fill_key: fill_key.to_string(),
            pool: fill.pool.clone(),
            asset_in: asset.clone(),
            asset_out: asset_out.clone(),
            b_tokens: *amount,
            dry_run: fill.dry_run,
            status: PENDING.to_string(),
            detail: None,
        })
        .collect();
    if rows.is_empty() {
        rows.push(NewSwap {
            fill_key: fill_key.to_string(),
            pool: fill.pool.clone(),
            asset_in: NOTHING.to_string(),
            asset_out,
            b_tokens: 0,
            dry_run: fill.dry_run,
            status: SKIPPED.to_string(),
            detail: Some("the lot is the bid asset".to_string()),
        });
    }
    rows
}

/// The bid asset, when there is exactly one with a positive amount.
fn single_bid(bid: &BTreeMap<String, i128>) -> Option<String> {
    let mut assets = bid
        .iter()
        .filter(|(_, amount)| **amount > 0)
        .map(|(asset, _)| asset.clone());
    let asset = assets.next()?;
    if assets.next().is_some() {
        None
    } else {
        Some(asset)
    }
}

fn verify_text(error: &VerifyError) -> String {
    format!("the swap transaction was not signed: {error}")
}

fn outcome_hash(outcome: Option<&TxOutcome>) -> Option<String> {
    outcome.map(|outcome| outcome.hash().to_hex())
}

/// A chain or arithmetic failure while reading one pool. The caller logs
/// it and leaves the rows pending. A store failure is not in here: that
/// one ends the tick.
#[derive(Debug, thiserror::Error)]
enum ChainOrStore {
    #[error(transparent)]
    Chain(#[from] crate::chain::ChainError),
    #[error(transparent)]
    Math(#[from] crate::math::MathError),
    #[error(transparent)]
    Store(#[from] StoreError),
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::chain::rpc::RpcClient;
    use crate::chain::xdr::{AuctionType, FillPercent};
    use crate::chain::TxHash;
    use crate::config::Secret;
    use crate::notifier::{LogChannel, Notifier};
    use crate::store::{FillRecord, Store};

    fn sample_tick() -> LedgerTick {
        LedgerTick {
            sequence: 100,
            close_time: 1_700_000_000,
        }
    }

    fn test_engine(api_url: String, dry_run: bool) -> SwapEngine {
        SwapEngine::try_new(
            &SwapConfig {
                enabled: true,
                api_url,
                api_key: Some(Secret::new("test-key")),
                max_slippage_bps: 100,
                xlm_reserve: 0,
                min_value_usd: 0,
                dry_run,
            },
            None,
            "Standalone Network ; February 2017".to_string(),
            "CNATIVE".to_string(),
            0,
            Arc::new(Notifier::new(Box::new(LogChannel), Duration::from_hours(1))),
        )
        .expect("engine")
    }

    fn sample_fill(dry_run: bool) -> FillRecord {
        FillRecord {
            pool: "POOL".to_string(),
            account: "GUSER".to_string(),
            auction_type: AuctionType::UserLiquidation,
            fill_ledger: 100,
            percent: FillPercent::try_from(100).unwrap(),
            bid: BTreeMap::from([("CBID".to_string(), 100)]),
            lot: BTreeMap::from([("CLOT".to_string(), 50)]),
            bid_asset: Some("CBID".to_string()),
            bid_value: 100,
            lot_value: 110,
            est_profit: 10,
            dry_run,
        }
    }

    #[test]
    fn a_fill_of_the_bid_asset_alone_records_nothing_to_sell() {
        let mut bid = BTreeMap::new();
        bid.insert("USDC".to_string(), 10);
        let mut lot = BTreeMap::new();
        lot.insert("USDC".to_string(), 10);
        let fill = UnswappedFill {
            id: 1,
            tx_hash: Some("ab".to_string()),
            pool: "POOL".to_string(),
            dry_run: false,
            bid,
            lot,
            bid_asset: None,
        };
        let rows = rows_for_fill("ab", &fill);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].asset_in, "-");
        assert_eq!(rows[0].status, "skipped");
        assert!(!rows[0].dry_run);
    }

    #[test]
    fn two_bid_assets_are_not_guessed() {
        let mut bid = BTreeMap::new();
        bid.insert("USDC".to_string(), 10);
        bid.insert("XLM".to_string(), 10);
        let mut lot = BTreeMap::new();
        lot.insert("XLM".to_string(), 5);
        let fill = UnswappedFill {
            id: 1,
            tx_hash: Some("ab".to_string()),
            pool: "POOL".to_string(),
            dry_run: false,
            bid,
            lot,
            bid_asset: None,
        };
        let rows = rows_for_fill("ab", &fill);
        assert_eq!(rows[0].status, "skipped");
        assert!(rows[0].detail.as_deref().unwrap().contains("exactly one"));
    }

    #[test]
    fn collateral_other_than_the_bid_is_pending() {
        let mut bid = BTreeMap::new();
        bid.insert("USDC".to_string(), 10);
        let mut lot = BTreeMap::new();
        lot.insert("XLM".to_string(), 5);
        lot.insert("USDC".to_string(), 1);
        let fill = UnswappedFill {
            id: 7,
            tx_hash: None,
            pool: "POOL".to_string(),
            dry_run: true,
            bid,
            lot,
            bid_asset: None,
        };
        assert_eq!(fill_key(&fill).as_deref(), Some("dry-run:7"));
        let rows = rows_for_fill("dry-run:7", &fill);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].asset_in, "XLM");
        assert_eq!(rows[0].asset_out, "USDC");
        assert_eq!(rows[0].b_tokens, 5);
        assert!(rows[0].dry_run);
        assert_eq!(rows[0].status, "pending");
    }

    /// A fill at the end of the ramp (`free-fill`, the default) takes on no
    /// bid, so `bid` is empty. The auction's recorded bid asset is still
    /// what the collateral is sold for.
    #[test]
    fn a_free_fill_sells_for_the_auctions_bid_asset() {
        let mut lot = BTreeMap::new();
        lot.insert("XLM".to_string(), 5);
        let fill = UnswappedFill {
            id: 3,
            tx_hash: Some("cd".to_string()),
            pool: "POOL".to_string(),
            dry_run: false,
            bid: BTreeMap::new(),
            lot,
            bid_asset: Some("USDC".to_string()),
        };
        let rows = rows_for_fill("cd", &fill);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].asset_in, "XLM");
        assert_eq!(rows[0].asset_out, "USDC");
        assert_eq!(rows[0].status, "pending");
    }

    /// A swap interrupted with its hash known is finished once, hash kept,
    /// rather than left `submitted` and reported on every pass.
    #[sqlx::test(migrations = "./migrations")]
    async fn an_interrupted_swap_with_a_hash_is_finished_once(db: sqlx::PgPool) {
        let store = Store::from_pool(db);
        store
            .insert_swaps(&[NewSwap {
                fill_key: "def".to_string(),
                pool: "POOL".to_string(),
                asset_in: "CLOT".to_string(),
                asset_out: "CBID".to_string(),
                b_tokens: 12,
                dry_run: false,
                status: "submitted".to_string(),
                detail: None,
            }])
            .await
            .expect("insert");
        let hash = "ef".repeat(32);
        store
            .finish_swap("def", "CLOT", "submitted", Some(&hash), "unknown")
            .await
            .expect("hash");
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(500))
            .expect(0)
            .mount(&server)
            .await;
        let engine = test_engine(server.uri(), false);
        let rpc = RpcClient::new("http://127.0.0.1:9", None).expect("rpc");
        engine
            .pass(
                &store,
                &rpc,
                &[],
                sample_tick(),
                None,
                true,
                &watch::channel(false).1,
            )
            .await
            .expect("pass");
        assert!(store.submitted_swaps().await.expect("submitted").is_empty());
        let (status, kept) = sqlx::query_as::<_, (String, Option<String>)>(
            "SELECT status, swap_tx_hash FROM swaps WHERE fill_key = 'def'",
        )
        .fetch_one(store.pool())
        .await
        .expect("row");
        assert_eq!(status, "failed");
        assert_eq!(kept.as_deref(), Some(hash.as_str()));
    }

    /// The failed quote that reaches the cap fails the row in the same
    /// update, so no crash can leave a pending row at the cap.
    #[sqlx::test(migrations = "./migrations")]
    async fn the_capped_quote_failure_fails_the_row_at_once(db: sqlx::PgPool) {
        let store = Store::from_pool(db);
        store
            .insert_swaps(&[NewSwap {
                fill_key: "abc".to_string(),
                pool: "POOL".to_string(),
                asset_in: "CLOT".to_string(),
                asset_out: "CBID".to_string(),
                b_tokens: 12,
                dry_run: false,
                status: "pending".to_string(),
                detail: None,
            }])
            .await
            .expect("insert");
        for expected in 1..MAX_ATTEMPTS {
            let attempts = store
                .note_swap_attempt("abc", "CLOT", "quote failed", MAX_ATTEMPTS)
                .await
                .expect("note");
            assert_eq!(attempts, expected);
            assert_eq!(store.pending_swaps(false).await.expect("pending").len(), 1);
        }
        let attempts = store
            .note_swap_attempt("abc", "CLOT", "quote failed", MAX_ATTEMPTS)
            .await
            .expect("note");
        assert_eq!(attempts, MAX_ATTEMPTS);
        assert!(store
            .pending_swaps(false)
            .await
            .expect("pending")
            .is_empty());
    }

    /// A claim that survived a restart with no transaction hash is failed
    /// and not quoted again. Quoting it would be a second swap.
    #[sqlx::test(migrations = "./migrations")]
    async fn a_lost_claim_is_not_quoted_again(db: sqlx::PgPool) {
        let store = Store::from_pool(db);
        store
            .insert_swaps(&[NewSwap {
                fill_key: "abc".to_string(),
                pool: "POOL".to_string(),
                asset_in: "CLOT".to_string(),
                asset_out: "CBID".to_string(),
                b_tokens: 12,
                dry_run: false,
                status: "submitted".to_string(),
                detail: None,
            }])
            .await
            .expect("insert");
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(500))
            .expect(0)
            .mount(&server)
            .await;
        let engine = test_engine(server.uri(), false);
        let rpc = RpcClient::new("http://127.0.0.1:9", None).expect("rpc");
        engine
            .pass(
                &store,
                &rpc,
                &[],
                sample_tick(),
                None,
                true,
                &watch::channel(false).1,
            )
            .await
            .expect("pass");
        engine
            .pass(
                &store,
                &rpc,
                &[],
                sample_tick(),
                None,
                true,
                &watch::channel(false).1,
            )
            .await
            .expect("again");
        let status = sqlx::query_scalar!("SELECT status FROM swaps WHERE fill_key = 'abc'")
            .fetch_one(store.pool())
            .await
            .expect("status");
        assert_eq!(status, "failed");
        assert!(store
            .pending_swaps(false)
            .await
            .expect("pending")
            .is_empty());
    }

    /// A dry run validates the unsigned transaction and does not submit it.
    /// A transaction that fails the check is skipped, with no hash.
    #[sqlx::test(migrations = "./migrations")]
    async fn a_dry_run_validates_and_does_not_submit(db: sqlx::PgPool) {
        let store = Store::from_pool(db);
        store
            .insert_swaps(&[NewSwap {
                fill_key: "dry-run:1".to_string(),
                pool: "POOL".to_string(),
                asset_in: "CLOT".to_string(),
                asset_out: "CBID".to_string(),
                b_tokens: 12,
                dry_run: true,
                status: "pending".to_string(),
                detail: None,
            }])
            .await
            .expect("insert");
        let mut engine = test_engine("http://127.0.0.1:9".to_string(), true);
        let filler = crate::chain::signer::Signer::from_secret(
            &stellar_strkey::ed25519::PrivateKey(
                ed25519_dalek::SigningKey::from_bytes(&[7_u8; 32]).to_bytes(),
            )
            .to_string(),
        )
        .expect("filler");
        engine.filler = Some(filler.address().to_string());
        let mut pending = store.pending_swaps(true).await.expect("pending");
        let row = pending.pop().expect("row");
        let quote = SwapQuote {
            asset_in_contract: row.asset_in.clone(),
            asset_in_decimals: 7,
            asset_out_contract: row.asset_out.clone(),
            asset_out_decimals: 7,
            amount_in: 5_000_000,
            amount_out: 4_100_000,
            amount_out_min: 4_000_000,
            source: "aquarius".to_string(),
            path: "CLOT -> CBID".to_string(),
            slippage_bps: 100,
            transaction: Some(crate::swap::api::BuiltTransaction {
                operation_xdr: "AAAA".to_string(),
                network_passphrase: "Standalone Network ; February 2017".to_string(),
            }),
            needs_trustline: false,
        };
        engine
            .record_dry_run(&store, &row, quote.amount_in, &quote, 3_900_000)
            .await
            .expect("recorded");
        let (status, hash, detail): (String, Option<String>, Option<String>) = sqlx::query_as(
            "SELECT status, swap_tx_hash, detail FROM swaps WHERE fill_key = 'dry-run:1'",
        )
        .fetch_one(store.pool())
        .await
        .expect("row");
        assert_eq!(status, "skipped");
        assert!(hash.is_none());
        let detail = detail.expect("detail");
        assert!(detail.contains("could not be decoded"), "{detail}");
    }

    /// An armed engine never discovers historical dry-run fills and never
    /// picks up pending dry-run swap rows.
    #[sqlx::test(migrations = "./migrations")]
    async fn an_armed_engine_ignores_dry_run_fills_and_failed_live_fills(db: sqlx::PgPool) {
        let store = Store::from_pool(db);
        let dry_id = store.record_fill(&sample_fill(true)).await.expect("dry");
        let failed_id = store
            .record_fill(&sample_fill(false))
            .await
            .expect("failed");
        store
            .attach_fill_tx(failed_id, &"aa".repeat(32), "failed")
            .await
            .expect("attach failed");
        let expired_id = store
            .record_fill(&sample_fill(false))
            .await
            .expect("expired");
        store
            .attach_fill_tx(expired_id, &"bb".repeat(32), "expired")
            .await
            .expect("attach expired");
        store
            .insert_swaps(&[NewSwap {
                fill_key: format!("dry-run:{dry_id}"),
                pool: "POOL".to_string(),
                asset_in: "CLOT".to_string(),
                asset_out: "CBID".to_string(),
                b_tokens: 50,
                dry_run: true,
                status: "pending".to_string(),
                detail: None,
            }])
            .await
            .expect("insert dry pending");

        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(500))
            .expect(0)
            .mount(&server)
            .await;
        let engine = test_engine(server.uri(), false);
        let rpc = RpcClient::new("http://127.0.0.1:9", None).expect("rpc");
        engine
            .pass(
                &store,
                &rpc,
                &[],
                sample_tick(),
                None,
                true,
                &watch::channel(false).1,
            )
            .await
            .expect("armed pass");

        assert!(store
            .pending_swaps(false)
            .await
            .expect("no live swaps")
            .is_empty());
        assert_eq!(
            store
                .pending_swaps(true)
                .await
                .expect("dry untouched")
                .len(),
            1
        );
    }

    /// A dry-run engine never discovers live fills, never marks live pending
    /// swaps `logged`, and never closes live `submitted` swaps.
    #[sqlx::test(migrations = "./migrations")]
    async fn a_dry_run_engine_leaves_live_swaps_untouched(db: sqlx::PgPool) {
        let store = Store::from_pool(db);
        let live_id = store.record_fill(&sample_fill(false)).await.expect("live");
        let live_hash = "cc".repeat(32);
        store
            .attach_fill_tx(live_id, &live_hash, "succeeded")
            .await
            .expect("attach");
        store
            .insert_swaps(&[
                NewSwap {
                    fill_key: "live-pending".to_string(),
                    pool: "POOL".to_string(),
                    asset_in: "CLOT".to_string(),
                    asset_out: "CBID".to_string(),
                    b_tokens: 50,
                    dry_run: false,
                    status: "pending".to_string(),
                    detail: None,
                },
                NewSwap {
                    fill_key: "live-submitted".to_string(),
                    pool: "POOL".to_string(),
                    asset_in: "CLOT".to_string(),
                    asset_out: "CBID".to_string(),
                    b_tokens: 50,
                    dry_run: false,
                    status: "submitted".to_string(),
                    detail: None,
                },
            ])
            .await
            .expect("insert live");

        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(500))
            .expect(0)
            .mount(&server)
            .await;
        let engine = test_engine(server.uri(), true);
        let rpc = RpcClient::new("http://127.0.0.1:9", None).expect("rpc");
        engine
            .pass(
                &store,
                &rpc,
                &[],
                sample_tick(),
                None,
                false,
                &watch::channel(false).1,
            )
            .await
            .expect("dry pass");

        assert_eq!(
            store
                .fills_awaiting_swap(false)
                .await
                .expect("live fill still awaiting")
                .len(),
            1
        );
        assert_eq!(
            store
                .pending_swaps(false)
                .await
                .expect("live pending untouched")
                .len(),
            1
        );
        assert_eq!(
            store
                .submitted_swaps()
                .await
                .expect("live submitted untouched")
                .len(),
            1
        );
    }

    #[test]
    fn an_armed_fill_with_no_hash_is_not_keyed() {
        let fill = UnswappedFill {
            id: 3,
            tx_hash: None,
            pool: "POOL".to_string(),
            dry_run: false,
            bid: BTreeMap::new(),
            lot: BTreeMap::new(),
            bid_asset: None,
        };
        assert!(fill_key(&fill).is_none());
    }

    /// The filler re-reads its wallet only when this says so, so a swap
    /// that landed must say so and one that never left must not.
    #[test]
    fn only_a_swap_that_may_have_left_moves_the_wallet() {
        let landed = Ok(TxOutcome::Succeeded {
            hash: TxHash([1_u8; 32]),
            ledger: 9,
            return_value: None,
        });
        assert!(may_have_sent(&landed));
        assert!(may_have_sent(&Err(QueueError::Closed)));
        assert!(!may_have_sent(&Err(QueueError::ShuttingDown)));
    }
}
