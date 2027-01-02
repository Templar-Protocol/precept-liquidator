//! Notifications: a swappable delivery channel, deduplication in front of
//! it so a repeating failure notifies once rather than every tick, and a
//! bounded number of deliveries in flight behind it.
//!
//! Spec §7: "Notifications go to Telegram behind the `NotificationChannel`
//! trait with Templar's shell: deduplication by `(pool, account, kind)` with
//! a cooldown, a bounded in-flight semaphore, and `drain()` on every exit
//! path." This module is the trait, the dedup, the semaphore, `drain()` and
//! a log-only channel. [`NotificationKind`] lists every kind that section
//! names, plus [`NotificationKind::PositionEligible`] (a borrower at or
//! below the liquidation threshold) and
//! [`NotificationKind::PositionApproaching`] (above that threshold and at
//! or below a warn threshold). Both use this module's existing `notify`,
//! dedup and [`crate::notifier::telegram::format_text`]; neither adds a
//! channel. An approaching alert carries the crossed threshold as its
//! cooldown scope, so each warning tier is its own `(pool, account, kind)`
//! key and a 1.04 warning does not suppress a later 1.02 warning. A
//! tighter tier that is still cooling does suppress a looser one, so a
//! recovery bounce does not raise a warning the drop already passed. A
//! configured store persists a successful delivery so the cooldown holds
//! across process runs. The existing `kind` text column holds the
//! destination-prefixed scoped label
//! (`telegram:<chat>:position_approaching:1.04`); no migration is
//! required.
//!
//! Spec §8: "Notifier and metrics failures never affect trading" —
//! [`Notifier::notify`] therefore returns no `Result`, **and does not
//! await the channel at all**. It answers what it did with the
//! notification ([`Delivery`]) and leaves the delivery itself to a spawned
//! task holding one of [`NOTIFY_IN_FLIGHT`] permits, so a channel that
//! takes seconds to answer — or never answers — delays no tick, no
//! liquidation and no fill. Two consequences a caller must know:
//!
//! - A delivery that *fails* fails after `notify` has already answered
//!   [`Delivery::Queued`]. The task logs it, rolls back the dedup entry so
//!   the next attempt is not suppressed by a send that never happened, and
//!   writes the notification through [`LogChannel`] so the operator still
//!   sees it. Nothing upstream is told, and nothing retries it.
//! - A notification that finds every permit taken is [`Delivery::Dropped`]:
//!   logged, written through [`LogChannel`], its dedup entry rolled back,
//!   and never handed to the channel. Dropping is the deliberate answer to
//!   a stuck channel — the alternative is a queue that grows for as long as
//!   the channel is down.
//!
//! Because `notify` spawns, a [`Notifier`] must be used from inside a tokio
//! runtime. [`Notifier::drain`] is what an exit path calls to give the
//! in-flight sends a bounded chance to finish before the process leaves.
//!
//! [`NotificationChannel::send`] returns a boxed future rather than being an
//! `async fn` so the trait stays object-safe without an `async_trait`
//! dependency: `Notifier` holds one behind `Box<dyn NotificationChannel>`.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::Semaphore;

use crate::config::NetworkName;
use crate::metrics::{DeliveryLabel, Metrics};
use crate::store::{NotificationCooldown, Store, StoreError};

/// The Telegram [`NotificationChannel`]: `sendMessage` for delivery, `getMe`
/// to verify credentials at startup.
pub mod telegram;

/// How many deliveries may be in flight at once. Past this a notification
/// is dropped rather than queued: a channel that has stopped answering must
/// cost a bounded amount of memory and a bounded number of tasks, and a
/// notification that has waited behind ten others is stale anyway.
pub const NOTIFY_IN_FLIGHT: usize = 10;

/// How long an exit path gives [`Notifier::drain`] before it leaves the
/// in-flight sends behind. Long enough for a slow HTTP round trip, short
/// enough that a wedged channel cannot hold up a shutdown.
pub const DRAIN_BUDGET: Duration = Duration::from_secs(10);

/// How urgently a notification should be surfaced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Severity {
    /// Worth recording, not worth waking anyone: the bot did what it
    /// meant to.
    Low,
    /// Something did not go as planned and the bot handled it. Worth
    /// looking at, not worth interrupting anything for.
    Medium,
    /// Money or the bot's own position is at stake, or the bot has
    /// stopped making progress at something it is meant to finish.
    High,
}

/// Every kind of notification spec §7 names. A closed set:
/// [`NotificationKind::as_str`] is a metric label, so a new variant is
/// never added quietly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum NotificationKind {
    AuctionCreated,
    BadDebtReported,
    FillConfirmed,
    FillFailed,
    SubmissionDropped,
    UnwindLeftovers,
    PollerStalled,
    RpcFailing,
    EventGap,
    UnfundedFill,
    /// A `bad_debt` event was seen on chain. The ADR-0008 fork declares
    /// that event with zero call sites, so it cannot be emitted by the
    /// contract this bot is written against: one means the pool is
    /// running stock wasm, and every assumption about default handling —
    /// the supplier haircut, orphan custody, the fill's own health
    /// projection — is void. An alarm, never something to act on.
    StockWasmDetected,
    /// A reserve the oracle has no price for — a feed tripped or gone
    /// stale, which Precept's oracle adapter answers as no price. The
    /// borrowers holding it are tracked unvalued: the contract refuses
    /// priced actions on them until it returns, and the bot keeps
    /// following the pool meanwhile. `account` carries the asset, so a
    /// second asset in the same pool is not deduplicated by the first.
    ReserveUnpriced,
    /// A borrower's health factor is at or below `LIQ_HF_THRESHOLD`.
    /// `account` is the borrower, so the existing `(pool, account, kind)`
    /// cooldown is one alert per position. Raised from the auctioneer's
    /// decision and from the alert-only watch, both through
    /// [`Notifier::notify`].
    PositionEligible,
    /// A borrower's health factor is above `LIQ_HF_THRESHOLD` and at or
    /// below a `LIQ_WARN_HF_THRESHOLD` tier. A different kind from
    /// [`Self::PositionEligible`], so the two cooldowns are independent:
    /// an approaching alert does not suppress the liquidatable one when
    /// the position crosses the liquidation threshold. Each warning
    /// threshold is a further cooldown scope on this kind, so a looser
    /// tier does not suppress a later tighter one. A still-cooling
    /// tighter tier does suppress looser tiers for the same pool and
    /// account.
    PositionApproaching,
    /// Seized collateral was not swapped. The route was missing, the quote
    /// was worse than the oracle allows, or the wallet does not yet hold
    /// the collateral. `account` is the asset, so one pool's collateral
    /// does not silence another's. The fill itself is unchanged.
    SwapSkipped,
    /// A swap was submitted and did not land, or it was claimed and then
    /// lost. It is not retried once its attempt budget is spent, and a
    /// claim whose outcome was never recorded is not retried at all.
    /// `account` is the asset.
    SwapFailed,
    /// A fill transaction passed its ledger bound without ever being
    /// included (`TxOutcome::Expired`), which is the primary symptom of
    /// Soroban footprint-lock censorship or an underpriced inclusion bid.
    FillExpired,
    /// An open user-liquidation auction has aged past the alert threshold
    /// (default `> +190` ledgers), approaching or entering the block
    /// 200→400 bid-decay zone.
    AuctionAging,
    /// A high-instruction (`> 100M`) transaction invoking a non-pool
    /// contract declared a monitored pool's `Auction` or `Positions` key in
    /// `footprint.read_write` — a Soroban footprint-locking censorship signal.
    FootprintLockDetected,
}

impl NotificationKind {
    /// The snake_case label spec §7's kind names this. Stable: it is also
    /// a metric label, so changing one changes a dashboard.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AuctionCreated => "auction_created",
            Self::BadDebtReported => "bad_debt_reported",
            Self::FillConfirmed => "fill_confirmed",
            Self::FillFailed => "fill_failed",
            Self::SubmissionDropped => "submission_dropped",
            Self::UnwindLeftovers => "unwind_leftovers",
            Self::PollerStalled => "poller_stalled",
            Self::RpcFailing => "rpc_failing",
            Self::EventGap => "event_gap",
            Self::UnfundedFill => "unfunded_fill",
            Self::StockWasmDetected => "stock_wasm_detected",
            Self::ReserveUnpriced => "reserve_unpriced",
            Self::PositionEligible => "position_eligible",
            Self::PositionApproaching => "position_approaching",
            Self::SwapSkipped => "swap_skipped",
            Self::SwapFailed => "swap_failed",
            Self::FillExpired => "fill_expired",
            Self::AuctionAging => "auction_aging",
            Self::FootprintLockDetected => "footprint_lock_detected",
        }
    }

    /// The kind `label` was written as, or `None` when it is not one this
    /// crate emits. A persisted cooldown from a newer or older build is
    /// skipped rather than failing the restore.
    fn from_label(label: &str) -> Option<Self> {
        Some(match label {
            "auction_created" => Self::AuctionCreated,
            "bad_debt_reported" => Self::BadDebtReported,
            "fill_confirmed" => Self::FillConfirmed,
            "fill_failed" => Self::FillFailed,
            "submission_dropped" => Self::SubmissionDropped,
            "unwind_leftovers" => Self::UnwindLeftovers,
            "poller_stalled" => Self::PollerStalled,
            "rpc_failing" => Self::RpcFailing,
            "event_gap" => Self::EventGap,
            "unfunded_fill" => Self::UnfundedFill,
            "stock_wasm_detected" => Self::StockWasmDetected,
            "reserve_unpriced" => Self::ReserveUnpriced,
            "position_eligible" => Self::PositionEligible,
            "position_approaching" => Self::PositionApproaching,
            "swap_skipped" => Self::SwapSkipped,
            "swap_failed" => Self::SwapFailed,
            "fill_expired" => Self::FillExpired,
            "auction_aging" => Self::AuctionAging,
            "footprint_lock_detected" => Self::FootprintLockDetected,
            _ => return None,
        })
    }
}

/// One side of a position in an eligibility alert: the underlying amount
/// in the asset's own decimals, and its value in the pool oracle's units.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Holding {
    /// The reserve's asset address.
    pub asset: String,
    /// Underlying amount, in the asset's own decimals.
    pub amount: i128,
    /// Decimals of `amount`.
    pub decimals: u32,
    /// `price × amount`, in the oracle's decimals, when that asset has a
    /// price. Collateral rounds down and debt rounds up. `None` leaves the
    /// amount in the message and omits the oracle parenthetical — a missing
    /// price must not drop the holding.
    pub oracle_value: Option<i128>,
}

/// What a [`NotificationKind::PositionEligible`] message describes. The
/// pool address and the account travel on the [`Notification`] itself —
/// they are the dedup key — and [`crate::notifier::telegram::format_text`]
/// already prints them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EligiblePosition {
    /// Health factor in 7 decimals. Zero when the position is bad debt
    /// the contract would default without a priced health factor.
    pub health_factor: i128,
    /// Decimals of every [`Holding::oracle_value`].
    pub oracle_decimals: u32,
    /// Collateral, largest effective value first when the caller sorted it.
    pub collateral: Vec<Holding>,
    /// Debt, largest effective value first when the caller sorted it.
    pub debt: Vec<Holding>,
}

/// The body of a position-eligible alert. `market` is the pool's display
/// name when the pools file set one; the contract address is printed by
/// [`crate::notifier::telegram::format_text`] and stays the dedup key.
/// Oracle values are labelled `oracle` rather than a currency: the pool's
/// oracle names its own unit, and this crate does not assume it is USD.
#[must_use]
pub(crate) fn position_eligible_message(
    market: Option<&str>,
    account: &str,
    position: &EligiblePosition,
    passphrase: &str,
) -> String {
    let mut text = String::new();
    if let Some(market) = market {
        text.push_str("market: ");
        text.push_str(market);
        text.push('\n');
    }
    text.push_str("health factor: ");
    text.push_str(&render_scaled(position.health_factor, 7));
    text.push('\n');
    push_holdings(
        &mut text,
        "collateral",
        &position.collateral,
        position.oracle_decimals,
    );
    push_holdings(&mut text, "debt", &position.debt, position.oracle_decimals);
    if let Some(link) = expert_account_link(passphrase, account) {
        text.push_str(&link);
        text.push('\n');
    }
    text
}

/// The body of an approaching-liquidation alert. The same position text as
/// [`position_eligible_message`], under a line that names the band and the
/// warn threshold. Pool and account are printed by
/// [`crate::notifier::telegram::format_text`]; the market name, when the
/// pools file set one, is in the position text.
#[must_use]
pub(crate) fn position_approaching_message(
    market: Option<&str>,
    account: &str,
    position: &EligiblePosition,
    passphrase: &str,
    threshold: i128,
) -> String {
    let mut text = format!(
        "approaching liquidation: health factor at or below {}\n",
        render_scaled(threshold, 7)
    );
    text.push_str(&position_eligible_message(
        market, account, position, passphrase,
    ));
    text
}

fn push_holdings(text: &mut String, label: &str, holdings: &[Holding], oracle_decimals: u32) {
    text.push_str(label);
    text.push_str(":\n");
    if holdings.is_empty() {
        text.push_str("  none\n");
        return;
    }
    for holding in holdings {
        text.push_str("  ");
        text.push_str(&holding.asset);
        text.push(' ');
        text.push_str(&render_scaled(holding.amount, holding.decimals));
        if let Some(value) = holding.oracle_value {
            text.push_str(" (oracle ");
            text.push_str(&render_scaled(value, oracle_decimals));
            text.push(')');
        }
        text.push('\n');
    }
}

/// A stellar.expert link for the two public networks (contract page for `C…`
/// Soroban contract borrowers, account page for `G…` accounts). Any other
/// passphrase — the sandbox's standalone network included — gets none:
/// a public explorer has no page for that account.
fn expert_account_link(passphrase: &str, account: &str) -> Option<String> {
    let network = if passphrase == NetworkName::Mainnet.passphrase() {
        "public"
    } else if passphrase == NetworkName::Testnet.passphrase() {
        "testnet"
    } else {
        return None;
    };
    let kind = if account.starts_with('C') {
        "contract"
    } else {
        "account"
    };
    Some(format!(
        "https://stellar.expert/explorer/{network}/{kind}/{account}"
    ))
}

/// `value` at `decimals`, trailing zeros trimmed. A scale that does not
/// fit in `i128` is left as the raw integer rather than panicking.
pub(crate) fn render_scaled(value: i128, decimals: u32) -> String {
    let Some(scale) = 10_i128.checked_pow(decimals) else {
        return value.to_string();
    };
    if scale == 0 {
        return value.to_string();
    }
    let negative = value < 0;
    let value = value.unsigned_abs();
    let scale = u128::try_from(scale).unwrap_or(1);
    let whole = value / scale;
    let fraction = value % scale;
    let sign = if negative { "-" } else { "" };
    if fraction == 0 {
        return format!("{sign}{whole}");
    }
    let digits = format!("{fraction:0width$}", width = decimals as usize);
    let trimmed = digits.trim_end_matches('0');
    format!("{sign}{whole}.{trimmed}")
}

/// One notification to deliver, and the key [`Notifier`] deduplicates it
/// by: `(pool, account, kind)`, plus [`Self::cooldown_scope`] when a kind
/// has more than one independent cooldown.
#[derive(Debug, Clone)]
pub struct Notification {
    /// What happened. Part of the dedup key, so two different kinds about
    /// one account in one pool never suppress each other.
    pub kind: NotificationKind,
    /// How urgently to surface it. Not part of the dedup key: the same
    /// event is always sent at the same severity, and a channel that
    /// routes by severity would otherwise see one kind arrive by two
    /// routes.
    pub severity: Severity,
    /// The pool it happened in. Always set — every kind this bot sends is
    /// about one pool's chain state — and part of the dedup key, so one
    /// pool's repeating failure never silences another's.
    pub pool: String,
    /// The borrower this notification is about, when it is about one —
    /// or, for `ReserveUnpriced`, the asset. `PollerStalled`, `RpcFailing`
    /// and `EventGap` are pool-wide and carry `None`.
    pub account: Option<String>,
    /// Human-readable detail. Never a secret: every [`NotificationChannel`]
    /// this bot ever hands one to may log or forward it verbatim.
    pub message: String,
    /// Extra cooldown discriminator. `None` for every kind except
    /// [`NotificationKind::PositionApproaching`], where it is the crossed
    /// warning threshold rendered at 7 decimals (`1.04`). Part of the
    /// dedup key, so a looser tier does not suppress a later tighter
    /// one. A still-cooling tighter tier does suppress looser tiers for
    /// the same pool and account.
    pub cooldown_scope: Option<String>,
}

impl Notification {
    /// The label this notification is persisted and restored under,
    /// without the channel destination prefix. The stored
    /// `notification_cooldowns.kind` is `<destination>:` plus this
    /// label. Approaching alerts append [`Self::cooldown_scope`] so
    /// each warning tier is its own row.
    #[must_use]
    pub fn cooldown_label(&self) -> String {
        match self.cooldown_scope.as_deref() {
            Some(scope) if !scope.is_empty() => format!("{}:{scope}", self.kind.as_str()),
            _ => self.kind.as_str().to_string(),
        }
    }
}

/// The cooldown scope for an approaching alert at `threshold` (7 decimals).
#[must_use]
pub(crate) fn approaching_scope(threshold: i128) -> String {
    render_scaled(threshold, 7)
}

/// Parses a persisted kind label, with or without an approaching-tier
/// scope. A label this build does not emit is skipped rather than failing
/// the restore.
fn parse_cooldown_label(label: &str) -> Option<(NotificationKind, Option<String>)> {
    if let Some(scope) = label.strip_prefix("position_approaching:") {
        if scope.is_empty() || scope.contains(':') {
            return None;
        }
        return Some((
            NotificationKind::PositionApproaching,
            Some(scope.to_string()),
        ));
    }
    NotificationKind::from_label(label).map(|kind| (kind, None))
}

/// The 7-decimal threshold an approaching cooldown scope names, when the
/// scope is a spelling [`crate::config::Decimal7`] accepts.
fn approaching_scope_threshold(scope: &str) -> Option<i128> {
    scope
        .parse::<crate::config::Decimal7>()
        .ok()
        .map(crate::config::Decimal7::get)
}

/// Why a [`NotificationChannel`] failed to deliver a [`Notification`].
///
/// The text is logged verbatim by [`Notifier`], so a channel must keep
/// secrets out of it: a bot token in a URL an HTTP client put in its own
/// error message would end up in the operator's logs.
#[derive(Debug, thiserror::Error)]
pub enum NotifyError {
    #[error("{0}")]
    Channel(String),
}

/// Where a [`Notification`] is delivered.
///
/// `send` returns a boxed future rather than being declared `async fn` so
/// this trait stays object-safe: an `async fn` in a trait desugars to an
/// anonymous, unnameable `Future` type, which cannot appear behind `dyn`
/// without either `async_trait` or this same boxing done by hand.
pub trait NotificationChannel: Send + Sync {
    /// The channel's name, for logs and [`Notifier`]'s `Debug`.
    fn name(&self) -> &'static str;

    /// Stable, non-secret identifier for this delivery destination. Persisted
    /// cooldowns are scoped by this value so switching from log-only to
    /// Telegram (or changing chat ID) does not suppress alerts for the new
    /// destination.
    fn destination(&self) -> String {
        self.name().to_string()
    }

    /// Deliver one notification. A failure is this channel's alone to
    /// report: it never affects trading (spec §8), so the notifier only
    /// logs it, rolls back the dedup entry it optimistically inserted, and
    /// writes the notification through [`LogChannel`] instead.
    fn send<'a>(
        &'a self,
        notification: &'a Notification,
    ) -> Pin<Box<dyn Future<Output = Result<(), NotifyError>> + Send + 'a>>;
}

/// Logs every notification through `tracing` rather than delivering it
/// anywhere. The default channel, and [`Notifier`]'s fallback whatever its
/// configured channel is: a notification that was dropped or that the
/// channel refused is still written here, so nothing the bot decided to
/// say is lost just because the delivery path is down.
#[derive(Debug, Clone, Copy)]
pub struct LogChannel;

impl LogChannel {
    /// Writes `notification` to the log. This — and not any I/O — is the
    /// whole of [`LogChannel::send`], which is what lets [`Notifier`] call
    /// it from a synchronous path as well as from a delivery task.
    fn emit(notification: &Notification) {
        if notification.severity == Severity::High {
            tracing::warn!(
                kind = notification.kind.as_str(),
                severity = ?notification.severity,
                pool = %notification.pool,
                account = notification.account.as_deref(),
                "{}",
                notification.message
            );
        } else {
            tracing::info!(
                kind = notification.kind.as_str(),
                severity = ?notification.severity,
                pool = %notification.pool,
                account = notification.account.as_deref(),
                "{}",
                notification.message
            );
        }
    }
}

impl NotificationChannel for LogChannel {
    fn name(&self) -> &'static str {
        "log"
    }

    fn send<'a>(
        &'a self,
        notification: &'a Notification,
    ) -> Pin<Box<dyn Future<Output = Result<(), NotifyError>> + Send + 'a>> {
        Box::pin(async move {
            Self::emit(notification);
            Ok(())
        })
    }
}

/// What [`Notifier::notify`] did with a notification. Never whether it
/// arrived: `notify` answers before the channel does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    /// Handed to a delivery task holding one of [`NOTIFY_IN_FLIGHT`]
    /// permits. Whether the channel accepted it is not known yet, and is
    /// never reported back: a failure is logged, written through
    /// [`LogChannel`] and rolled back out of the dedup map by that task.
    Queued,
    /// Suppressed: the same `(pool, account, kind)` was sent within the
    /// cooldown.
    Deduplicated,
    /// Never handed to the channel: [`NOTIFY_IN_FLIGHT`] deliveries were
    /// already in flight. Logged, written through [`LogChannel`], and the
    /// dedup entry this call inserted was rolled back so the next attempt
    /// is not suppressed by a send that never happened.
    Dropped,
}

/// The key [`Notifier`] deduplicates by, and when it was last sent.
/// The fourth field is [`Notification::cooldown_scope`].
type Recent = BTreeMap<(String, Option<String>, NotificationKind, Option<String>), Instant>;

/// Whether a scoped approaching alert is held by a still-cooling tighter
/// tier, or by a restored unscoped `position_approaching` row, for the
/// same pool and account.
fn approaching_held_by_tighter(
    recent: &Recent,
    notification: &Notification,
    now: Instant,
    cooldown: Duration,
) -> bool {
    if notification.kind != NotificationKind::PositionApproaching {
        return false;
    }
    let Some(scope) = notification.cooldown_scope.as_deref() else {
        return false;
    };
    let Some(threshold) = approaching_scope_threshold(scope) else {
        return false;
    };
    let cooling = |at: &Instant| now.saturating_duration_since(*at) < cooldown;
    // `Recent` is ordered by `(pool, account, kind, scope)`, so this
    // range is only this account's approaching entries. Scanning the
    // whole map would make a burst of alerts quadratic in the number of
    // cooling keys.
    let start = (
        notification.pool.clone(),
        notification.account.clone(),
        NotificationKind::PositionApproaching,
        None,
    );
    recent
        .range(start..)
        .take_while(|((pool, account, kind, _), _)| {
            pool == &notification.pool
                && account == &notification.account
                && *kind == NotificationKind::PositionApproaching
        })
        .any(|((_, _, _, other), at)| {
            if !cooling(at) {
                return false;
            }
            match other.as_deref() {
                None => true,
                Some(other) => {
                    approaching_scope_threshold(other).is_some_and(|held| held < threshold)
                }
            }
        })
}

/// Locks `recent`. A poisoned lock is recovered rather than propagated, the
/// same call [`crate::inventory`]'s `lock` makes: this map holds no
/// invariant a panic mid-update could break that the next read does not
/// repair, and a notifier that stops for good over one is worse than one
/// that occasionally re-sends too early.
fn lock(recent: &Mutex<Recent>) -> MutexGuard<'_, Recent> {
    recent.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Everything a delivery task needs, which is everything the [`Notifier`]
/// has: the task outlives the call that spawned it, so this is shared
/// behind an `Arc` rather than borrowed.
struct Inner {
    channel: Box<dyn NotificationChannel>,
    /// Written through when the configured channel refuses a notification
    /// inside a delivery task. Held rather than constructed on the spot so
    /// that "there is always a fallback" is a property of the type and not
    /// of a call site remembering.
    ///
    /// It is not the only fallback *site*: the no-permit path in
    /// [`Notifier::notify_at`] is synchronous and never reaches a task, so
    /// it calls [`LogChannel::emit`] — the whole of this channel's `send`
    /// — directly rather than awaiting this field. Both paths therefore
    /// write the same line; this field is the one the task uses.
    fallback: LogChannel,
    cooldown: Duration,
    recent: Mutex<Recent>,
    permits: Arc<Semaphore>,
    metrics: Option<Arc<Metrics>>,
    /// Where a successful delivery is recorded so a later process honours
    /// the same cooldown. `None` until [`Notifier::with_cooldown_store`].
    cooldowns: Option<Store>,
    /// Deliveries rejected by the configured channel. Read by one-shot runs
    /// after [`Notifier::drain`] so a failed send does not exit `0`.
    failed_deliveries: AtomicU64,
    /// Cooldown persistence writes that failed after delivery succeeded.
    /// Read by one-shot runs separately from channel delivery failures.
    failed_cooldown_writes: AtomicU64,
    /// Deliveries dropped because every in-flight permit was occupied.
    dropped_deliveries: AtomicU64,
}

impl Inner {
    /// Counts one outcome, if this run records metrics at all.
    fn record(&self, kind: NotificationKind, delivery: DeliveryLabel) {
        if let Some(metrics) = &self.metrics {
            metrics.notification(kind, delivery);
        }
    }

    /// Removes `key`'s dedup entry, but only if it still holds the `now`
    /// the call being rolled back inserted: a concurrent call that has
    /// since sent its own notification for the same key must not be undone
    /// by this one's rollback.
    fn roll_back(
        &self,
        key: &(String, Option<String>, NotificationKind, Option<String>),
        now: Instant,
    ) {
        let mut recent = lock(&self.recent);
        if recent.get(key) == Some(&now) {
            recent.remove(key);
        }
    }
}

/// Deduplicates by `(pool, account, kind)` with a cooldown (spec §7),
/// hands what survives to a delivery task holding one of
/// [`NOTIFY_IN_FLIGHT`] permits, and never makes a caller wait for a
/// channel (spec §8).
///
/// Must be used from inside a tokio runtime: [`Notifier::notify`] spawns.
///
/// Not `Clone`: every caller is meant to share one instance behind an
/// `Arc`, since the dedup state and the in-flight count mean nothing split
/// across copies.
pub struct Notifier {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for Notifier {
    /// Prints the channel's name, the cooldown and what is in flight:
    /// `recent` is internal bookkeeping, not something a caller should
    /// come to depend on seeing in a log line.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Notifier")
            .field("channel", &self.inner.channel.name())
            .field("cooldown", &self.inner.cooldown)
            .field("in_flight", &self.in_flight())
            .finish_non_exhaustive()
    }
}

impl Notifier {
    #[must_use]
    pub fn new(channel: Box<dyn NotificationChannel>, cooldown: Duration) -> Self {
        Self {
            inner: Arc::new(Inner {
                channel,
                fallback: LogChannel,
                cooldown,
                recent: Mutex::new(BTreeMap::new()),
                permits: Arc::new(Semaphore::new(NOTIFY_IN_FLIGHT)),
                metrics: None,
                cooldowns: None,
                failed_deliveries: AtomicU64::new(0),
                failed_cooldown_writes: AtomicU64::new(0),
                dropped_deliveries: AtomicU64::new(0),
            }),
        }
    }

    /// Records a successful delivery in `store`, and is what
    /// [`Notifier::restore_cooldowns`] reads back. A builder step, like
    /// [`Notifier::with_metrics`]: it must be called before any
    /// [`Notifier::notify`], because a delivery task holds an `Arc` to the
    /// same state.
    #[must_use]
    pub fn with_cooldown_store(mut self, store: Store) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.cooldowns = Some(store);
        } else {
            tracing::error!(
                "with_cooldown_store after a notification was already spawned; cooldowns are not \
                 persisted"
            );
        }
        self
    }

    /// Loads cooldown rows newer than this notifier's cooldown into the
    /// in-memory dedup map, scoped to this channel's destination, so a
    /// process that just started suppresses a notification already delivered
    /// to the same destination without silencing a newly configured one.
    ///
    /// # Errors
    ///
    /// A store read failure. The caller treats that as fatal: alerting
    /// without knowing what was already sent would repeat every position.
    pub async fn restore_cooldowns(&self, store: &Store) -> Result<(), StoreError> {
        let rows = store.notification_cooldowns().await?;
        let prefix = format!("{}:", self.inner.channel.destination());
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        let instant_now = Instant::now();
        let mut recent = lock(&self.inner.recent);
        for NotificationCooldown {
            pool,
            account,
            kind,
            sent_at,
        } in rows
        {
            let Some(label) = kind.strip_prefix(&prefix) else {
                continue;
            };
            let Some((kind, scope)) = parse_cooldown_label(label) else {
                continue;
            };
            let sent = u64::try_from(sent_at).unwrap_or(0);
            let age = now_unix.saturating_sub(Duration::from_secs(sent));
            if age >= self.inner.cooldown {
                continue;
            }
            // `Instant` cannot represent a time before the monotonic clock
            // started. Falling back to `instant_now` keeps the row inside
            // the cooldown — a repeat is suppressed, which is the safe
            // direction — rather than alerting again.
            let at = instant_now.checked_sub(age).unwrap_or(instant_now);
            let account = if account.is_empty() {
                None
            } else {
                Some(account)
            };
            recent.insert((pool, account, kind, scope), at);
        }
        Ok(())
    }

    /// A [`Notifier`] over [`LogChannel`], with no [`Metrics`] recorder
    /// installed. What a test builds when it needs a working `Notifier`
    /// but is not asserting on delivery or its metrics; production never
    /// calls this — `crate::service::build_notifier` always goes through
    /// [`Notifier::new`] directly, choosing [`LogChannel`] itself when no
    /// Telegram credentials are configured, so it can install a recorder
    /// on the result the way this constructor does not.
    #[must_use]
    pub fn log_only(cooldown: Duration) -> Self {
        Self::new(Box::new(LogChannel), cooldown)
    }

    /// Counts every notification's outcome on `metrics`.
    ///
    /// A builder step, and only that: it must be called on a freshly built
    /// [`Notifier`], before any [`Notifier::notify`], because a delivery
    /// task holds an `Arc` to the same state. A call after one has been
    /// spawned cannot install anything and says so rather than counting
    /// half a run.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<Metrics>) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.metrics = Some(metrics);
        } else {
            tracing::error!(
                "with_metrics after a notification was already spawned; notifications are not \
                 counted"
            );
        }
        self
    }

    /// [`Notifier::notify_at`] at [`Instant::now`].
    pub fn notify(&self, notification: Notification) -> Delivery {
        self.notify_at(notification, Instant::now())
    }

    /// Hands `notification` to a delivery task unless the same
    /// `(pool, account, kind)` — and, for an approaching alert, the same
    /// warning threshold — was sent within `cooldown` of `now`, or
    /// [`NOTIFY_IN_FLIGHT`] deliveries are already in flight. A restored
    /// cooldown written by a build that stored unscoped
    /// `position_approaching` still suppresses a scoped approaching alert
    /// for that account until it expires.
    ///
    /// Returns as soon as the task is spawned: the channel is never
    /// awaited here, so nothing a caller does is ever held up by a
    /// delivery (spec §8). The dedup entry is inserted *before* the send
    /// and the lock is dropped before the spawn, so no lock is ever held
    /// across an await; a send that never happens — dropped here, or
    /// refused by the channel in the task — removes it again.
    ///
    /// # Panics
    ///
    /// If it is called outside a tokio runtime, since it spawns. Every
    /// caller in this crate is a task of [`crate::service`]'s.
    pub fn notify_at(&self, notification: Notification, now: Instant) -> Delivery {
        let key = (
            notification.pool.clone(),
            notification.account.clone(),
            notification.kind,
            notification.cooldown_scope.clone(),
        );
        if self.hold_cooldown(&key, &notification, now) {
            self.inner
                .record(notification.kind, DeliveryLabel::Deduplicated);
            return Delivery::Deduplicated;
        }

        let Ok(permit) = Arc::clone(&self.inner.permits).try_acquire_owned() else {
            self.inner.roll_back(&key, now);
            tracing::warn!(
                channel = self.inner.channel.name(),
                in_flight = NOTIFY_IN_FLIGHT,
                kind = notification.kind.as_str(),
                pool = %notification.pool,
                account = notification.account.as_deref(),
                "notification dropped: too many in flight"
            );
            // The operator still sees what the bot decided to say, even
            // though the channel never will: `Inner::fallback` writes it.
            // Called as an associated function because emitting is the
            // whole of that channel's `send` and this path is not async.
            LogChannel::emit(&notification);
            self.inner
                .dropped_deliveries
                .fetch_add(1, Ordering::Release);
            self.inner.record(notification.kind, DeliveryLabel::Dropped);
            return Delivery::Dropped;
        };

        let inner = Arc::clone(&self.inner);
        // Read before the notification is moved into the task.
        let kind = notification.kind;
        tokio::spawn(async move {
            // Held for the whole send and released by this drop, which is
            // what `drain` waits on.
            let _permit = permit;
            if let Err(error) = inner.channel.send(&notification).await {
                inner.roll_back(&key, now);
                inner.failed_deliveries.fetch_add(1, Ordering::Release);
                tracing::warn!(
                    channel = inner.channel.name(),
                    // The error's own text, which a channel must keep free
                    // of credentials: this line is the operator's log.
                    %error,
                    kind = notification.kind.as_str(),
                    pool = %notification.pool,
                    account = notification.account.as_deref(),
                    "notification delivery failed"
                );
                // The operator still sees it. Ignored rather than
                // handled: `LogChannel` writes a tracing event and
                // nothing else, so it has no failure to report.
                let _ = inner.fallback.send(&notification).await;
                inner.record(notification.kind, DeliveryLabel::Failed);
            } else if let Some(store) = &inner.cooldowns {
                let account = notification.account.clone().unwrap_or_default();
                let scoped_kind = format!(
                    "{}:{}",
                    inner.channel.destination(),
                    notification.cooldown_label()
                );
                let sent_at = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                let sent_at = i64::try_from(sent_at).unwrap_or(i64::MAX);
                let mut saved = Ok(());
                for attempt in 0..2 {
                    saved = store
                        .remember_notification(&notification.pool, &account, &scoped_kind, sent_at)
                        .await;
                    if saved.is_ok() {
                        break;
                    }
                    if attempt == 0 {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
                if let Err(error) = saved {
                    inner.failed_cooldown_writes.fetch_add(1, Ordering::Release);
                    tracing::warn!(
                        %error,
                        kind = notification.kind.as_str(),
                        pool = %notification.pool,
                        "could not persist the notification cooldown"
                    );
                }
            }
        });
        self.inner.record(kind, DeliveryLabel::Queued);
        Delivery::Queued
    }

    /// Whether `notification` is still inside its cooldown. A miss inserts
    /// `key` at `now` so a later send of the same key is suppressed. A
    /// restored unscoped `position_approaching` row also holds a scoped
    /// approaching alert for the same account. A tighter approaching tier
    /// that is still cooling holds every looser tier for that account, so
    /// a recovery bounce does not raise a warning the drop already passed.
    fn hold_cooldown(
        &self,
        key: &(String, Option<String>, NotificationKind, Option<String>),
        notification: &Notification,
        now: Instant,
    ) -> bool {
        let mut recent = lock(&self.inner.recent);
        let cooling = |entry: Option<&Instant>| {
            entry.is_some_and(|&last| now.saturating_duration_since(last) < self.inner.cooldown)
        };
        let suppressed = cooling(recent.get(key))
            || approaching_held_by_tighter(&recent, notification, now, self.inner.cooldown);
        if suppressed {
            true
        } else {
            recent.insert(key.clone(), now);
            false
        }
    }

    /// How many deliveries this notifier's channel rejected since startup.
    #[must_use]
    pub fn failed_deliveries(&self) -> u64 {
        self.inner.failed_deliveries.load(Ordering::Acquire)
    }

    /// How many cooldown persistence writes failed after delivery succeeded.
    #[must_use]
    pub fn failed_cooldown_writes(&self) -> u64 {
        self.inner.failed_cooldown_writes.load(Ordering::Acquire)
    }

    /// How many deliveries were dropped because every in-flight permit was occupied.
    #[must_use]
    pub fn dropped_deliveries(&self) -> u64 {
        self.inner.dropped_deliveries.load(Ordering::Acquire)
    }

    /// How many deliveries are in flight: spawned and not yet finished.
    #[must_use]
    pub fn in_flight(&self) -> usize {
        NOTIFY_IN_FLIGHT.saturating_sub(self.inner.permits.available_permits())
    }

    /// Waits up to `budget` for every in-flight delivery to finish, and
    /// answers whether they all did. What an exit path calls, with
    /// [`DRAIN_BUDGET`], so a notification the bot decided to send on its
    /// way out has a bounded chance to leave before the process does.
    ///
    /// Acquires every permit and releases them again: draining is a wait,
    /// not a close, so the notifier still works afterwards. A
    /// notification raised *during* a drain does not wait for it either —
    /// it finds no permit, because this holds each one as it is released,
    /// and is `Dropped` to the log, which is what a shutdown owes it: the
    /// operator sees the line, and nothing on the way out is delayed by a
    /// channel that may never answer.
    pub async fn drain(&self, budget: Duration) -> bool {
        // `NOTIFY_IN_FLIGHT` is 10; the saturating fallback is unreachable
        // and asks for more permits than exist rather than panicking.
        let all = u32::try_from(NOTIFY_IN_FLIGHT).unwrap_or(u32::MAX);
        // A closed semaphore cannot happen — nothing closes this one — and
        // is treated as a timeout rather than a panic if it ever does.
        if let Ok(Ok(permits)) =
            tokio::time::timeout(budget, self.inner.permits.acquire_many(all)).await
        {
            drop(permits);
            tracing::debug!("notifications drained");
            true
        } else {
            tracing::warn!(in_flight = self.in_flight(), "notification drain timed out");
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::harness::RecordingChannel;
    use crate::metrics::Metrics;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// A channel that holds every send until the test releases it, which is
    /// how a test holds permits open and watches what the notifier does
    /// with the notification that finds none left.
    struct Gated {
        sent: Mutex<Vec<Notification>>,
        gate: Arc<tokio::sync::Notify>,
        released: AtomicBool,
    }

    impl Gated {
        fn new() -> Self {
            Self {
                sent: Mutex::new(Vec::new()),
                gate: Arc::new(tokio::sync::Notify::new()),
                released: AtomicBool::new(false),
            }
        }

        /// Lets every held send finish, and every later one through
        /// immediately.
        fn release(&self) {
            self.released.store(true, Ordering::SeqCst);
            self.gate.notify_waiters();
        }

        fn sent_count(&self) -> usize {
            self.sent
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len()
        }
    }

    impl NotificationChannel for Arc<Gated> {
        fn name(&self) -> &'static str {
            "gated"
        }

        fn send<'a>(
            &'a self,
            notification: &'a Notification,
        ) -> Pin<Box<dyn Future<Output = Result<(), NotifyError>> + Send + 'a>> {
            Box::pin(async move {
                loop {
                    // Registered *before* the flag is re-read, so a release
                    // that lands between the two is never missed and this
                    // send cannot hang a test.
                    let notified = self.gate.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if self.released.load(Ordering::SeqCst) {
                        break;
                    }
                    notified.await;
                }
                self.sent
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(notification.clone());
                Ok(())
            })
        }
    }

    fn cooldown() -> Duration {
        Duration::from_hours(1)
    }

    fn notification(kind: NotificationKind, pool: &str, account: Option<&str>) -> Notification {
        Notification {
            kind,
            severity: Severity::Medium,
            pool: pool.to_string(),
            account: account.map(str::to_string),
            message: "test notification".to_string(),
            cooldown_scope: None,
        }
    }

    #[tokio::test]
    async fn the_first_of_a_kind_is_sent_and_the_next_within_the_cooldown_is_not() {
        let recording = Arc::new(RecordingChannel::new(false));
        let notifier = Notifier::new(Box::new(Arc::clone(&recording)), cooldown());
        let note = notification(NotificationKind::AuctionCreated, "pool-a", Some("acct-1"));

        assert_eq!(notifier.notify(note.clone()), Delivery::Queued);
        assert_eq!(notifier.notify(note), Delivery::Deduplicated);
        assert!(notifier.drain(Duration::from_secs(5)).await);
        assert_eq!(
            recording.sent_count(),
            1,
            "only the first send was recorded"
        );
    }

    #[tokio::test]
    async fn a_different_pool_account_or_kind_is_its_own_key() {
        let recording = Arc::new(RecordingChannel::new(false));
        let notifier = Notifier::new(Box::new(Arc::clone(&recording)), cooldown());
        let base = notification(NotificationKind::AuctionCreated, "pool-a", Some("acct-1"));

        assert_eq!(notifier.notify(base.clone()), Delivery::Queued);
        assert_eq!(
            notifier.notify(Notification {
                pool: "pool-b".to_string(),
                ..base.clone()
            }),
            Delivery::Queued,
            "a different pool is its own key"
        );
        assert_eq!(
            notifier.notify(Notification {
                account: Some("acct-2".to_string()),
                ..base.clone()
            }),
            Delivery::Queued,
            "a different account is its own key"
        );
        assert_eq!(
            notifier.notify(Notification {
                kind: NotificationKind::BadDebtReported,
                ..base
            }),
            Delivery::Queued,
            "a different kind is its own key"
        );
        assert!(notifier.drain(Duration::from_secs(5)).await);
        assert_eq!(recording.sent_count(), 4);
    }

    #[tokio::test]
    async fn the_cooldown_expires() {
        let recording = Arc::new(RecordingChannel::new(false));
        let notifier = Notifier::new(Box::new(Arc::clone(&recording)), cooldown());
        let note = notification(NotificationKind::PollerStalled, "pool-a", None);
        let now = Instant::now();

        assert_eq!(notifier.notify_at(note.clone(), now), Delivery::Queued);
        assert_eq!(
            notifier.notify_at(note, now + cooldown() + Duration::from_secs(1)),
            Delivery::Queued,
            "the cooldown has fully elapsed"
        );
        assert!(notifier.drain(Duration::from_secs(5)).await);
        assert_eq!(recording.sent_count(), 2);
    }

    #[tokio::test]
    async fn the_eleventh_in_flight_notification_is_dropped_and_its_dedup_entry_rolled_back() {
        let gated = Arc::new(Gated::new());
        let notifier = Notifier::new(Box::new(Arc::clone(&gated)), cooldown());

        for i in 0..NOTIFY_IN_FLIGHT {
            assert_eq!(
                notifier.notify(notification(
                    NotificationKind::AuctionCreated,
                    "pool",
                    Some(&format!("acct-{i}"))
                )),
                Delivery::Queued
            );
        }
        tokio::task::yield_now().await;
        assert_eq!(notifier.in_flight(), NOTIFY_IN_FLIGHT);

        let extra = notification(NotificationKind::AuctionCreated, "pool", Some("acct-extra"));
        assert_eq!(notifier.notify(extra.clone()), Delivery::Dropped);

        gated.release();
        assert!(
            notifier.drain(Duration::from_secs(5)).await,
            "drain finishes once the gate opens"
        );
        assert_eq!(notifier.in_flight(), 0, "every permit is back");
        assert_eq!(
            notifier.notify(extra),
            Delivery::Queued,
            "a dropped notification did not start a cooldown"
        );
        assert!(notifier.drain(Duration::from_secs(5)).await);
        assert_eq!(gated.sent_count(), NOTIFY_IN_FLIGHT + 1);
    }

    #[tokio::test]
    async fn drain_times_out_on_a_stuck_channel_and_reports_it() {
        let gated = Arc::new(Gated::new());
        let notifier = Notifier::new(Box::new(Arc::clone(&gated)), cooldown());

        assert_eq!(
            notifier.notify(notification(NotificationKind::EventGap, "pool", None)),
            Delivery::Queued
        );
        assert!(
            !notifier.drain(Duration::from_millis(50)).await,
            "a send the channel is still holding is not drained"
        );
        gated.release();
        assert!(notifier.drain(Duration::from_secs(5)).await);
    }

    #[tokio::test]
    async fn a_failed_send_rolls_back_the_cooldown_and_counts_as_failed() {
        let recording = Arc::new(RecordingChannel::new(true));
        let metrics = Arc::new(Metrics::new());
        let notifier = Notifier::new(Box::new(Arc::clone(&recording)), cooldown())
            .with_metrics(Arc::clone(&metrics));
        let note = notification(NotificationKind::RpcFailing, "pool-a", None);

        assert_eq!(notifier.notify(note.clone()), Delivery::Queued);
        assert!(notifier.drain(Duration::from_secs(5)).await);
        recording.fail.store(false, Ordering::SeqCst);
        assert_eq!(
            notifier.notify(note),
            Delivery::Queued,
            "the failure did not start a cooldown"
        );
        assert!(notifier.drain(Duration::from_secs(5)).await);
        assert_eq!(
            recording.sent_count(),
            1,
            "only the successful attempt was recorded"
        );

        let text = metrics.render();
        assert!(
            text.contains("notifications_total{kind=\"rpc_failing\",delivery=\"queued\"} 2"),
            "both attempts were queued: {text}"
        );
        assert!(
            text.contains("notifications_total{kind=\"rpc_failing\",delivery=\"failed\"} 1"),
            "the failure is counted from inside the task: {text}"
        );
    }

    #[tokio::test]
    async fn a_dropped_notification_is_counted_and_a_deduplicated_one_too() {
        let gated = Arc::new(Gated::new());
        let metrics = Arc::new(Metrics::new());
        let notifier = Notifier::new(Box::new(Arc::clone(&gated)), cooldown())
            .with_metrics(Arc::clone(&metrics));
        let note = notification(NotificationKind::UnfundedFill, "pool-a", Some("acct-1"));

        assert_eq!(notifier.notify(note.clone()), Delivery::Queued);
        assert_eq!(notifier.notify(note), Delivery::Deduplicated);
        for i in 1..NOTIFY_IN_FLIGHT {
            assert_eq!(
                notifier.notify(notification(
                    NotificationKind::UnfundedFill,
                    "pool-a",
                    Some(&format!("filler-{i}"))
                )),
                Delivery::Queued
            );
        }
        tokio::task::yield_now().await;
        assert_eq!(
            notifier.notify(notification(
                NotificationKind::UnfundedFill,
                "pool-a",
                Some("acct-last")
            )),
            Delivery::Dropped
        );

        let text = metrics.render();
        assert!(
            text.contains("notifications_total{kind=\"unfunded_fill\",delivery=\"queued\"} 10"),
            "{text}"
        );
        assert!(
            text.contains(
                "notifications_total{kind=\"unfunded_fill\",delivery=\"deduplicated\"} 1"
            ),
            "{text}"
        );
        assert!(
            text.contains("notifications_total{kind=\"unfunded_fill\",delivery=\"dropped\"} 1"),
            "{text}"
        );

        gated.release();
        assert!(notifier.drain(Duration::from_secs(5)).await);
    }

    #[test]
    fn the_log_channel_names_the_kind() {
        assert_eq!(LogChannel.name(), "log");
        assert_eq!(
            NotificationKind::UnwindLeftovers.as_str(),
            "unwind_leftovers"
        );
        assert_eq!(
            NotificationKind::PositionEligible.as_str(),
            "position_eligible"
        );
        assert_eq!(
            NotificationKind::PositionApproaching.as_str(),
            "position_approaching"
        );
    }

    fn sample_position() -> EligiblePosition {
        EligiblePosition {
            health_factor: 9_980_000,
            oracle_decimals: 7,
            collateral: vec![Holding {
                asset: "CXLM".to_string(),
                amount: 1_500_000_000,
                decimals: 7,
                oracle_value: Some(15_000_000_000),
            }],
            debt: vec![Holding {
                asset: "CUSDC".to_string(),
                amount: 1_200_000_000,
                decimals: 7,
                oracle_value: Some(12_000_000_000),
            }],
        }
    }

    #[test]
    fn a_position_eligible_message_names_the_position_and_links_public_networks() {
        let position = sample_position();
        let account = "GACCOUNT";
        let mainnet = position_eligible_message(
            Some("USPC/USDC"),
            account,
            &position,
            NetworkName::Mainnet.passphrase(),
        );
        assert!(mainnet.contains("market: USPC/USDC"), "{mainnet}");
        assert!(mainnet.contains("health factor: 0.998"), "{mainnet}");
        assert!(
            mainnet.contains("collateral:\n  CXLM 150 (oracle 1500)"),
            "{mainnet}"
        );
        assert!(
            mainnet.contains("debt:\n  CUSDC 120 (oracle 1200)"),
            "{mainnet}"
        );
        assert!(
            mainnet.contains(&format!(
                "https://stellar.expert/explorer/public/account/{account}"
            )),
            "{mainnet}"
        );

        let unnamed =
            position_eligible_message(None, account, &position, NetworkName::Testnet.passphrase());
        assert!(!unnamed.contains("market:"), "{unnamed}");
        assert!(
            unnamed.contains("https://stellar.expert/explorer/testnet/account/"),
            "{unnamed}"
        );

        let contract = position_eligible_message(
            None,
            "CCONTRACTBORROWER",
            &position,
            NetworkName::Mainnet.passphrase(),
        );
        assert!(
            contract.contains("https://stellar.expert/explorer/public/contract/CCONTRACTBORROWER"),
            "{contract}"
        );

        let sandbox = position_eligible_message(
            None,
            account,
            &position,
            "Standalone Network ; February 2017",
        );
        assert!(
            !sandbox.contains("stellar.expert"),
            "a standalone network has no public explorer page: {sandbox}"
        );

        let notification = Notification {
            kind: NotificationKind::PositionEligible,
            severity: Severity::High,
            pool: "CPOOL".to_string(),
            account: Some(account.to_string()),
            message: mainnet,
            cooldown_scope: None,
        };
        let text = telegram::format_text(&notification);
        assert!(text.starts_with("[HIGH] position_eligible\n"), "{text}");
        assert!(text.contains("pool: CPOOL\n"), "{text}");
        assert!(text.contains(&format!("account: {account}\n")), "{text}");
        assert!(text.contains("health factor: 0.998"), "{text}");

        let unpriced = EligiblePosition {
            health_factor: 0,
            oracle_decimals: 7,
            collateral: Vec::new(),
            debt: vec![Holding {
                asset: "CUSDC".to_string(),
                amount: 5_000_000,
                decimals: 7,
                oracle_value: None,
            }],
        };
        let bare = position_eligible_message(None, account, &unpriced, "standalone network");
        assert!(bare.contains("collateral:\n  none\n"), "{bare}");
        assert!(bare.contains("debt:\n  CUSDC 0.5\n"), "{bare}");
        assert!(
            !bare.contains("oracle"),
            "a missing price keeps the amount and drops the value: {bare}"
        );
    }

    /// Two positions found in one pass are two notifications: this notifier
    /// sends one message per call and dedupes by `(pool, account, kind)`.
    /// A repeat inside the cooldown is the existing dedup, not a second one.
    #[tokio::test]
    async fn position_eligible_alerts_dedupe_per_account() {
        let recording = Arc::new(RecordingChannel::new(false));
        let notifier = Notifier::new(Box::new(Arc::clone(&recording)), Duration::from_hours(24));
        let note = |account: &str| Notification {
            kind: NotificationKind::PositionEligible,
            severity: Severity::High,
            pool: "CPOOL".to_string(),
            account: Some(account.to_string()),
            message: account.to_string(),
            cooldown_scope: None,
        };
        assert_eq!(notifier.notify(note("a")), Delivery::Queued);
        assert_eq!(notifier.notify(note("b")), Delivery::Queued);
        assert_eq!(notifier.notify(note("a")), Delivery::Deduplicated);
        assert!(notifier.drain(Duration::from_secs(2)).await);
        let sent = recording.sent();
        assert_eq!(sent.len(), 2, "{sent:?}");
        assert_eq!(sent[0].account.as_deref(), Some("a"));
        assert_eq!(sent[1].account.as_deref(), Some("b"));
    }

    /// The approaching alert is its own kind, so its cooldown does not
    /// suppress the liquidatable alert for the same account, and the
    /// reverse is also true.
    #[tokio::test]
    async fn approaching_and_eligible_alerts_do_not_share_a_cooldown() {
        let recording = Arc::new(RecordingChannel::new(false));
        let notifier = Notifier::new(Box::new(Arc::clone(&recording)), Duration::from_hours(24));
        let note = |kind| Notification {
            kind,
            severity: Severity::High,
            pool: "CPOOL".to_string(),
            account: Some("acct".to_string()),
            message: "m".to_string(),
            cooldown_scope: None,
        };
        assert_eq!(
            notifier.notify(note(NotificationKind::PositionApproaching)),
            Delivery::Queued
        );
        assert_eq!(
            notifier.notify(note(NotificationKind::PositionEligible)),
            Delivery::Queued,
            "crossing into liquidatable still alerts"
        );
        assert_eq!(
            notifier.notify(note(NotificationKind::PositionApproaching)),
            Delivery::Deduplicated
        );
        assert_eq!(
            notifier.notify(note(NotificationKind::PositionEligible)),
            Delivery::Deduplicated
        );
        assert!(notifier.drain(Duration::from_secs(2)).await);
        let sent = recording.sent();
        assert_eq!(sent.len(), 2, "{sent:?}");
        assert_eq!(sent[0].kind, NotificationKind::PositionApproaching);
        assert_eq!(sent[1].kind, NotificationKind::PositionEligible);
    }

    #[test]
    fn an_approaching_message_names_the_band_the_threshold_and_the_position() {
        let position = sample_position();
        let account = "GACCOUNT";
        let body = position_approaching_message(
            Some("USPC/USDC"),
            account,
            &position,
            NetworkName::Mainnet.passphrase(),
            10_100_000,
        );
        assert!(body.contains("approaching liquidation"), "{body}");
        assert!(body.contains("health factor at or below 1.01"), "{body}");
        assert!(body.contains("market: USPC/USDC"), "{body}");
        assert!(body.contains("health factor: 0.998"), "{body}");
        let text = telegram::format_text(&Notification {
            kind: NotificationKind::PositionApproaching,
            severity: Severity::Medium,
            pool: "CPOOL".to_string(),
            account: Some(account.to_string()),
            message: body,
            cooldown_scope: None,
        });
        assert!(text.contains("position_approaching"), "{text}");
        assert!(text.contains("pool: CPOOL"), "{text}");
        assert!(text.contains(&format!("account: {account}")), "{text}");
        assert!(text.contains("approaching liquidation"), "{text}");
        assert!(text.contains("1.01"), "{text}");
    }

    /// A cooldown written by one process suppresses that kind in the next
    /// for the same destination, leaves the other kind free to send, and
    /// does not suppress a different delivery destination.
    #[sqlx::test(migrations = "./migrations")]
    async fn a_persisted_cooldown_holds_across_notifiers(db: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        let recording = Arc::new(RecordingChannel::new(false));
        let notifier = Notifier::new(Box::new(Arc::clone(&recording)), Duration::from_hours(24))
            .with_cooldown_store(store.clone());
        let note = |kind| Notification {
            kind,
            severity: Severity::Medium,
            pool: "CPOOL".to_string(),
            account: Some("acct".to_string()),
            message: "m".to_string(),
            cooldown_scope: None,
        };
        assert_eq!(
            notifier.notify(note(NotificationKind::PositionApproaching)),
            Delivery::Queued
        );
        assert!(notifier.drain(Duration::from_secs(2)).await);

        let same_dest = Notifier::new(
            Box::new(Arc::new(RecordingChannel::new(false))),
            Duration::from_hours(24),
        );
        same_dest.restore_cooldowns(&store).await.expect("restore");
        assert_eq!(
            same_dest.notify(note(NotificationKind::PositionApproaching)),
            Delivery::Deduplicated,
            "the previous run's approaching alert is still inside the cooldown"
        );
        assert_eq!(
            same_dest.notify(note(NotificationKind::PositionEligible)),
            Delivery::Queued,
            "the liquidatable kind has its own cooldown"
        );
        assert!(same_dest.drain(Duration::from_secs(2)).await);

        let other_dest = Notifier::new(Box::new(LogChannel), Duration::from_hours(24));
        other_dest.restore_cooldowns(&store).await.expect("restore");
        assert_eq!(
            other_dest.notify(note(NotificationKind::PositionApproaching)),
            Delivery::Queued,
            "a cooldown for one destination must not silence a different destination"
        );
        assert!(other_dest.drain(Duration::from_secs(2)).await);
        Ok(())
    }

    /// Each warning tier is its own cooldown key, in memory and in the
    /// persisted `kind` text, and none of them suppresses
    /// `position_eligible`. A restored unscoped `position_approaching`
    /// row from an older build still holds a scoped approaching alert.
    #[sqlx::test(migrations = "./migrations")]
    async fn approaching_tiers_keep_independent_persisted_cooldowns(
        db: sqlx::PgPool,
    ) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        let recording = Arc::new(RecordingChannel::new(false));
        let notifier = Notifier::new(Box::new(Arc::clone(&recording)), Duration::from_hours(24))
            .with_cooldown_store(store.clone());
        let note = |scope: &str| Notification {
            kind: NotificationKind::PositionApproaching,
            severity: Severity::Medium,
            pool: "CPOOL".to_string(),
            account: Some("acct".to_string()),
            message: format!("approaching {scope}"),
            cooldown_scope: Some(scope.to_string()),
        };
        assert_eq!(notifier.notify(note("1.04")), Delivery::Queued);
        assert_eq!(
            notifier.notify(note("1.02")),
            Delivery::Queued,
            "a 1.04 warning does not suppress a later 1.02 warning"
        );
        assert_eq!(
            notifier.notify(note("1.01")),
            Delivery::Queued,
            "a 1.02 warning does not suppress a later 1.01 warning"
        );
        assert_eq!(notifier.notify(note("1.04")), Delivery::Deduplicated);
        assert_eq!(notifier.notify(note("1.02")), Delivery::Deduplicated);
        assert_eq!(notifier.notify(note("1.01")), Delivery::Deduplicated);
        assert_eq!(
            notifier.notify(Notification {
                kind: NotificationKind::PositionEligible,
                severity: Severity::High,
                pool: "CPOOL".to_string(),
                account: Some("acct".to_string()),
                message: "eligible".to_string(),
                cooldown_scope: None,
            }),
            Delivery::Queued,
            "no warning tier suppresses position_eligible"
        );
        assert!(notifier.drain(Duration::from_secs(2)).await);

        let kinds: Vec<String> = store
            .notification_cooldowns()
            .await
            .expect("cooldowns")
            .into_iter()
            .map(|row| row.kind)
            .collect();
        assert!(
            kinds
                .iter()
                .any(|kind| kind == "recording:position_approaching:1.04"),
            "{kinds:?}"
        );
        assert!(
            kinds
                .iter()
                .any(|kind| kind == "recording:position_approaching:1.02"),
            "{kinds:?}"
        );
        assert!(
            kinds
                .iter()
                .any(|kind| kind == "recording:position_approaching:1.01"),
            "{kinds:?}"
        );

        let restored = Notifier::new(
            Box::new(Arc::new(RecordingChannel::new(false))),
            Duration::from_hours(24),
        );
        restored.restore_cooldowns(&store).await.expect("restore");
        assert_eq!(restored.notify(note("1.04")), Delivery::Deduplicated);
        assert_eq!(restored.notify(note("1.02")), Delivery::Deduplicated);
        assert_eq!(restored.notify(note("1.01")), Delivery::Deduplicated);
        assert_eq!(
            restored.notify(Notification {
                kind: NotificationKind::PositionEligible,
                severity: Severity::High,
                pool: "CPOOL".to_string(),
                account: Some("acct".to_string()),
                message: "eligible".to_string(),
                cooldown_scope: None,
            }),
            Delivery::Deduplicated
        );
        assert!(restored.drain(Duration::from_secs(2)).await);

        store
            .remember_notification("CPOOL", "legacy", "recording:position_approaching", {
                let sent_at = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                i64::try_from(sent_at).unwrap_or(i64::MAX)
            })
            .await
            .expect("legacy row");
        let legacy = Notifier::new(
            Box::new(Arc::new(RecordingChannel::new(false))),
            Duration::from_hours(24),
        );
        legacy.restore_cooldowns(&store).await.expect("restore");
        assert_eq!(
            legacy.notify(Notification {
                kind: NotificationKind::PositionApproaching,
                severity: Severity::Medium,
                pool: "CPOOL".to_string(),
                account: Some("legacy".to_string()),
                message: "approaching 1.01".to_string(),
                cooldown_scope: Some("1.01".to_string()),
            }),
            Delivery::Deduplicated,
            "an unscoped approaching cooldown from an older build still holds"
        );
        assert!(legacy.drain(Duration::from_secs(2)).await);
        Ok(())
    }

    /// A tighter approaching tier that is still cooling holds a looser
    /// one, including after a restore. Once the tighter cooldown expires,
    /// the looser tier can fire. One tier expiring does not release a
    /// looser tier while a tighter one is still cooling.
    #[sqlx::test(migrations = "./migrations")]
    async fn a_tighter_approaching_cooldown_holds_a_looser_tier(
        db: sqlx::PgPool,
    ) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        let recording = Arc::new(RecordingChannel::new(false));
        let cooldown = Duration::from_secs(2);
        let notifier = Notifier::new(Box::new(Arc::clone(&recording)), cooldown)
            .with_cooldown_store(store.clone());
        let note = |scope: &str| Notification {
            kind: NotificationKind::PositionApproaching,
            severity: Severity::Medium,
            pool: "CPOOL".to_string(),
            account: Some("acct".to_string()),
            message: format!("approaching {scope}"),
            cooldown_scope: Some(scope.to_string()),
        };
        let t0 = Instant::now();
        assert_eq!(notifier.notify_at(note("1.01"), t0), Delivery::Queued);
        assert_eq!(
            notifier.notify_at(note("1.02"), t0),
            Delivery::Deduplicated,
            "a recovery into the 1.02 band is silent while 1.01 is cooling"
        );
        assert_eq!(
            notifier.notify_at(note("1.04"), t0),
            Delivery::Deduplicated,
            "a bounce into the 1.04 band is silent while 1.01 is cooling"
        );
        assert!(notifier.drain(Duration::from_secs(2)).await);

        let restored = Notifier::new(
            Box::new(Arc::new(RecordingChannel::new(false))),
            Duration::from_hours(1),
        );
        restored.restore_cooldowns(&store).await.expect("restore");
        assert_eq!(
            restored.notify(note("1.02")),
            Delivery::Deduplicated,
            "a restored tighter cooldown still holds a looser tier"
        );

        let later = t0 + Duration::from_secs(3);
        assert_eq!(
            notifier.notify_at(note("1.02"), later),
            Delivery::Queued,
            "the looser tier is re-enabled after the tighter cooldown expires"
        );
        assert!(notifier.drain(Duration::from_secs(2)).await);

        let staggered = Notifier::new(
            Box::new(Arc::new(RecordingChannel::new(false))),
            Duration::from_secs(4),
        );
        let t1 = Instant::now();
        assert_eq!(staggered.notify_at(note("1.04"), t1), Delivery::Queued);
        assert_eq!(
            staggered.notify_at(note("1.02"), t1 + Duration::from_secs(2)),
            Delivery::Queued,
            "a later tighter tier still fires on its own cooldown"
        );
        assert_eq!(
            staggered.notify_at(note("1.04"), t1 + Duration::from_secs(5)),
            Delivery::Deduplicated,
            "1.04 expiring does not release it while 1.02 is still cooling"
        );
        assert!(staggered.drain(Duration::from_secs(2)).await);
        Ok(())
    }
}
