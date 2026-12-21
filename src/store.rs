//! The bot's durable state: cursors, tracked borrowers, open auctions, and
//! the audit trail of what the auctioneer and filler did with them —
//! `creations` and `fills`.
//!
//! Every query is checked at compile time against the schema in
//! `migrations/`, and the metadata that makes that work without a database
//! lives in `.sqlx/` — regenerate it with `make sqlx-prepare` after
//! changing any query, or the Docker build fails on stale metadata.
//!
//! The store speaks the bot's types, not SQL's: amounts and health factors
//! are `i128`, ledgers are `u32`. Postgres has no 128-bit integer, so
//! amounts cross the boundary as decimal text — bound as `$n::text::numeric`
//! and read back through `::text` — which is exact for every value an
//! `i128` holds. Nothing here rounds.

use std::collections::BTreeMap;

use serde_json::Value;
use sqlx::postgres::{PgPool, PgPoolOptions};

use crate::chain::xdr::{AuctionType, FillPercent};

/// A failure talking to the store, or reading a value it returned.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// The connection pool could not be opened. The message is fixed on
    /// purpose: sqlx builds its own connection errors from the DSN, this
    /// one reaches a log line through `main`, and this repository's
    /// standing invariant is that a password never does. The cause is kept
    /// as a source for a caller that deliberately walks the chain, and is
    /// never rendered by `Display`.
    #[error("connecting to the database failed")]
    Connect(#[source] sqlx::Error),
    /// A query failed.
    #[error("database query: {0}")]
    Query(#[from] sqlx::Error),
    /// The embedded migrations could not be applied.
    #[error("applying migrations: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
    /// A `numeric` column did not read back as an `i128`. The column is
    /// named, never the row, so a message cannot leak an account.
    #[error("column {column} is not an integer: {value}")]
    Decimal {
        /// The column that failed.
        column: &'static str,
        /// What it held.
        value: String,
    },
    /// A `jsonb` column was not the shape this crate writes.
    #[error("column {column} is not an amount map: {detail}")]
    Json {
        /// The column that failed.
        column: &'static str,
        /// What was wrong with it.
        detail: String,
    },
}

/// The embedded migrations. `sqlx` takes a Postgres advisory lock while it
/// applies them, so two instances starting together cannot race.
static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

/// A handle to the store. Cheap to clone: `PgPool` is a handle.
#[derive(Debug, Clone)]
pub struct Store {
    pool: PgPool,
}

impl Store {
    /// Opens a pool against `url`. Does not migrate: call [`Store::migrate`].
    pub async fn connect(url: &str, max_connections: u32) -> Result<Self, StoreError> {
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(std::time::Duration::from_secs(10))
            .connect(url)
            .await
            .map_err(StoreError::Connect)?;
        Ok(Self { pool })
    }

    /// Wraps an existing pool, which is how tests hand one in.
    #[must_use]
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    /// The underlying pool, for queries this module does not wrap.
    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Applies every migration the binary embeds. Idempotent, and safe to
    /// run from two instances at once.
    pub async fn migrate(&self) -> Result<(), StoreError> {
        MIGRATOR.run(&self.pool).await?;
        Ok(())
    }

    /// One round trip, for the readiness probe.
    pub async fn ping(&self) -> Result<(), StoreError> {
        sqlx::query!("SELECT 1 AS one")
            .fetch_one(&self.pool)
            .await?;
        Ok(())
    }
}

/// Reads a `numeric` column that was selected as text back into an `i128`.
/// A `NULL`, a fractional value or anything else is an error, never a zero:
/// a health factor that silently became zero would make a healthy account
/// look liquidatable.
fn decimal(text: Option<&str>, column: &'static str) -> Result<i128, StoreError> {
    let text = text.ok_or_else(|| StoreError::Decimal {
        column,
        value: "NULL".to_string(),
    })?;
    text.parse().map_err(|_| StoreError::Decimal {
        column,
        value: text.to_string(),
    })
}

/// [`decimal`] for a nullable column: NULL is `None`, anything else must
/// parse.
fn optional_decimal(text: Option<&str>, column: &'static str) -> Result<Option<i128>, StoreError> {
    text.map(|text| decimal(Some(text), column)).transpose()
}

/// A reserve-index-to-amount map as `jsonb`: keys are the index in decimal,
/// values the amount as a decimal string, because an `i128` amount exceeds
/// what a JSON number holds exactly.
fn index_amounts_to_json(amounts: &BTreeMap<u32, i128>) -> Value {
    Value::Object(
        amounts
            .iter()
            .map(|(index, amount)| (index.to_string(), Value::String(amount.to_string())))
            .collect(),
    )
}

/// The inverse. Anything that is not an object of decimal strings keyed by
/// decimal indexes is a `Json` error.
fn index_amounts_from_json(
    value: &Value,
    column: &'static str,
) -> Result<BTreeMap<u32, i128>, StoreError> {
    let object = value.as_object().ok_or_else(|| StoreError::Json {
        column,
        detail: "not an object".to_string(),
    })?;
    object
        .iter()
        .map(|(key, amount)| {
            let index: u32 = key.parse().map_err(|_| StoreError::Json {
                column,
                detail: format!("key {key:?} is not a reserve index"),
            })?;
            let amount = amount
                .as_str()
                .ok_or_else(|| StoreError::Json {
                    column,
                    detail: format!("amount for {key} is not a string"),
                })?
                .parse()
                .map_err(|_| StoreError::Json {
                    column,
                    detail: format!("amount for {key} is not an integer"),
                })?;
            Ok((index, amount))
        })
        .collect()
}

/// The same pair for a map keyed by asset address, as the auction sides are.
fn asset_amounts_to_json(amounts: &BTreeMap<String, i128>) -> Value {
    Value::Object(
        amounts
            .iter()
            .map(|(asset, amount)| (asset.clone(), Value::String(amount.to_string())))
            .collect(),
    )
}

/// The inverse of `asset_amounts_to_json`.
fn asset_amounts_from_json(
    value: &Value,
    column: &'static str,
) -> Result<BTreeMap<String, i128>, StoreError> {
    let object = value.as_object().ok_or_else(|| StoreError::Json {
        column,
        detail: "not an object".to_string(),
    })?;
    object
        .iter()
        .map(|(asset, amount)| {
            let amount = amount
                .as_str()
                .ok_or_else(|| StoreError::Json {
                    column,
                    detail: format!("amount for {asset} is not a string"),
                })?
                .parse()
                .map_err(|_| StoreError::Json {
                    column,
                    detail: format!("amount for {asset} is not an integer"),
                })?;
            Ok((asset.clone(), amount))
        })
        .collect()
}

/// How far a named task has applied. The poller keeps one per pool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cursor {
    /// The last ledger whose events were applied in full.
    pub ledger: u32,
    /// The RPC's paging token this task stopped at, `None` when it stopped
    /// on a range boundary. The event poller only ever commits a pass it
    /// proved drained a whole range, so it always writes `None`; the
    /// column stays because it is the `cursors` table's contract for any
    /// task that does resume mid-range, and the schema is the spec's.
    pub paging_token: Option<String>,
}

/// The cursor name a pool's event stream uses.
#[must_use]
pub fn events_cursor(pool: &str) -> String {
    format!("events:{pool}")
}

/// A `bigint` ledger back into the `u32` the chain uses. Out of range means
/// the row did not come from this crate.
fn ledger(value: i64, column: &'static str) -> Result<u32, StoreError> {
    u32::try_from(value).map_err(|_| StoreError::Decimal {
        column,
        value: value.to_string(),
    })
}

impl Store {
    /// The named cursor, or `None` when the task has never run.
    pub async fn cursor(&self, name: &str) -> Result<Option<Cursor>, StoreError> {
        let row = sqlx::query!(
            "SELECT ledger, paging_token FROM cursors WHERE name = $1",
            name
        )
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| {
            Ok(Cursor {
                ledger: ledger(row.ledger, "ledger")?,
                paging_token: row.paging_token,
            })
        })
        .transpose()
    }

    /// Writes the named cursor, replacing any previous value.
    pub async fn set_cursor(&self, name: &str, cursor: &Cursor) -> Result<(), StoreError> {
        sqlx::query!(
            "INSERT INTO cursors (name, ledger, paging_token, updated_at)
             VALUES ($1, $2, $3, now())
             ON CONFLICT (name) DO UPDATE
               SET ledger = EXCLUDED.ledger,
                   paging_token = EXCLUDED.paging_token,
                   updated_at = EXCLUDED.updated_at",
            name,
            i64::from(cursor.ledger),
            cursor.paging_token.as_deref(),
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

/// One persisted notification cooldown: the last successful delivery of
/// `(pool, account, kind)`. `account` is empty when the notification names
/// none. `sent_at` is unix seconds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotificationCooldown {
    /// The pool the notification was about.
    pub pool: String,
    /// The account, or empty when the notification names none.
    pub account: String,
    /// The channel destination, then
    /// [`crate::notifier::Notification::cooldown_label`]: the kind, and
    /// for an approaching alert the crossed warning threshold. A
    /// Telegram row looks like `telegram:<chat>:position_approaching:1.04`.
    pub kind: String,
    /// Unix seconds of the successful delivery.
    pub sent_at: i64,
}

/// A borrower the bot tracks. A row exists only while the account owes
/// something: the tracker deletes it the moment its liabilities empty, so
/// the table's size is the number of positions that could be liquidated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackedUser {
    /// The pool contract.
    pub pool: String,
    /// The borrower.
    pub account: String,
    /// Health factor normalised to 7 decimals (`hf * 10^7 / oracle_scalar`),
    /// so pools whose oracles differ in decimals order alike, or `None` when
    /// the account could not be valued at `updated_ledger` because a reserve
    /// it holds had no oracle price — never zero; the full scan skips such a
    /// row and its recheck flag covers it.
    pub health_factor: Option<i128>,
    /// Reserve index to b-token amount.
    pub collateral: BTreeMap<u32, i128>,
    /// Reserve index to d-token amount.
    pub liabilities: BTreeMap<u32, i128>,
    /// The ledger this row was computed at.
    pub updated_ledger: u32,
    /// The ledger this row was flagged for an auctioneer decision at, or
    /// `None` when there is nothing to decide.
    ///
    /// Read-only in practice: setting it and calling [`Store::upsert_user`]
    /// does **nothing**, because that write deliberately leaves the column
    /// alone (see its own doc). [`Store::flag_recheck`] and
    /// [`Store::flag_exposed_to`] raise it, [`Store::clear_recheck`] clears
    /// it, and those are the only writers.
    ///
    /// Every read that builds a `TrackedUser` from a stored row — [`Store::user`],
    /// [`Store::users_below_health`], [`Store::users_stale`] and
    /// [`Store::users_needing_recheck`] alike — selects and reports the
    /// real column, so this field means the same thing regardless of which
    /// query produced the row: a caller that branches on it never has to
    /// know which method it came from. [`Store::clear_recheck`] is what
    /// needs the value back, but nothing about the field's meaning is
    /// specific to that one caller.
    ///
    /// The value is the ledger the flag *sorts at* in the recheck queue,
    /// which is the ledger it was raised at except for one deliberate case:
    /// a pass that could not decide or act on the borrower re-raises it one
    /// ledger past the tick it ran at, so the retry sorts behind everything
    /// flagged on that tick rather than tying with it and coming back at
    /// the head of the next batch by account order.
    pub recheck_ledger: Option<u32>,
}

/// Which side of a position a reserve index is tested against.
/// [`Store::flag_exposed_to`] is the only reader of this: it decides which
/// JSONB column — `collateral` or `liabilities` — the exposure test runs
/// against, because the store is what knows the two maps' shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    /// Test `users.collateral` for the index.
    Collateral,
    /// Test `users.liabilities` for the index.
    Liability,
}

impl Store {
    /// Writes a borrower, replacing any previous row for the same pool and
    /// account — every column **except** `recheck_ledger`, which it
    /// deliberately does not write.
    ///
    /// That omission is load-bearing, not an oversight: the tracker's
    /// refresh and the auctioneer's recheck queue are independently
    /// scheduled, so a refresh landing mid-decision must not drop a flag
    /// the auctioneer has not acted on yet. [`Store::flag_recheck`] and
    /// [`Store::flag_exposed_to`] raise the column and
    /// [`Store::clear_recheck`] clears it; nothing else writes it, and
    /// `TrackedUser::recheck_ledger` is ignored here.
    pub async fn upsert_user(&self, user: &TrackedUser) -> Result<(), StoreError> {
        sqlx::query!(
            "INSERT INTO users (pool, account, health_factor, collateral, liabilities, updated_ledger)
             VALUES ($1, $2, $3::text::numeric, $4, $5, $6)
             ON CONFLICT (pool, account) DO UPDATE
               SET health_factor = EXCLUDED.health_factor,
                   collateral = EXCLUDED.collateral,
                   liabilities = EXCLUDED.liabilities,
                   updated_ledger = EXCLUDED.updated_ledger",
            user.pool,
            user.account,
            user.health_factor.map(|health| health.to_string()),
            index_amounts_to_json(&user.collateral),
            index_amounts_to_json(&user.liabilities),
            i64::from(user.updated_ledger),
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Removes a borrower. `true` when a row went away, which is what the
    /// tracker reports when a position closes.
    pub async fn delete_user(&self, pool: &str, account: &str) -> Result<bool, StoreError> {
        let done = sqlx::query!(
            "DELETE FROM users WHERE pool = $1 AND account = $2",
            pool,
            account
        )
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected() > 0)
    }

    /// One borrower.
    pub async fn user(&self, pool: &str, account: &str) -> Result<Option<TrackedUser>, StoreError> {
        let row = sqlx::query!(
            "SELECT pool, account, health_factor::text AS health_factor, collateral,
                    liabilities, updated_ledger, recheck_ledger
             FROM users WHERE pool = $1 AND account = $2",
            pool,
            account
        )
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| {
            Ok(TrackedUser {
                pool: row.pool,
                account: row.account,
                health_factor: optional_decimal(row.health_factor.as_deref(), "health_factor")?,
                collateral: index_amounts_from_json(&row.collateral, "collateral")?,
                liabilities: index_amounts_from_json(&row.liabilities, "liabilities")?,
                updated_ledger: ledger(row.updated_ledger, "updated_ledger")?,
                recheck_ledger: row
                    .recheck_ledger
                    .map(|value| ledger(value, "recheck_ledger"))
                    .transpose()?,
            })
        })
        .transpose()
    }

    /// The pool's least healthy borrowers below `threshold`, in
    /// `(health_factor, account)` order — the order the index backing this
    /// query stores. `after` continues a walk after the last row of the
    /// previous page; `None` starts at the beginning.
    ///
    /// The threshold is exclusive, and paging is by keyset rather than by
    /// offset because rows move between pages as the tracker refreshes
    /// them: an offset would skip a borrower whose health factor fell while
    /// the scan was walking, which is the borrower the scan exists to find.
    pub async fn users_below_health(
        &self,
        pool: &str,
        threshold: i128,
        limit: i64,
        after: Option<(i128, &str)>,
    ) -> Result<Vec<TrackedUser>, StoreError> {
        let (after_health, after_account) = match after {
            Some((health, account)) => (Some(health.to_string()), Some(account)),
            None => (None, None),
        };
        let rows = sqlx::query!(
            "SELECT pool, account, health_factor::text AS health_factor, collateral,
                    liabilities, updated_ledger, recheck_ledger
             FROM users
             WHERE pool = $1
               AND health_factor < $2::text::numeric
               AND ($4::text IS NULL
                    OR (health_factor, account) > ($4::text::numeric, $5))
             ORDER BY health_factor ASC, account ASC
             LIMIT $3",
            pool,
            threshold.to_string(),
            limit,
            after_health,
            after_account,
        )
        .fetch_all(&self.pool)
        .await?;
        // The four row-to-`TrackedUser` conversions in this file cannot
        // share a helper: each `sqlx::query!` call produces its own
        // anonymous row type, so there is no common type a `fn` or trait
        // could take. The duplication is the honest cost of
        // compile-time-checked queries.
        rows.into_iter()
            .map(|row| {
                Ok(TrackedUser {
                    pool: row.pool,
                    account: row.account,
                    health_factor: optional_decimal(row.health_factor.as_deref(), "health_factor")?,
                    collateral: index_amounts_from_json(&row.collateral, "collateral")?,
                    liabilities: index_amounts_from_json(&row.liabilities, "liabilities")?,
                    updated_ledger: ledger(row.updated_ledger, "updated_ledger")?,
                    recheck_ledger: row
                        .recheck_ledger
                        .map(|value| ledger(value, "recheck_ledger"))
                        .transpose()?,
                })
            })
            .collect()
    }

    /// The pool's borrowers whose row was written before `updated_before`,
    /// and every unvalued (NULL health factor) row, oldest first: the
    /// refresh pass walks these so a long-idle borrower's accrued interest
    /// is not missed.
    ///
    /// `updated_before` is an absolute ledger, compared against the row's
    /// own `updated_ledger`. A caller holding a span of ledgers subtracts
    /// it from the current one first. Unvalued rows (NULL health factor) are
    /// returned whatever their ledger, so the stale pass re-values them every
    /// tick, within the same `limit`.
    pub async fn users_stale(
        &self,
        pool: &str,
        updated_before: u32,
        limit: i64,
    ) -> Result<Vec<TrackedUser>, StoreError> {
        let rows = sqlx::query!(
            "SELECT pool, account, health_factor::text AS health_factor, collateral,
                    liabilities, updated_ledger, recheck_ledger
             FROM users
             WHERE pool = $1 AND (updated_ledger < $2 OR health_factor IS NULL)
             ORDER BY updated_ledger ASC, account ASC
             LIMIT $3",
            pool,
            i64::from(updated_before),
            limit,
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                Ok(TrackedUser {
                    pool: row.pool,
                    account: row.account,
                    health_factor: optional_decimal(row.health_factor.as_deref(), "health_factor")?,
                    collateral: index_amounts_from_json(&row.collateral, "collateral")?,
                    liabilities: index_amounts_from_json(&row.liabilities, "liabilities")?,
                    updated_ledger: ledger(row.updated_ledger, "updated_ledger")?,
                    recheck_ledger: row
                        .recheck_ledger
                        .map(|value| ledger(value, "recheck_ledger"))
                        .transpose()?,
                })
            })
            .collect()
    }

    /// How many borrowers the bot tracks in a pool.
    pub async fn count_users(&self, pool: &str) -> Result<i64, StoreError> {
        let row = sqlx::query!(
            "SELECT count(*) AS \"count!\" FROM users WHERE pool = $1",
            pool
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(row.count)
    }

    /// Every tracked account in `pool`, in account order. What a one-shot
    /// scan re-values: the row set, not a page of it.
    pub async fn tracked_accounts(&self, pool: &str) -> Result<Vec<String>, StoreError> {
        let rows = sqlx::query!(
            "SELECT account FROM users WHERE pool = $1 ORDER BY account ASC",
            pool,
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(|row| row.account).collect())
    }

    /// Writes the cooldown row for one delivered notification. `account` is
    /// empty when the notification names none. `sent_at` is unix seconds.
    pub async fn remember_notification(
        &self,
        pool: &str,
        account: &str,
        kind: &str,
        sent_at: i64,
    ) -> Result<(), StoreError> {
        sqlx::query!(
            "INSERT INTO notification_cooldowns (pool, account, kind, sent_at)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (pool, account, kind)
             DO UPDATE SET sent_at = EXCLUDED.sent_at",
            pool,
            account,
            kind,
            sent_at,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Every persisted cooldown. The caller drops rows older than its own
    /// cooldown; this table has one row per `(pool, account, kind)` that
    /// has ever been delivered, which is the whole set worth reading.
    pub async fn notification_cooldowns(&self) -> Result<Vec<NotificationCooldown>, StoreError> {
        let rows = sqlx::query!("SELECT pool, account, kind, sent_at FROM notification_cooldowns",)
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .into_iter()
            .map(|row| NotificationCooldown {
                pool: row.pool,
                account: row.account,
                kind: row.kind,
                sent_at: row.sent_at,
            })
            .collect())
    }

    /// How many of `pool`'s tracked borrowers are unvalued — their health
    /// factor is NULL because a reserve they hold had no oracle price when
    /// they were last read.
    pub async fn count_unvalued(&self, pool: &str) -> Result<i64, StoreError> {
        let row = sqlx::query!(
            "SELECT count(*) AS \"count!\" FROM users WHERE pool = $1 AND health_factor IS NULL",
            pool
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(row.count)
    }

    /// Flags `account` for an auctioneer decision, recording the ledger the
    /// flag was raised at. The column only ever moves forward: `GREATEST`
    /// takes the higher of the stored value and `ledger` (and, since
    /// `GREATEST` ignores nulls, raises an unflagged row — where
    /// `recheck_ledger` is `NULL` — straight to `ledger`), so a caller
    /// racing an independently scheduled task can never lower a flag the
    /// other one just raised, regardless of which call reaches the row
    /// last.
    pub async fn flag_recheck(
        &self,
        pool: &str,
        account: &str,
        ledger: u32,
    ) -> Result<(), StoreError> {
        sqlx::query!(
            "UPDATE users SET recheck_ledger = GREATEST(recheck_ledger, $3)
             WHERE pool = $1 AND account = $2",
            pool,
            account,
            i64::from(ledger),
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// The pool's flagged rows, oldest flag first, at most `limit`. The
    /// order is what keeps a flag from starving behind a busier one. Each
    /// row's `recheck_ledger` is the flag it was read under, which the
    /// caller passes back to [`Store::clear_recheck`].
    pub async fn users_needing_recheck(
        &self,
        pool: &str,
        limit: i64,
    ) -> Result<Vec<TrackedUser>, StoreError> {
        let rows = sqlx::query!(
            "SELECT pool, account, health_factor::text AS health_factor, collateral,
                    liabilities, updated_ledger, recheck_ledger
             FROM users
             WHERE pool = $1 AND recheck_ledger IS NOT NULL
             ORDER BY recheck_ledger ASC, account ASC
             LIMIT $2",
            pool,
            limit,
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                Ok(TrackedUser {
                    pool: row.pool,
                    account: row.account,
                    health_factor: optional_decimal(row.health_factor.as_deref(), "health_factor")?,
                    collateral: index_amounts_from_json(&row.collateral, "collateral")?,
                    liabilities: index_amounts_from_json(&row.liabilities, "liabilities")?,
                    updated_ledger: ledger(row.updated_ledger, "updated_ledger")?,
                    recheck_ledger: row
                        .recheck_ledger
                        .map(|value| ledger(value, "recheck_ledger"))
                        .transpose()?,
                })
            })
            .collect()
    }

    /// Flags every one of `pool`'s borrowers holding `index` on `side` —
    /// collateral or a liability, never both at once for one call — at
    /// `ledger`, and answers how many rows the statement matched.
    ///
    /// Deliberately unbounded, and deliberately one statement rather than a
    /// bounded read followed by a write per row. This is the oracle scan's
    /// whole job: a limit here would mean a price move reached only the
    /// first `limit` borrowers exposed to it — the same ones every time
    /// under any fixed order — and left the rest to wait for the full scan,
    /// which is the one cadence that is measured in hours rather than
    /// ledgers. One round trip also keeps the cost independent of how many
    /// borrowers a move reaches.
    ///
    /// The write is exactly [`Store::flag_recheck`]'s: `GREATEST` of the
    /// stored value and `ledger`, which raises an unflagged row (where
    /// `recheck_ledger` is `NULL`, since `GREATEST` ignores nulls) and can
    /// never lower a flag another task just raised.
    ///
    /// `index` is rendered as the decimal text key the `collateral`/
    /// `liabilities` JSONB maps are stored under, and tested with
    /// `jsonb_exists`, the function spelling of JSONB's `?` key-existence
    /// operator — `?` is also `sqlx`'s own bind-parameter character in some
    /// contexts, so the function form sidesteps any doubt about which one a
    /// `query!` call would see.
    pub async fn flag_exposed_to(
        &self,
        pool: &str,
        index: u32,
        side: Side,
        ledger: u32,
    ) -> Result<u64, StoreError> {
        let key = index.to_string();
        let flagged_at = i64::from(ledger);
        // Each `query!` call produces its own anonymous type, so the two
        // arms cannot share one statement even though only the column name
        // differs — the same duplication `users_stale` and its neighbours
        // already accept. Both arms answer with a `PgQueryResult`, which is
        // one type, so the `match` itself is the shared half.
        let done = match side {
            Side::Collateral => {
                sqlx::query!(
                    "UPDATE users SET recheck_ledger = GREATEST(recheck_ledger, $3)
                     WHERE pool = $1 AND jsonb_exists(collateral, $2)",
                    pool,
                    key,
                    flagged_at,
                )
                .execute(&self.pool)
                .await?
            }
            Side::Liability => {
                sqlx::query!(
                    "UPDATE users SET recheck_ledger = GREATEST(recheck_ledger, $3)
                     WHERE pool = $1 AND jsonb_exists(liabilities, $2)",
                    pool,
                    key,
                    flagged_at,
                )
                .execute(&self.pool)
                .await?
            }
        };
        Ok(done.rows_affected())
    }

    /// Clears the flag this decision saw, and only that one: `flagged_at`
    /// makes the clear conditional, so a flag raised again while the
    /// auctioneer was deciding survives the decision that did not account
    /// for it. `false` means exactly that happened.
    pub async fn clear_recheck(
        &self,
        pool: &str,
        account: &str,
        flagged_at: u32,
    ) -> Result<bool, StoreError> {
        let done = sqlx::query!(
            "UPDATE users SET recheck_ledger = NULL
             WHERE pool = $1 AND account = $2 AND recheck_ledger = $3",
            pool,
            account,
            i64::from(flagged_at),
        )
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected() == 1)
    }
}

/// What kind of submission the auctioneer made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreationKind {
    /// `new_auction` for a user liquidation.
    Auction,
    /// `bad_debt`, which the contract sizes itself.
    BadDebt,
}

impl CreationKind {
    /// The `kind` column's value. The column is text with a `CHECK`, so a
    /// reader can see what happened without this crate.
    fn as_str(self) -> &'static str {
        match self {
            Self::Auction => "auction",
            Self::BadDebt => "bad_debt",
        }
    }
}

/// One auctioneer submission, recorded whether or not it was sent: in
/// dry-run the decision is the whole artefact, and an audit that only kept
/// live submissions could not answer what the bot would have done.
#[derive(Debug, Clone)]
pub struct CreationRecord {
    pub kind: CreationKind,
    pub pool: String,
    pub account: String,
    /// The percent the auction named; `None` for bad debt, which has none.
    pub percent: Option<FillPercent>,
    pub bid: Vec<String>,
    pub lot: Vec<String>,
    /// The ledger the decision was taken at.
    pub ledger: u32,
    /// The bot's configured `DRY_RUN` mode when this row was written — the
    /// spec's meaning of the column, and only that.
    ///
    /// It is not "whether this row was sent": that is `tx_hash`. So the
    /// four states an operator can read are exact. `dry_run = true` is a
    /// dry-run bot, and never carries a hash. `dry_run = false` with a hash
    /// is an armed submission the chain was asked about. `dry_run = false`
    /// with no hash is an armed attempt whose transaction was never named:
    /// no signing key was configured, `STARTUP_DELAY_LEDGERS` had not
    /// elapsed, the queue refused it, or the bot died before the hash was
    /// attached — each of which the log line beside the row names, and the
    /// signing account's sequence number distinguishes from a submission
    /// that landed unrecorded.
    pub dry_run: bool,
    /// The transaction, when the writer already has one. The auctioneer
    /// records the row before it submits, so it writes `None` here and
    /// attaches the hash with [`Store::attach_creation_tx`] afterwards.
    pub tx_hash: Option<String>,
}

impl Store {
    /// Records a creation and returns its id.
    pub async fn record_creation(&self, creation: &CreationRecord) -> Result<i64, StoreError> {
        let percent = creation
            .percent
            .map(|percent| {
                i16::try_from(percent.get()).map_err(|_| StoreError::Decimal {
                    column: "percent",
                    value: percent.get().to_string(),
                })
            })
            .transpose()?;
        let row = sqlx::query!(
            "INSERT INTO creations (tx_hash, kind, pool, account, percent, bid, lot, ledger, dry_run)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             RETURNING id",
            creation.tx_hash,
            creation.kind.as_str(),
            creation.pool,
            creation.account,
            percent,
            serde_json::to_value(&creation.bid).map_err(|error| StoreError::Json {
                column: "bid",
                detail: error.to_string(),
            })?,
            serde_json::to_value(&creation.lot).map_err(|error| StoreError::Json {
                column: "lot",
                detail: error.to_string(),
            })?,
            i64::from(creation.ledger),
            creation.dry_run,
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(row.id)
    }

    /// Attaches the transaction a recorded creation became. Answers whether
    /// a row was updated.
    ///
    /// A creation is recorded *before* it is submitted, so the row exists
    /// while the hash does not yet: a crash between a transaction landing on
    /// chain and its row being written would otherwise lose the record of a
    /// submission that exists, which is the one direction an audit must not
    /// fail in. The hash is therefore a second write, and a row carrying
    /// `tx_hash IS NULL` with `dry_run = false` is an armed attempt whose
    /// transaction was never named — either it was never submitted (the
    /// queue refused it, or the bot crashed before the enqueue) or it was
    /// submitted and this bot never recorded the outcome. Telling the two
    /// apart takes an out-of-band check: the signing account's sequence
    /// number.
    ///
    /// A hash is attached once: the write is guarded by `tx_hash IS NULL`,
    /// so a repeated attachment can never replace the transaction the audit
    /// already names. `false` means no row has that `id`, or the row already
    /// names a transaction. Nothing in this crate deletes a creation, so the
    /// caller logs it rather than failing a submission that has already
    /// happened.
    pub async fn attach_creation_tx(&self, id: i64, tx_hash: &str) -> Result<bool, StoreError> {
        let done = sqlx::query!(
            "UPDATE creations SET tx_hash = $2 WHERE id = $1 AND tx_hash IS NULL",
            id,
            tx_hash
        )
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected() == 1)
    }
}

/// An auction the bot knows about: opened by a `new_auction` event, reduced
/// by a partial `fill_auction`, removed by a full fill or a
/// `delete_auction`. `fill_ledger` is the filler's current plan, not
/// anything the chain says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackedAuction {
    /// The pool contract.
    pub pool: String,
    /// The account being auctioned.
    pub account: String,
    /// Which auction: user liquidation, bad debt or interest.
    pub auction_type: AuctionType,
    /// The ledger the auction was created in, from which its Dutch ramp is
    /// measured.
    pub start_ledger: u32,
    /// The ledger the filler intends to fill at, once it has planned one.
    pub fill_ledger: Option<u32>,
    /// The filler's planned fill percent, `None` until it plans one. This
    /// is not a record of the auction's creation — the event's own percent
    /// at creation time is already embodied in `bid` and `lot` — and what
    /// was actually filled is recorded separately in `fills`.
    pub percent: Option<FillPercent>,
    /// Asset address to amount the filler pays.
    pub bid: BTreeMap<String, i128>,
    /// Asset address to amount the filler receives.
    pub lot: BTreeMap<String, i128>,
    /// The ledger this row was last written at.
    pub updated_ledger: u32,
}

/// The `smallint` an auction type is stored as.
fn auction_type_code(auction_type: AuctionType) -> i16 {
    match auction_type {
        AuctionType::UserLiquidation => 0,
        AuctionType::BadDebt => 1,
        AuctionType::Interest => 2,
    }
}

/// The inverse, rejecting a discriminant the contract never emits.
fn auction_type_from_code(code: i16) -> Result<AuctionType, StoreError> {
    let value = u32::try_from(code).map_err(|_| StoreError::Decimal {
        column: "auction_type",
        value: code.to_string(),
    })?;
    AuctionType::try_from(value).map_err(|_| StoreError::Decimal {
        column: "auction_type",
        value: code.to_string(),
    })
}

/// A `smallint` percent back into the 1-to-100 range the contract uses,
/// rejecting anything `FillPercent` would reject.
fn percent_from_code(code: i16) -> Result<FillPercent, StoreError> {
    let value = u32::try_from(code).map_err(|_| StoreError::Decimal {
        column: "percent",
        value: code.to_string(),
    })?;
    FillPercent::try_from(value).map_err(|_| StoreError::Decimal {
        column: "percent",
        value: code.to_string(),
    })
}

impl Store {
    /// Writes an auction, replacing any previous row for the same pool,
    /// account and type.
    pub async fn upsert_auction(&self, auction: &TrackedAuction) -> Result<(), StoreError> {
        let percent = auction
            .percent
            .map(|percent| {
                i16::try_from(percent.get()).map_err(|_| StoreError::Decimal {
                    column: "percent",
                    value: percent.get().to_string(),
                })
            })
            .transpose()?;
        sqlx::query!(
            "INSERT INTO auctions (pool, account, auction_type, start_ledger, fill_ledger,
                                   percent, bid, lot, updated_ledger)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             ON CONFLICT (pool, account, auction_type) DO UPDATE
               SET start_ledger = EXCLUDED.start_ledger,
                   fill_ledger = EXCLUDED.fill_ledger,
                   percent = EXCLUDED.percent,
                   bid = EXCLUDED.bid,
                   lot = EXCLUDED.lot,
                   updated_ledger = EXCLUDED.updated_ledger",
            auction.pool,
            auction.account,
            auction_type_code(auction.auction_type),
            i64::from(auction.start_ledger),
            auction.fill_ledger.map(i64::from),
            percent,
            asset_amounts_to_json(&auction.bid),
            asset_amounts_to_json(&auction.lot),
            i64::from(auction.updated_ledger),
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Removes an auction. `true` when a row went away.
    pub async fn delete_auction(
        &self,
        pool: &str,
        account: &str,
        auction_type: AuctionType,
    ) -> Result<bool, StoreError> {
        let done = sqlx::query!(
            "DELETE FROM auctions WHERE pool = $1 AND account = $2 AND auction_type = $3",
            pool,
            account,
            auction_type_code(auction_type),
        )
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected() > 0)
    }

    /// One auction.
    ///
    /// A discriminant this crate never writes cannot match a typed lookup,
    /// so a corrupted row is reported by [`Store::open_auctions`], which
    /// reads every row, rather than here.
    pub async fn auction(
        &self,
        pool: &str,
        account: &str,
        auction_type: AuctionType,
    ) -> Result<Option<TrackedAuction>, StoreError> {
        let row = sqlx::query!(
            "SELECT pool, account, auction_type, start_ledger, fill_ledger, percent,
                    bid, lot, updated_ledger
             FROM auctions WHERE pool = $1 AND account = $2 AND auction_type = $3",
            pool,
            account,
            auction_type_code(auction_type),
        )
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| {
            Ok(TrackedAuction {
                pool: row.pool,
                account: row.account,
                auction_type: auction_type_from_code(row.auction_type)?,
                start_ledger: ledger(row.start_ledger, "start_ledger")?,
                fill_ledger: row
                    .fill_ledger
                    .map(|value| ledger(value, "fill_ledger"))
                    .transpose()?,
                percent: row.percent.map(percent_from_code).transpose()?,
                bid: asset_amounts_from_json(&row.bid, "bid")?,
                lot: asset_amounts_from_json(&row.lot, "lot")?,
                updated_ledger: ledger(row.updated_ledger, "updated_ledger")?,
            })
        })
        .transpose()
    }

    /// Every auction the bot has open in a pool, oldest first: the filler
    /// walks them in the order they became fillable. The order is total —
    /// the three sort keys are the primary key plus the start ledger — so
    /// two auction types opened for one account in one ledger do not tie,
    /// and a caller that pages or compares runs sees one stable order.
    pub async fn open_auctions(&self, pool: &str) -> Result<Vec<TrackedAuction>, StoreError> {
        let rows = sqlx::query!(
            "SELECT pool, account, auction_type, start_ledger, fill_ledger, percent,
                    bid, lot, updated_ledger
             FROM auctions WHERE pool = $1
             ORDER BY start_ledger ASC, account ASC, auction_type ASC",
            pool
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                Ok(TrackedAuction {
                    pool: row.pool,
                    account: row.account,
                    auction_type: auction_type_from_code(row.auction_type)?,
                    start_ledger: ledger(row.start_ledger, "start_ledger")?,
                    fill_ledger: row
                        .fill_ledger
                        .map(|value| ledger(value, "fill_ledger"))
                        .transpose()?,
                    percent: row.percent.map(percent_from_code).transpose()?,
                    bid: asset_amounts_from_json(&row.bid, "bid")?,
                    lot: asset_amounts_from_json(&row.lot, "lot")?,
                    updated_ledger: ledger(row.updated_ledger, "updated_ledger")?,
                })
            })
            .collect()
    }
}

/// One fill the filler executed, as the `fills` table records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillRecord {
    /// The pool contract.
    pub pool: String,
    /// The liquidated account.
    pub account: String,
    /// Which auction; the filler fills user liquidations only.
    pub auction_type: AuctionType,
    /// The ledger the fill was planned for.
    pub fill_ledger: u32,
    /// The percent of the auction filled.
    pub percent: FillPercent,
    /// The d-tokens the filler takes on, per asset, scaled to `fill_ledger`
    /// and `percent`.
    pub bid: BTreeMap<String, i128>,
    /// The b-tokens the filler receives, per asset, scaled the same way.
    pub lot: BTreeMap<String, i128>,
    /// The auction's bid asset before scaling, when it bids exactly one.
    /// A fill at the end of the ramp takes on no bid, so `bid` alone
    /// cannot name it.
    pub bid_asset: Option<String>,
    /// `bid`'s raw value in the pool oracle's units.
    pub bid_value: i128,
    /// `lot`'s raw value in the pool oracle's units.
    pub lot_value: i128,
    /// `lot_value − bid_value`. Negative only under `force_fill`.
    pub est_profit: i128,
    /// The bot's configured `DRY_RUN` mode when the row was written — the
    /// column's meaning, exactly as [`CreationRecord::dry_run`]'s, and never
    /// "whether this was sent": that is `tx_hash`.
    pub dry_run: bool,
}

impl Store {
    /// Records a fill and returns its id.
    pub async fn record_fill(&self, fill: &FillRecord) -> Result<i64, StoreError> {
        let percent = i16::try_from(fill.percent.get()).map_err(|_| StoreError::Decimal {
            column: "percent",
            value: fill.percent.get().to_string(),
        })?;
        let row = sqlx::query!(
            "INSERT INTO fills (pool, account, auction_type, fill_ledger, percent, bid, lot,
                                 bid_value, lot_value, est_profit, dry_run, bid_asset)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8::text::numeric, $9::text::numeric,
                     $10::text::numeric, $11, $12)
             RETURNING id",
            fill.pool,
            fill.account,
            auction_type_code(fill.auction_type),
            i64::from(fill.fill_ledger),
            percent,
            asset_amounts_to_json(&fill.bid),
            asset_amounts_to_json(&fill.lot),
            fill.bid_value.to_string(),
            fill.lot_value.to_string(),
            fill.est_profit.to_string(),
            fill.dry_run,
            fill.bid_asset,
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(row.id)
    }

    /// Attaches the transaction a recorded fill became. Answers whether a
    /// row was updated.
    ///
    /// A fill is recorded *before* it is submitted, so the row exists while
    /// the hash does not yet: a crash between a transaction landing on chain
    /// and its row being written would otherwise lose the record of a fill
    /// that exists, which is the one direction an audit must not fail in.
    /// The hash is therefore a second write, and a row carrying
    /// `tx_hash IS NULL` with `dry_run = false` is an armed attempt whose
    /// transaction was never named.
    ///
    /// A hash and its terminal outcome status are attached once: the write is
    /// guarded by `tx_hash IS NULL`, so a repeated attachment — a completion
    /// handled twice — can never replace the transaction the audit already
    /// names. `false` means no row has that `id`, or the row already names a
    /// transaction. Nothing in this crate deletes a fill, so the caller logs
    /// it rather than failing a submission that has already happened.
    pub async fn attach_fill_tx(
        &self,
        id: i64,
        tx_hash: &str,
        tx_status: &str,
    ) -> Result<bool, StoreError> {
        let done = sqlx::query!(
            "UPDATE fills SET tx_hash = $2, tx_status = $3 WHERE id = $1 AND tx_hash IS NULL",
            id,
            tx_hash,
            tx_status,
        )
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected() == 1)
    }

    /// Writes the filler's plan — `fill_ledger` and `percent` — onto its
    /// auction row, or clears both with `None`. This is the filler's plan
    /// and nothing else: the tracker owns every other column.
    ///
    /// `false` when the row has gone: the auction closed while it was being
    /// planned, which is not an error.
    pub async fn set_fill_plan(
        &self,
        pool: &str,
        account: &str,
        auction_type: AuctionType,
        plan: Option<(u32, FillPercent)>,
    ) -> Result<bool, StoreError> {
        let fill_ledger = plan.map(|(fill_ledger, _)| i64::from(fill_ledger));
        let percent = plan
            .map(|(_, percent)| {
                i16::try_from(percent.get()).map_err(|_| StoreError::Decimal {
                    column: "percent",
                    value: percent.get().to_string(),
                })
            })
            .transpose()?;
        let done = sqlx::query!(
            "UPDATE auctions SET fill_ledger = $4, percent = $5
             WHERE pool = $1 AND account = $2 AND auction_type = $3",
            pool,
            account,
            auction_type_code(auction_type),
            fill_ledger,
            percent,
        )
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected() == 1)
    }
}

/// A seized-collateral swap the filler has recorded against one fill.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SwapRow {
    /// The fill this swap belongs to: the fill transaction hash, or
    /// `dry-run:<id>` when the fill was only recorded.
    pub fill_key: String,
    /// The pool the fill was in.
    pub pool: String,
    /// The collateral contract sold. `-` is the sentinel for a fill that
    /// had nothing to sell.
    pub asset_in: String,
    /// The bid asset bought.
    pub asset_out: String,
    /// The auction lot, in b-tokens. The underlying is computed when the
    /// swap runs, at the reserve's `b_rate` then.
    pub b_tokens: i128,
    /// Whether this row came from a dry-run fill. Live and dry-run runs
    /// only discover and process rows matching their own mode.
    pub dry_run: bool,
    /// `pending`, `submitted`, `completed`, `skipped`, `logged` or `failed`.
    pub status: String,
    /// Quote or submit attempts. A row at the cap is not tried again.
    pub attempts: i32,
    /// Ticks the collateral was not yet in the wallet, or had no price.
    pub waits: i32,
    /// The swap transaction, once one was named.
    pub swap_tx_hash: Option<String>,
    /// Why the row is in this status. Never a secret.
    pub detail: Option<String>,
}

/// A fill whose collateral has no `swaps` row yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnswappedFill {
    /// `fills.id`.
    pub id: i64,
    /// Set once an armed fill's transaction was named.
    pub tx_hash: Option<String>,
    /// The pool.
    pub pool: String,
    /// The mode the fill was recorded in.
    pub dry_run: bool,
    /// d-tokens taken on, per asset.
    pub bid: BTreeMap<String, i128>,
    /// b-tokens received, per asset.
    pub lot: BTreeMap<String, i128>,
    /// The auction's single bid asset before scaling, when recorded.
    pub bid_asset: Option<String>,
}

/// One row [`Store::insert_swaps`] writes. A conflict on
/// `(fill_key, asset_in)` inserts nothing, so a retried discovery cannot
/// open a second swap for the same fill.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSwap {
    /// See [`SwapRow::fill_key`].
    pub fill_key: String,
    /// The pool.
    pub pool: String,
    /// The collateral contract, or the `-` sentinel.
    pub asset_in: String,
    /// The bid asset.
    pub asset_out: String,
    /// Lot b-tokens.
    pub b_tokens: i128,
    /// Mode of the originating fill.
    pub dry_run: bool,
    /// The status to insert. Discovery inserts `pending` or `skipped`.
    pub status: String,
    /// Why, when the row is already terminal.
    pub detail: Option<String>,
}

impl Store {
    /// Fills recorded in `dry_run` mode that have no swap row yet.
    ///
    /// Live discovery (`dry_run = false`) selects only live fills whose
    /// transaction landed with `tx_status = 'succeeded'`, leaving failed,
    /// expired, unknown and pre-0006 null-status fills untouched so existing
    /// wallet inventory is never sold for collateral that was not acquired.
    pub async fn fills_awaiting_swap(
        &self,
        dry_run: bool,
    ) -> Result<Vec<UnswappedFill>, StoreError> {
        let rows = sqlx::query!(
            r#"SELECT f.id, f.tx_hash, f.pool, f.dry_run, f.bid, f.lot, f.bid_asset
               FROM fills f
               WHERE f.dry_run = $1
                 AND ($1 OR (f.tx_hash IS NOT NULL AND f.tx_status = 'succeeded'))
                 AND NOT EXISTS (
                     SELECT 1 FROM swaps s
                     WHERE s.fill_key = CASE
                         WHEN f.dry_run THEN 'dry-run:' || f.id::text
                         ELSE f.tx_hash
                     END
                 )
               ORDER BY f.id"#,
            dry_run,
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                Ok(UnswappedFill {
                    id: row.id,
                    tx_hash: row.tx_hash,
                    pool: row.pool,
                    dry_run: row.dry_run,
                    bid: asset_amounts_from_json(&row.bid, "bid")?,
                    lot: asset_amounts_from_json(&row.lot, "lot")?,
                    bid_asset: row.bid_asset,
                })
            })
            .collect()
    }

    /// Inserts every row, ignoring a key that already exists. One
    /// transaction, so a crash does not leave a fill half-recorded and
    /// therefore undiscoverable.
    pub async fn insert_swaps(&self, swaps: &[NewSwap]) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        for swap in swaps {
            sqlx::query!(
                "INSERT INTO swaps
                     (fill_key, pool, asset_in, asset_out, b_tokens, dry_run, status, detail)
                 VALUES ($1, $2, $3, $4, $5::text::numeric, $6, $7, $8)
                 ON CONFLICT (fill_key, asset_in) DO NOTHING",
                swap.fill_key,
                swap.pool,
                swap.asset_in,
                swap.asset_out,
                swap.b_tokens.to_string(),
                swap.dry_run,
                swap.status,
                swap.detail,
            )
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Swaps still to be quoted or submitted for `dry_run` mode, oldest first.
    pub async fn pending_swaps(&self, dry_run: bool) -> Result<Vec<SwapRow>, StoreError> {
        let rows = sqlx::query!(
            r#"SELECT fill_key, pool, asset_in, asset_out,
                      b_tokens::text AS "b_tokens!", dry_run, status, attempts, waits,
                      swap_tx_hash, detail
               FROM swaps
               WHERE status = 'pending' AND dry_run = $1
               ORDER BY created_at, fill_key, asset_in"#,
            dry_run,
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                swap_row(
                    row.fill_key,
                    row.pool,
                    row.asset_in,
                    row.asset_out,
                    &row.b_tokens,
                    row.dry_run,
                    row.status,
                    row.attempts,
                    row.waits,
                    row.swap_tx_hash,
                    row.detail,
                )
            })
            .collect()
    }

    /// Live swaps that were claimed for submission and have not reached a
    /// terminal status. A row with no hash was claimed and then the
    /// process stopped before the outcome was recorded.
    pub async fn submitted_swaps(&self) -> Result<Vec<SwapRow>, StoreError> {
        let rows = sqlx::query!(
            r#"SELECT fill_key, pool, asset_in, asset_out,
                      b_tokens::text AS "b_tokens!", dry_run, status, attempts, waits,
                      swap_tx_hash, detail
               FROM swaps
               WHERE status = 'submitted' AND dry_run = false
               ORDER BY created_at, fill_key, asset_in"#,
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                swap_row(
                    row.fill_key,
                    row.pool,
                    row.asset_in,
                    row.asset_out,
                    &row.b_tokens,
                    row.dry_run,
                    row.status,
                    row.attempts,
                    row.waits,
                    row.swap_tx_hash,
                    row.detail,
                )
            })
            .collect()
    }

    /// Claims a pending live swap for submission: `pending` becomes `submitted`
    /// and `attempts` grows by one. `None` when the row was no longer pending
    /// or belongs to a dry run, which is what makes a second claim a no-op and
    /// prevents dry-run rows from ever being submitted.
    pub async fn claim_swap(
        &self,
        fill_key: &str,
        asset_in: &str,
    ) -> Result<Option<i32>, StoreError> {
        let row = sqlx::query!(
            "UPDATE swaps
             SET status = 'submitted', attempts = attempts + 1, updated_at = now()
             WHERE fill_key = $1 AND asset_in = $2
               AND status = 'pending' AND dry_run = false
             RETURNING attempts",
            fill_key,
            asset_in,
        )
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|row| row.attempts))
    }

    /// Counts a quote that failed before anything was claimed. The row
    /// stays `pending` until the count reaches `cap`, and becomes `failed`
    /// in that same update, so a crash cannot leave a pending row at the
    /// cap. Answers the new count, or 0 when the row was not pending.
    pub async fn note_swap_attempt(
        &self,
        fill_key: &str,
        asset_in: &str,
        detail: &str,
        cap: i32,
    ) -> Result<i32, StoreError> {
        let row = sqlx::query!(
            "UPDATE swaps
             SET attempts = attempts + 1, detail = $3, updated_at = now(),
                 status = CASE WHEN attempts + 1 >= $4 THEN 'failed' ELSE status END
             WHERE fill_key = $1 AND asset_in = $2 AND status = 'pending'
             RETURNING attempts",
            fill_key,
            asset_in,
            detail,
            cap,
        )
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map_or(0, |row| row.attempts))
    }

    /// Counts a tick where the collateral was not yet spendable. Not an
    /// attempt: the wallet is waiting on the unwind, and that is not a
    /// failed swap.
    pub async fn note_swap_wait(&self, fill_key: &str, asset_in: &str) -> Result<i32, StoreError> {
        let row = sqlx::query!(
            "UPDATE swaps
             SET waits = waits + 1, updated_at = now()
             WHERE fill_key = $1 AND asset_in = $2 AND status = 'pending'
             RETURNING waits",
            fill_key,
            asset_in,
        )
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map_or(0, |row| row.waits))
    }

    /// Puts a claimed swap back to `pending` after a failure that sent
    /// nothing. A row that already has a hash is left where it is: that
    /// transaction may still land, and it is not sent again. `refund`
    /// gives back the attempt the claim counted, for a claim that was
    /// never attempted at all, so the cap counts only real attempts.
    pub async fn release_swap(
        &self,
        fill_key: &str,
        asset_in: &str,
        detail: &str,
        refund: bool,
    ) -> Result<(), StoreError> {
        sqlx::query!(
            "UPDATE swaps
             SET status = 'pending', detail = $3, updated_at = now(),
                 attempts = attempts - CASE WHEN $4 THEN 1 ELSE 0 END
             WHERE fill_key = $1 AND asset_in = $2
               AND status = 'submitted' AND swap_tx_hash IS NULL",
            fill_key,
            asset_in,
            detail,
            refund,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Records the terminal status, and the transaction hash when there is
    /// one. Used for `completed`, `skipped`, `logged` and `failed`, and for
    /// attaching a hash to a `submitted` row whose outcome is still unknown.
    pub async fn finish_swap(
        &self,
        fill_key: &str,
        asset_in: &str,
        status: &str,
        swap_tx_hash: Option<&str>,
        detail: &str,
    ) -> Result<(), StoreError> {
        sqlx::query!(
            "UPDATE swaps
             SET status = $3, swap_tx_hash = $4, detail = $5, updated_at = now()
             WHERE fill_key = $1 AND asset_in = $2",
            fill_key,
            asset_in,
            status,
            swap_tx_hash,
            detail,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
fn swap_row(
    fill_key: String,
    pool: String,
    asset_in: String,
    asset_out: String,
    b_tokens: &str,
    dry_run: bool,
    status: String,
    attempts: i32,
    waits: i32,
    swap_tx_hash: Option<String>,
    detail: Option<String>,
) -> Result<SwapRow, StoreError> {
    Ok(SwapRow {
        fill_key,
        pool,
        asset_in,
        asset_out,
        b_tokens: decimal(Some(b_tokens), "b_tokens")?,
        dry_run,
        status,
        attempts,
        waits,
        swap_tx_hash,
        detail,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const POOL: &str = "CAJJZSGMMM3PD7N33TAPHGBUGTB43OC73HVIK2L2G6BNGGGYOSSYBXBD";
    const USER: &str = "GDAWX4KV5EQLP5W44HE5AA5QN5QRBJOVQIAI5OXOH5FW2ENT5PXN33DE";
    const FILLER: &str = "GCIH7OYRDHJ3IOPFEM7DMUX3SXTVHOO2XSWLGBMSVQ3EIHPHYUTNJID3";

    #[sqlx::test(migrations = "./migrations")]
    async fn a_cursor_is_absent_until_it_is_set_and_then_it_is_the_last_write(
        pool: sqlx::PgPool,
    ) -> sqlx::Result<()> {
        let store = Store::from_pool(pool);
        let name = events_cursor(POOL);
        assert_eq!(name, format!("events:{POOL}"));
        assert_eq!(store.cursor(&name).await.expect("read"), None);

        let first = Cursor {
            ledger: 64_291_297,
            paging_token: Some("0276-0000".to_string()),
        };
        store.set_cursor(&name, &first).await.expect("write");
        assert_eq!(store.cursor(&name).await.expect("read"), Some(first));

        // Setting it again overwrites rather than failing on the primary key.
        let second = Cursor {
            ledger: 64_291_400,
            paging_token: None,
        };
        store.set_cursor(&name, &second).await.expect("overwrite");
        assert_eq!(store.cursor(&name).await.expect("read"), Some(second));

        // Cursors are per name: another pool's is untouched.
        assert_eq!(
            store.cursor(&events_cursor("COTHER")).await.expect("read"),
            None
        );
        Ok(())
    }

    /// A ledger that does not fit `u32` cannot have come from this crate;
    /// reading it is an error, not a truncation.
    #[sqlx::test(migrations = "./migrations")]
    async fn a_ledger_outside_u32_is_an_error(pool: sqlx::PgPool) -> sqlx::Result<()> {
        sqlx::query!(
            "INSERT INTO cursors (name, ledger) VALUES ($1, $2)",
            "events:bad",
            i64::from(u32::MAX) + 1,
        )
        .execute(&pool)
        .await?;
        let store = Store::from_pool(pool);
        assert!(matches!(
            store.cursor("events:bad").await,
            Err(StoreError::Decimal {
                column: "ledger",
                ..
            })
        ));
        Ok(())
    }

    /// Migrations apply to an empty database and the three tables exist.
    #[sqlx::test(migrations = "./migrations")]
    async fn migrations_create_the_schema(pool: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(pool);
        store.ping().await.expect("ping");
        for table in ["cursors", "users", "auctions"] {
            let found: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM information_schema.tables
                 WHERE table_schema = current_schema() AND table_name = $1)",
            )
            .bind(table)
            .fetch_one(store.pool())
            .await?;
            assert!(found, "{table} is missing");
        }
        Ok(())
    }

    /// Running them twice is a no-op, which is what every restart does.
    #[sqlx::test(migrations = "./migrations")]
    async fn migrating_an_already_migrated_database_is_a_no_op(
        pool: sqlx::PgPool,
    ) -> sqlx::Result<()> {
        let store = Store::from_pool(pool);
        store.migrate().await.expect("second migrate");
        store.migrate().await.expect("third migrate");
        Ok(())
    }

    /// `numeric` holds a health factor no `bigint` could, and it comes back
    /// as the same `i128`.
    #[sqlx::test(migrations = "./migrations")]
    async fn a_health_factor_beyond_bigint_round_trips(pool: sqlx::PgPool) -> sqlx::Result<()> {
        // A stroop of debt against real collateral: far past i64::MAX.
        let enormous: i128 = 123_456_789_012_345_678_901_234_567;
        sqlx::query!(
            "INSERT INTO users (pool, account, health_factor, collateral, liabilities, updated_ledger)
             VALUES ($1, $2, $3::text::numeric, '{}'::jsonb, '{}'::jsonb, $4)",
            "CPOOL",
            "GUSER",
            enormous.to_string(),
            7_i64,
        )
        .execute(&pool)
        .await?;
        let row = sqlx::query!("SELECT health_factor::text AS hf FROM users")
            .fetch_one(&pool)
            .await?;
        let read = decimal(row.hf.as_deref(), "health_factor").expect("parses");
        assert_eq!(read, enormous);
        Ok(())
    }

    #[test]
    fn amount_maps_round_trip_through_json_as_decimal_strings() {
        let mut amounts = BTreeMap::new();
        amounts.insert(0_u32, i128::MAX);
        amounts.insert(2_u32, -1_i128);
        let json = index_amounts_to_json(&amounts);
        assert_eq!(json["0"], serde_json::json!(i128::MAX.to_string()));
        assert_eq!(
            index_amounts_from_json(&json, "collateral").expect("parses"),
            amounts
        );
    }

    #[test]
    fn a_json_amount_that_is_not_a_decimal_string_is_an_error_not_a_zero() {
        for bad in [
            serde_json::json!({"0": 12}),
            serde_json::json!({"0": "twelve"}),
            serde_json::json!({"x": "12"}),
            serde_json::json!([]),
        ] {
            assert!(
                matches!(
                    index_amounts_from_json(&bad, "collateral"),
                    Err(StoreError::Json { .. })
                ),
                "{bad} should not decode"
            );
        }
    }

    #[test]
    fn a_missing_or_unparseable_decimal_is_an_error() {
        assert!(matches!(
            decimal(None, "health_factor"),
            Err(StoreError::Decimal { .. })
        ));
        assert!(matches!(
            decimal(Some("1.5"), "health_factor"),
            Err(StoreError::Decimal { .. })
        ));
    }

    fn user(account: &str, health_factor: i128, updated_ledger: u32) -> TrackedUser {
        let mut collateral = BTreeMap::new();
        collateral.insert(0_u32, 1_000_000_i128);
        let mut liabilities = BTreeMap::new();
        liabilities.insert(1_u32, 500_000_i128);
        TrackedUser {
            pool: POOL.to_string(),
            account: account.to_string(),
            health_factor: Some(health_factor),
            collateral,
            liabilities,
            updated_ledger,
            recheck_ledger: None,
        }
    }

    fn tracked(pool: &str, account: &str, updated_ledger: u32) -> TrackedUser {
        let mut row = user(account, 10_000_000, updated_ledger);
        row.pool = pool.to_string();
        row.collateral = BTreeMap::from([(0_u32, 10_000_000_000_i128)]);
        row.liabilities = BTreeMap::from([(1_u32, 1_000_000_000_i128)]);
        row
    }

    /// A NULL health factor means "could not be valued at `updated_ledger`",
    /// never zero, and survives a write and a read as `None`.
    #[sqlx::test(migrations = "./migrations")]
    async fn an_unvalued_health_factor_round_trips_as_none(db: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        let mut user = tracked("POOL", "UNVALUED", 7);
        user.health_factor = None;
        store.upsert_user(&user).await.expect("upsert");
        let row = store
            .user("POOL", "UNVALUED")
            .await
            .expect("read")
            .expect("row");
        assert_eq!(row.health_factor, None);
        assert_eq!(row.collateral, user.collateral);
        assert_eq!(row.liabilities, user.liabilities);
        Ok(())
    }

    /// The full scan's query never selects an unvalued row: `NULL < x` is
    /// not true in SQL, and the recheck flag covers that row instead.
    #[sqlx::test(migrations = "./migrations")]
    async fn users_below_health_skips_an_unvalued_row(db: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        let mut valued = tracked("POOL", "VALUED", 7);
        valued.health_factor = Some(9_000_000);
        let mut unvalued = tracked("POOL", "UNVALUED", 7);
        unvalued.health_factor = None;
        store.upsert_user(&valued).await.expect("upsert");
        store.upsert_user(&unvalued).await.expect("upsert");
        let rows = store
            .users_below_health("POOL", 15_000_000, 10, None)
            .await
            .expect("query");
        let accounts: Vec<&str> = rows.iter().map(|row| row.account.as_str()).collect();
        assert_eq!(accounts, vec!["VALUED"]);
        Ok(())
    }

    /// The stale pass selects an unvalued row on every tick, whatever its
    /// `updated_ledger`, oldest first alongside the stale ones; the batch
    /// limit still holds.
    #[sqlx::test(migrations = "./migrations")]
    async fn users_stale_returns_unvalued_rows_whatever_their_ledger(
        db: sqlx::PgPool,
    ) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        let mut fresh_unvalued = tracked("POOL", "FRESH_UNVALUED", 100);
        fresh_unvalued.health_factor = None;
        let mut fresh_valued = tracked("POOL", "FRESH_VALUED", 100);
        fresh_valued.health_factor = Some(12_000_000);
        let mut old_valued = tracked("POOL", "OLD_VALUED", 5);
        old_valued.health_factor = Some(12_000_000);
        for user in [&fresh_unvalued, &fresh_valued, &old_valued] {
            store.upsert_user(user).await.expect("upsert");
        }
        let rows = store.users_stale("POOL", 50, 10).await.expect("query");
        let mut accounts: Vec<&str> = rows.iter().map(|row| row.account.as_str()).collect();
        accounts.sort_unstable();
        assert_eq!(accounts, vec!["FRESH_UNVALUED", "OLD_VALUED"]);
        let limited = store.users_stale("POOL", 50, 1).await.expect("query");
        assert_eq!(limited.len(), 1);
        Ok(())
    }

    /// `count_unvalued` counts only the asked pool's NULL rows.
    #[sqlx::test(migrations = "./migrations")]
    async fn count_unvalued_counts_only_this_pools_null_rows(db: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        let mut a = tracked("POOL", "A", 7);
        a.health_factor = None;
        let mut b = tracked("POOL", "B", 7);
        b.health_factor = Some(9_000_000);
        let mut c = tracked("OTHER", "C", 7);
        c.health_factor = None;
        for user in [&a, &b, &c] {
            store.upsert_user(user).await.expect("upsert");
        }
        assert_eq!(store.count_unvalued("POOL").await.expect("count"), 1);
        assert_eq!(store.count_unvalued("OTHER").await.expect("count"), 1);
        Ok(())
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn a_user_round_trips_and_upsert_replaces(pool: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(pool);
        assert_eq!(store.user(POOL, USER).await.expect("read"), None);

        let mut tracked = user(USER, 10_070_767, 64_291_297);
        store.upsert_user(&tracked).await.expect("insert");
        assert_eq!(
            store.user(POOL, USER).await.expect("read"),
            Some(tracked.clone())
        );
        assert_eq!(store.count_users(POOL).await.expect("count"), 1);

        tracked.health_factor = Some(9_500_000);
        tracked.updated_ledger = 64_291_400;
        tracked.liabilities.insert(2_u32, 7_i128);
        store.upsert_user(&tracked).await.expect("update");
        assert_eq!(store.user(POOL, USER).await.expect("read"), Some(tracked));
        assert_eq!(store.count_users(POOL).await.expect("count"), 1);
        Ok(())
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn deleting_reports_whether_a_row_went_away(pool: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(pool);
        store
            .upsert_user(&user(USER, 10_070_767, 1))
            .await
            .expect("insert");
        assert!(store.delete_user(POOL, USER).await.expect("delete"));
        assert!(!store.delete_user(POOL, USER).await.expect("delete again"));
        assert_eq!(store.count_users(POOL).await.expect("count"), 0);
        Ok(())
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn the_unhealthiest_users_come_back_first_and_the_threshold_excludes(
        pool: sqlx::PgPool,
    ) -> sqlx::Result<()> {
        let store = Store::from_pool(pool);
        store
            .upsert_user(&user(USER, 9_000_000, 1))
            .await
            .expect("a");
        store
            .upsert_user(&user(FILLER, 8_000_000, 1))
            .await
            .expect("b");
        store
            .upsert_user(&user("GHEALTHY", 30_000_000, 1))
            .await
            .expect("c");

        let scanned = store
            .users_below_health(POOL, 12_000_000, 10, None)
            .await
            .expect("scan");
        let accounts: Vec<&str> = scanned.iter().map(|u| u.account.as_str()).collect();
        assert_eq!(accounts, [FILLER, USER], "ascending by health factor");

        assert_eq!(
            store
                .users_below_health(POOL, 12_000_000, 1, None)
                .await
                .expect("limit")
                .len(),
            1
        );
        assert!(store
            .users_below_health("COTHER", 12_000_000, 10, None)
            .await
            .expect("other")
            .is_empty());
        // The threshold is exclusive: a user exactly at it is healthy enough.
        assert!(store
            .users_below_health(POOL, 8_000_000, 10, None)
            .await
            .expect("exact")
            .is_empty());
        Ok(())
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn stale_users_come_back_oldest_first(pool: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(pool);
        store
            .upsert_user(&user(USER, 10_000_000, 100))
            .await
            .expect("a");
        store
            .upsert_user(&user(FILLER, 10_000_000, 50))
            .await
            .expect("b");
        store
            .upsert_user(&user("GFRESH", 10_000_000, 900))
            .await
            .expect("c");

        let stale = store.users_stale(POOL, 500, 10).await.expect("stale");
        let accounts: Vec<&str> = stale.iter().map(|u| u.account.as_str()).collect();
        assert_eq!(accounts, [FILLER, USER]);
        assert_eq!(
            store.users_stale(POOL, 500, 1).await.expect("limit").len(),
            1
        );
        Ok(())
    }

    fn auction(account: &str, start_ledger: u32) -> TrackedAuction {
        let mut bid = BTreeMap::new();
        bid.insert("CUSDC".to_string(), 1_000_i128);
        let mut lot = BTreeMap::new();
        lot.insert("CXLM".to_string(), 2_000_i128);
        TrackedAuction {
            pool: POOL.to_string(),
            account: account.to_string(),
            auction_type: AuctionType::UserLiquidation,
            start_ledger,
            fill_ledger: None,
            percent: None,
            bid,
            lot,
            updated_ledger: start_ledger,
        }
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn an_auction_round_trips_and_upsert_replaces(pool: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(pool);
        let kind = AuctionType::UserLiquidation;
        assert_eq!(store.auction(POOL, USER, kind).await.expect("read"), None);

        // Freshly opened: no fill plan yet, so `percent` is absent.
        let mut open = auction(USER, 64_291_297);
        store.upsert_auction(&open).await.expect("insert");
        assert_eq!(
            store.auction(POOL, USER, kind).await.expect("read"),
            Some(open.clone())
        );

        // The filler plans a fill ledger and a percent to fill.
        open.fill_ledger = Some(64_291_400);
        open.percent = Some(FillPercent::try_from(60).expect("60 is in range"));
        open.updated_ledger = 64_291_350;
        store.upsert_auction(&open).await.expect("update");
        assert_eq!(
            store.auction(POOL, USER, kind).await.expect("read"),
            Some(open)
        );
        Ok(())
    }

    /// The three auction types are separate rows for one account.
    #[sqlx::test(migrations = "./migrations")]
    async fn auction_types_do_not_collide(pool: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(pool);
        for kind in [
            AuctionType::UserLiquidation,
            AuctionType::BadDebt,
            AuctionType::Interest,
        ] {
            let mut row = auction(USER, 10);
            row.auction_type = kind;
            store.upsert_auction(&row).await.expect("insert");
        }
        assert_eq!(store.open_auctions(POOL).await.expect("list").len(), 3);
        assert!(store
            .delete_auction(POOL, USER, AuctionType::BadDebt)
            .await
            .expect("delete"));
        assert_eq!(store.open_auctions(POOL).await.expect("list").len(), 2);
        assert!(!store
            .delete_auction(POOL, USER, AuctionType::BadDebt)
            .await
            .expect("again"));
        Ok(())
    }

    /// Two auction types for one account in one ledger tie on the first
    /// two sort keys; the type breaks the tie, so the order is total.
    #[sqlx::test(migrations = "./migrations")]
    async fn two_auction_types_in_one_ledger_come_back_in_type_order(
        pool: sqlx::PgPool,
    ) -> sqlx::Result<()> {
        let store = Store::from_pool(pool);
        for kind in [AuctionType::Interest, AuctionType::UserLiquidation] {
            let mut row = auction(USER, 500);
            row.auction_type = kind;
            store.upsert_auction(&row).await.expect("insert");
        }
        let open = store.open_auctions(POOL).await.expect("list");
        let types: Vec<AuctionType> = open.iter().map(|a| a.auction_type).collect();
        assert_eq!(
            types,
            [AuctionType::UserLiquidation, AuctionType::Interest],
            "the type breaks a tie on start ledger and account"
        );

        // A typed read answers for the type asked for and `None` for the
        // one that is absent, even while another type's row exists.
        assert!(store
            .auction(POOL, USER, AuctionType::Interest)
            .await
            .expect("read")
            .is_some());
        assert_eq!(
            store
                .auction(POOL, USER, AuctionType::BadDebt)
                .await
                .expect("read"),
            None
        );
        Ok(())
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn open_auctions_come_back_in_start_order(pool: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(pool);
        store.upsert_auction(&auction(USER, 300)).await.expect("a");
        store
            .upsert_auction(&auction(FILLER, 100))
            .await
            .expect("b");
        let open = store.open_auctions(POOL).await.expect("list");
        let accounts: Vec<&str> = open.iter().map(|a| a.account.as_str()).collect();
        assert_eq!(accounts, [FILLER, USER]);
        assert!(store
            .open_auctions("COTHER")
            .await
            .expect("other")
            .is_empty());
        Ok(())
    }

    // The `auctions` table now has `CHECK` constraints mirroring both
    // guards below, so neither a raw `INSERT` nor `Store::upsert_auction`
    // (which only ever writes a valid `AuctionType`/`FillPercent`) can put a
    // corrupted row in the database for an integration test to read back.
    // These two tests exercise the guards directly instead.

    /// A discriminant the contract never emits cannot decode. `auction_type`
    /// is also the store's lookup key, so a row this corrupted is filtered
    /// out of a typed `Store::auction` lookup by SQL before decoding ever
    /// runs: only `Store::open_auctions`, which decodes every row of a
    /// pool, ever calls this on such a row.
    #[test]
    fn auction_type_from_code_rejects_a_discriminant_the_contract_never_emits() {
        assert!(matches!(
            auction_type_from_code(7),
            Err(StoreError::Decimal {
                column: "auction_type",
                ..
            })
        ));
    }

    /// A percent outside 1 to 100 cannot decode. Unlike `auction_type`,
    /// `percent` is not part of the lookup key, so a corrupted percent
    /// would be decoded by both `Store::auction` and `Store::open_auctions`
    /// alike.
    #[test]
    fn percent_from_code_rejects_a_value_outside_one_to_a_hundred() {
        assert!(matches!(
            percent_from_code(200),
            Err(StoreError::Decimal {
                column: "percent",
                ..
            })
        ));
    }

    /// The scan walks every page: the keyset continues after the last row of
    /// the previous page, so a user below the threshold cannot be hidden by a
    /// limit. Ordering is `(health_factor, account)` — the index's own order —
    /// and two users sharing a health factor are separated by the account.
    #[sqlx::test(migrations = "./migrations")]
    async fn users_below_health_pages_through_every_user(db: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        for (account, health) in [
            ("A", 1_000_000),
            ("B", 2_000_000),
            ("C", 2_000_000),
            ("D", 3_000_000),
        ] {
            store
                .upsert_user(&TrackedUser {
                    pool: POOL.to_string(),
                    account: account.to_string(),
                    health_factor: Some(health),
                    collateral: BTreeMap::new(),
                    liabilities: BTreeMap::from([(0, 1)]),
                    updated_ledger: 10,
                    recheck_ledger: None,
                })
                .await
                .expect("upsert");
        }

        let mut seen = Vec::new();
        let mut after: Option<(i128, String)> = None;
        loop {
            let page = store
                .users_below_health(
                    POOL,
                    5_000_000,
                    2,
                    after.as_ref().map(|(hf, account)| (*hf, account.as_str())),
                )
                .await
                .expect("page");
            if page.is_empty() {
                break;
            }
            if let Some(last) = page.last() {
                let Some(health) = last.health_factor else {
                    break;
                };
                after = Some((health, last.account.clone()));
            }
            seen.extend(page.into_iter().map(|user| user.account));
        }
        assert_eq!(
            seen,
            vec!["A", "B", "C", "D"],
            "every user, in health then account order"
        );
        Ok(())
    }

    /// A flag survives the process: it is a column on the row, and clearing it
    /// is conditional on the ledger it was set at, so a flag raised again while
    /// the auctioneer was deciding is not cleared by that decision.
    #[sqlx::test(migrations = "./migrations")]
    async fn a_recheck_flag_is_durable_and_clears_only_the_flag_it_saw(
        db: sqlx::PgPool,
    ) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        store
            .upsert_user(&TrackedUser {
                pool: POOL.to_string(),
                account: USER.to_string(),
                health_factor: Some(9_000_000),
                collateral: BTreeMap::new(),
                liabilities: BTreeMap::from([(0, 1)]),
                updated_ledger: 10,
                recheck_ledger: None,
            })
            .await
            .expect("upsert");

        assert!(
            store
                .users_needing_recheck(POOL, 10)
                .await
                .expect("read")
                .is_empty(),
            "a fresh row is not flagged"
        );

        store.flag_recheck(POOL, USER, 100).await.expect("flag");
        let flagged = store.users_needing_recheck(POOL, 10).await.expect("read");
        assert_eq!(flagged.len(), 1);
        assert_eq!(flagged[0].account, USER);
        assert_eq!(flagged[0].recheck_ledger, Some(100));

        // A newer flag arrives while the auctioneer is deciding on the old one.
        store.flag_recheck(POOL, USER, 200).await.expect("reflag");
        assert!(
            !store
                .clear_recheck(POOL, USER, 100)
                .await
                .expect("stale clear"),
            "clearing the flag it saw must not clear a newer one"
        );
        assert_eq!(
            store
                .users_needing_recheck(POOL, 10)
                .await
                .expect("read")
                .len(),
            1,
            "the newer flag stands"
        );

        assert!(store.clear_recheck(POOL, USER, 200).await.expect("clear"));
        assert!(store
            .users_needing_recheck(POOL, 10)
            .await
            .expect("read")
            .is_empty());
        Ok(())
    }

    /// `flag_recheck` only ever moves the column forward: a later call with
    /// a *lower* ledger than what is already stored must not move it back.
    /// This is the one place the invariant `move_flag_forward` in
    /// `service.rs` relies on actually lives — pinning it here catches a
    /// regression to a plain assignment, which the durability test above
    /// would not, since that test only ever raises. `GREATEST` ignoring a
    /// `NULL` argument is the other half a reader will doubt, so this also
    /// checks that flagging a never-flagged row still raises it.
    #[sqlx::test(migrations = "./migrations")]
    async fn flag_recheck_never_lowers_the_stored_ledger(db: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        store
            .upsert_user(&TrackedUser {
                pool: POOL.to_string(),
                account: USER.to_string(),
                health_factor: Some(9_000_000),
                collateral: BTreeMap::new(),
                liabilities: BTreeMap::from([(0, 1)]),
                updated_ledger: 10,
                recheck_ledger: None,
            })
            .await
            .expect("upsert");

        // Raising a flag on a never-flagged row (recheck_ledger IS NULL)
        // still sets it, because GREATEST ignores a null argument.
        store.flag_recheck(POOL, USER, 100).await.expect("raise");
        assert_eq!(
            store
                .user(POOL, USER)
                .await
                .expect("read")
                .and_then(|user| user.recheck_ledger),
            Some(100),
            "GREATEST(NULL, 100) must raise the flag, not stay null"
        );

        // A stale writer (e.g. this pass's own belt-and-braces re-flag)
        // calls in with a ledger older than one a concurrent task already
        // stored. The stored value must not move backwards.
        store
            .flag_recheck(POOL, USER, 50)
            .await
            .expect("stale write");
        assert_eq!(
            store
                .user(POOL, USER)
                .await
                .expect("read")
                .and_then(|user| user.recheck_ledger),
            Some(100),
            "a lower ledger must never overwrite a higher stored flag"
        );

        // A genuinely newer flag still moves it forward.
        store
            .flag_recheck(POOL, USER, 150)
            .await
            .expect("newer write");
        assert_eq!(
            store
                .user(POOL, USER)
                .await
                .expect("read")
                .and_then(|user| user.recheck_ledger),
            Some(150),
            "a higher ledger still moves the flag forward"
        );
        Ok(())
    }

    /// The flag is a property of the row, not of the query that happens to
    /// have asked for it: `Store::user` must report it exactly as
    /// `Store::users_needing_recheck` does, so a caller that reads a single
    /// borrower cannot mistake a flagged row for an unflagged one.
    #[sqlx::test(migrations = "./migrations")]
    async fn a_flag_set_on_a_user_is_visible_through_store_user_too(
        db: sqlx::PgPool,
    ) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        store
            .upsert_user(&TrackedUser {
                pool: POOL.to_string(),
                account: USER.to_string(),
                health_factor: Some(9_000_000),
                collateral: BTreeMap::new(),
                liabilities: BTreeMap::from([(0, 1)]),
                updated_ledger: 10,
                recheck_ledger: None,
            })
            .await
            .expect("upsert");
        assert_eq!(
            store
                .user(POOL, USER)
                .await
                .expect("read")
                .and_then(|user| user.recheck_ledger),
            None,
            "an unflagged row reads back with no flag"
        );

        store.flag_recheck(POOL, USER, 100).await.expect("flag");
        let read_back = store
            .user(POOL, USER)
            .await
            .expect("read")
            .expect("row exists");
        assert_eq!(
            read_back.recheck_ledger,
            Some(100),
            "the flag is visible through a single-user read, not only through the queue"
        );
        Ok(())
    }

    /// An upsert must not clear a pending flag: the tracker rewrites the row
    /// whenever it refreshes a user, and the auctioneer's work is not that
    /// refresh's to discard.
    #[sqlx::test(migrations = "./migrations")]
    async fn refreshing_a_user_leaves_its_recheck_flag_alone(db: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        let user = TrackedUser {
            pool: POOL.to_string(),
            account: USER.to_string(),
            health_factor: Some(9_000_000),
            collateral: BTreeMap::new(),
            liabilities: BTreeMap::from([(0, 1)]),
            updated_ledger: 10,
            recheck_ledger: None,
        };
        store.upsert_user(&user).await.expect("upsert");
        store.flag_recheck(POOL, USER, 100).await.expect("flag");
        store
            .upsert_user(&TrackedUser {
                updated_ledger: 20,
                ..user
            })
            .await
            .expect("re-upsert");
        assert_eq!(
            store
                .users_needing_recheck(POOL, 10)
                .await
                .expect("read")
                .len(),
            1,
            "the refresh rewrote the row without dropping the flag"
        );
        Ok(())
    }

    /// The pinning assertion for `flag_exposed_to`: a borrower holding the
    /// queried reserve only on the *other* side must never be flagged. A
    /// statement that selected by index alone and ignored `side` entirely
    /// would still pass a check that only asserted the right users were
    /// flagged — it takes a borrower on the wrong side to catch that.
    /// Pool scoping and the monotonic `GREATEST` write are pinned here too.
    #[sqlx::test(migrations = "./migrations")]
    async fn flag_exposed_to_flags_by_side_and_index(db: sqlx::PgPool) -> sqlx::Result<()> {
        const HOLDS_COLLATERAL: &str = "GCOLLATERALHOLDER";
        const HOLDS_LIABILITY: &str = "GLIABILITYHOLDER";
        const OTHER_RESERVE: &str = "GOTHERRESERVEHOLDER";
        let store = Store::from_pool(db);

        // Reserve 3 as collateral only.
        store
            .upsert_user(&TrackedUser {
                pool: POOL.to_string(),
                account: HOLDS_COLLATERAL.to_string(),
                health_factor: Some(10_000_000),
                collateral: BTreeMap::from([(3, 1_000_000)]),
                liabilities: BTreeMap::new(),
                updated_ledger: 10,
                recheck_ledger: None,
            })
            .await
            .expect("upsert collateral holder");
        // Reserve 3 as a liability only — the case that pins `side`.
        store
            .upsert_user(&TrackedUser {
                pool: POOL.to_string(),
                account: HOLDS_LIABILITY.to_string(),
                health_factor: Some(10_000_000),
                collateral: BTreeMap::new(),
                liabilities: BTreeMap::from([(3, 1_000_000)]),
                updated_ledger: 10,
                recheck_ledger: None,
            })
            .await
            .expect("upsert liability holder");
        // A different reserve entirely, on both sides: must never come back
        // for either query.
        store
            .upsert_user(&TrackedUser {
                pool: POOL.to_string(),
                account: OTHER_RESERVE.to_string(),
                health_factor: Some(10_000_000),
                collateral: BTreeMap::from([(9, 1)]),
                liabilities: BTreeMap::from([(9, 1)]),
                updated_ledger: 10,
                recheck_ledger: None,
            })
            .await
            .expect("upsert unrelated holder");

        let flagged = store
            .flag_exposed_to(POOL, 3, Side::Collateral, 500)
            .await
            .expect("collateral flagging");
        assert_eq!(flagged, 1, "one borrower holds reserve 3 as collateral");
        assert_eq!(
            store
                .user(POOL, HOLDS_COLLATERAL)
                .await
                .expect("read")
                .and_then(|user| user.recheck_ledger),
            Some(500)
        );
        for untouched in [HOLDS_LIABILITY, OTHER_RESERVE] {
            assert_eq!(
                store
                    .user(POOL, untouched)
                    .await
                    .expect("read")
                    .and_then(|user| user.recheck_ledger),
                None,
                "{untouched} holds reserve 3 as a liability or not at all, so the \
                 collateral side must not flag it"
            );
        }

        let flagged = store
            .flag_exposed_to(POOL, 3, Side::Liability, 600)
            .await
            .expect("liability flagging");
        assert_eq!(flagged, 1, "one borrower holds reserve 3 as a liability");
        assert_eq!(
            store
                .user(POOL, HOLDS_LIABILITY)
                .await
                .expect("read")
                .and_then(|user| user.recheck_ledger),
            Some(600)
        );
        assert_eq!(
            store
                .user(POOL, HOLDS_COLLATERAL)
                .await
                .expect("read")
                .and_then(|user| user.recheck_ledger),
            Some(500),
            "the liability side must not touch the collateral holder's flag"
        );

        // The write is `flag_recheck`'s, so an older ledger cannot lower a
        // flag another task already raised.
        store
            .flag_exposed_to(POOL, 3, Side::Collateral, 400)
            .await
            .expect("an older flagging");
        assert_eq!(
            store
                .user(POOL, HOLDS_COLLATERAL)
                .await
                .expect("read")
                .and_then(|user| user.recheck_ledger),
            Some(500),
            "GREATEST keeps the newer flag"
        );

        assert_eq!(
            store
                .flag_exposed_to("COTHER", 3, Side::Collateral, 700)
                .await
                .expect("other pool"),
            0,
            "another pool's borrowers are not this pool's exposure"
        );
        Ok(())
    }

    /// A creation is recorded whether or not it was sent, because the audit
    /// exists to say what the bot decided, and in dry-run the decision is all
    /// there is. A bad-debt creation carries no percent.
    #[sqlx::test(migrations = "./migrations")]
    async fn a_dry_run_creation_is_recorded_with_no_hash(db: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        let id = store
            .record_creation(&CreationRecord {
                kind: CreationKind::Auction,
                pool: POOL.to_string(),
                account: USER.to_string(),
                percent: Some(FillPercent::try_from(42).expect("percent")),
                bid: vec!["USDC".to_string()],
                lot: vec!["XLM".to_string()],
                ledger: 64_271_340,
                dry_run: true,
                tx_hash: None,
            })
            .await
            .expect("record");
        assert!(id > 0, "the row is identified by its serial");

        let bad_debt = store
            .record_creation(&CreationRecord {
                kind: CreationKind::BadDebt,
                pool: POOL.to_string(),
                account: USER.to_string(),
                percent: None,
                bid: Vec::new(),
                lot: Vec::new(),
                ledger: 64_271_341,
                dry_run: false,
                tx_hash: Some("ab".repeat(32)),
            })
            .await
            .expect("record bad debt");
        assert!(bad_debt > id, "the serial advances");
        Ok(())
    }

    /// The two-step audit: the row is written before the submission, and
    /// the hash is attached once there is one. A row that never gets its
    /// second write stays as `dry_run = false` with no hash — a submission
    /// this bot did not see the end of, which is what the audit must be
    /// able to say.
    #[sqlx::test(migrations = "./migrations")]
    async fn a_creations_transaction_hash_is_attached_after_the_fact(
        db: sqlx::PgPool,
    ) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        let id = store
            .record_creation(&CreationRecord {
                kind: CreationKind::Auction,
                pool: POOL.to_string(),
                account: USER.to_string(),
                percent: Some(FillPercent::try_from(42).expect("percent")),
                bid: vec!["USDC".to_string()],
                lot: vec!["XLM".to_string()],
                ledger: 64_271_340,
                dry_run: false,
                tx_hash: None,
            })
            .await
            .expect("record");
        let before = sqlx::query!("SELECT tx_hash FROM creations WHERE id = $1", id)
            .fetch_one(store.pool())
            .await
            .expect("the row exists before the submission");
        assert!(
            before.tx_hash.is_none(),
            "the row is written before there is a transaction to name"
        );

        let hash = "cd".repeat(32);
        assert!(
            store
                .attach_creation_tx(id, &hash)
                .await
                .expect("attach the hash"),
            "the row this bot just wrote is the one updated"
        );
        let after = sqlx::query!("SELECT tx_hash FROM creations WHERE id = $1", id)
            .fetch_one(store.pool())
            .await
            .expect("the row still exists");
        assert_eq!(after.tx_hash, Some(hash));

        assert!(
            !store
                .attach_creation_tx(id + 1_000, "ef".repeat(32).as_str())
                .await
                .expect("a missing row is not an error"),
            "no row, no update — and not a failure either"
        );
        assert!(
            !store
                .attach_creation_tx(id, "ef".repeat(32).as_str())
                .await
                .expect("a repeated attachment is not an error"),
            "a row that already names a transaction keeps it"
        );
        let kept = sqlx::query!("SELECT tx_hash FROM creations WHERE id = $1", id)
            .fetch_one(store.pool())
            .await
            .expect("the row still exists");
        assert_eq!(kept.tx_hash, Some("cd".repeat(32)));
        Ok(())
    }

    fn sample_fill() -> FillRecord {
        FillRecord {
            pool: POOL.to_string(),
            account: USER.to_string(),
            auction_type: AuctionType::UserLiquidation,
            fill_ledger: 64_271_400,
            percent: FillPercent::try_from(80).unwrap(),
            bid: BTreeMap::from([("CBID".to_string(), i128::MAX)]),
            lot: BTreeMap::from([("CLOT".to_string(), 12)]),
            bid_asset: Some("CBID".to_string()),
            // Beyond bigint, which is why the column is numeric.
            bid_value: 10_i128.pow(30),
            lot_value: 10_i128.pow(30) + 7,
            // A force_fill pool can fill at a loss; the column must hold it.
            est_profit: -5,
            dry_run: true,
        }
    }

    /// Every column round-trips exactly, i128s included.
    #[sqlx::test(migrations = "./migrations")]
    async fn a_fill_is_recorded_with_every_column(db: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        let id = store.record_fill(&sample_fill()).await.expect("record");
        let row = sqlx::query!(
            r#"SELECT tx_hash, auction_type, fill_ledger, percent, bid, lot,
                      bid_value::text AS "bid_value!", lot_value::text AS "lot_value!",
                      est_profit::text AS "est_profit!", dry_run
               FROM fills WHERE id = $1"#,
            id
        )
        .fetch_one(store.pool())
        .await?;
        assert_eq!(row.tx_hash, None, "recorded before anything is sent");
        assert_eq!(
            (row.auction_type, row.fill_ledger, row.percent),
            (0, 64_271_400, 80)
        );
        assert_eq!(row.bid["CBID"], serde_json::json!(i128::MAX.to_string()));
        assert_eq!(row.bid_value, 10_i128.pow(30).to_string());
        assert_eq!(row.lot_value, (10_i128.pow(30) + 7).to_string());
        assert_eq!(row.est_profit, "-5");
        assert!(row.dry_run);
        Ok(())
    }

    /// The hash is a second write; a missing row is `false`, not an error,
    /// and so is a row that already names a transaction: the audit keeps
    /// the first hash and status it was given, whatever a repeated
    /// completion says.
    #[sqlx::test(migrations = "./migrations")]
    async fn a_fills_transaction_is_attached_once_it_has_one(db: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        let id = store.record_fill(&sample_fill()).await.expect("record");
        assert!(store
            .attach_fill_tx(id, &"ab".repeat(32), "succeeded")
            .await
            .expect("attach"));
        assert!(!store
            .attach_fill_tx(id + 1, &"cd".repeat(32), "succeeded")
            .await
            .expect("attach"));
        assert!(
            !store
                .attach_fill_tx(id, &"ef".repeat(32), "failed")
                .await
                .expect("attach again"),
            "a second attachment is refused, not applied"
        );
        let row = sqlx::query!("SELECT tx_hash, tx_status FROM fills WHERE id = $1", id)
            .fetch_one(store.pool())
            .await?;
        assert_eq!(row.tx_hash, Some("ab".repeat(32)), "the first hash stands");
        assert_eq!(row.tx_status.as_deref(), Some("succeeded"));
        Ok(())
    }

    /// One transaction is one fill: the column is unique.
    #[sqlx::test(migrations = "./migrations")]
    async fn two_fills_cannot_share_a_transaction(db: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        let first = store.record_fill(&sample_fill()).await.expect("record");
        let second = store.record_fill(&sample_fill()).await.expect("record");
        assert!(store
            .attach_fill_tx(first, &"ab".repeat(32), "succeeded")
            .await
            .expect("attach"));
        assert!(store
            .attach_fill_tx(second, &"ab".repeat(32), "succeeded")
            .await
            .is_err());
        Ok(())
    }

    /// The plan is the filler's two columns and nothing else: the tracker's
    /// `bid`, `lot` and `start_ledger` are untouched, `None` clears the plan,
    /// and a row that has gone is `false`.
    #[sqlx::test(migrations = "./migrations")]
    async fn a_fill_plan_is_written_onto_its_auction_and_cleared(
        db: sqlx::PgPool,
    ) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        let auction = TrackedAuction {
            pool: POOL.to_string(),
            account: USER.to_string(),
            auction_type: AuctionType::UserLiquidation,
            start_ledger: 100,
            fill_ledger: None,
            percent: None,
            bid: BTreeMap::from([("CBID".to_string(), 5)]),
            lot: BTreeMap::from([("CLOT".to_string(), 9)]),
            updated_ledger: 101,
        };
        store.upsert_auction(&auction).await.expect("upsert");
        let percent = FillPercent::try_from(80).unwrap();
        assert!(store
            .set_fill_plan(
                POOL,
                USER,
                AuctionType::UserLiquidation,
                Some((310, percent))
            )
            .await
            .expect("plan"));
        let planned = store
            .auction(POOL, USER, AuctionType::UserLiquidation)
            .await
            .expect("read")
            .expect("row");
        assert_eq!(
            (planned.fill_ledger, planned.percent),
            (Some(310), Some(percent))
        );
        assert_eq!(
            TrackedAuction {
                fill_ledger: None,
                percent: None,
                ..planned
            },
            auction,
            "only the plan columns moved"
        );
        assert!(store
            .set_fill_plan(POOL, USER, AuctionType::UserLiquidation, None)
            .await
            .expect("clear"));
        let cleared = store
            .auction(POOL, USER, AuctionType::UserLiquidation)
            .await
            .expect("read")
            .expect("row");
        assert_eq!((cleared.fill_ledger, cleared.percent), (None, None));
        store
            .delete_auction(POOL, USER, AuctionType::UserLiquidation)
            .await
            .expect("delete");
        assert!(!store
            .set_fill_plan(POOL, USER, AuctionType::UserLiquidation, None)
            .await
            .expect("gone"));
        Ok(())
    }

    /// A live swap is claimed once. A second claim does nothing, and a claim
    /// that was failed closed cannot be released back to pending.
    #[sqlx::test(migrations = "./migrations")]
    async fn a_swap_claim_is_not_repeated(db: sqlx::PgPool) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        let mut live = sample_fill();
        live.dry_run = false;
        let id = store.record_fill(&live).await.expect("record");
        let key = "ab".repeat(32);
        assert!(store
            .attach_fill_tx(id, &key, "succeeded")
            .await
            .expect("attach"));
        store
            .insert_swaps(&[NewSwap {
                fill_key: key.clone(),
                pool: POOL.to_string(),
                asset_in: "CLOT".to_string(),
                asset_out: "CBID".to_string(),
                b_tokens: 12,
                dry_run: false,
                status: "pending".to_string(),
                detail: None,
            }])
            .await
            .expect("insert");
        assert!(
            store
                .fills_awaiting_swap(false)
                .await
                .expect("scan")
                .is_empty(),
            "a recorded swap is not discovered again"
        );
        assert_eq!(
            store.claim_swap(&key, "CLOT").await.expect("claim"),
            Some(1)
        );
        assert_eq!(store.claim_swap(&key, "CLOT").await.expect("again"), None);
        assert!(store
            .pending_swaps(false)
            .await
            .expect("pending")
            .is_empty());
        store
            .finish_swap(&key, "CLOT", "failed", None, "outcome was never recorded")
            .await
            .expect("fail closed");
        store
            .release_swap(&key, "CLOT", "would retry", false)
            .await
            .expect("release of a failed row");
        assert_eq!(
            store
                .claim_swap(&key, "CLOT")
                .await
                .expect("still not pending"),
            None
        );
        let status = sqlx::query_scalar!("SELECT status FROM swaps WHERE fill_key = $1", key)
            .fetch_one(store.pool())
            .await
            .expect("status");
        assert_eq!(status, "failed");
        Ok(())
    }

    /// Live discovery only sees live fills whose transaction landed with
    /// `tx_status = 'succeeded'`; dry-run discovery only sees dry-run fills;
    /// pending rows are partitioned by `dry_run`; and a dry-run swap cannot be
    /// claimed for submission.
    #[sqlx::test(migrations = "./migrations")]
    async fn swap_discovery_and_claims_isolate_modes_and_require_succeeded_fills(
        db: sqlx::PgPool,
    ) -> sqlx::Result<()> {
        let store = Store::from_pool(db);
        let dry_id = store.record_fill(&sample_fill()).await.expect("dry");

        let mut live_fill = sample_fill();
        live_fill.dry_run = false;
        let ok_id = store.record_fill(&live_fill).await.expect("ok");
        store
            .attach_fill_tx(ok_id, &"11".repeat(32), "succeeded")
            .await
            .expect("attach ok");
        let failed_id = store.record_fill(&live_fill).await.expect("failed");
        store
            .attach_fill_tx(failed_id, &"22".repeat(32), "failed")
            .await
            .expect("attach failed");
        let expired_id = store.record_fill(&live_fill).await.expect("expired");
        store
            .attach_fill_tx(expired_id, &"33".repeat(32), "expired")
            .await
            .expect("attach expired");
        let unknown_id = store.record_fill(&live_fill).await.expect("unknown");
        store
            .attach_fill_tx(unknown_id, &"44".repeat(32), "unknown")
            .await
            .expect("attach unknown");
        let legacy_id = store.record_fill(&live_fill).await.expect("legacy");
        sqlx::query!(
            "UPDATE fills SET tx_hash = $2 WHERE id = $1",
            legacy_id,
            "55".repeat(32),
        )
        .execute(store.pool())
        .await?;
        let _unattached_id = store.record_fill(&live_fill).await.expect("unattached");

        let live_discovered = store.fills_awaiting_swap(false).await.expect("live scan");
        assert_eq!(live_discovered.len(), 1);
        assert_eq!(live_discovered[0].id, ok_id);
        assert!(!live_discovered[0].dry_run);

        let dry_discovered = store.fills_awaiting_swap(true).await.expect("dry scan");
        assert_eq!(dry_discovered.len(), 1);
        assert_eq!(dry_discovered[0].id, dry_id);
        assert!(dry_discovered[0].dry_run);

        store
            .insert_swaps(&[
                NewSwap {
                    fill_key: format!("dry-run:{dry_id}"),
                    pool: POOL.to_string(),
                    asset_in: "CLOT".to_string(),
                    asset_out: "CBID".to_string(),
                    b_tokens: 12,
                    dry_run: true,
                    status: "pending".to_string(),
                    detail: None,
                },
                NewSwap {
                    fill_key: "11".repeat(32),
                    pool: POOL.to_string(),
                    asset_in: "CLOT".to_string(),
                    asset_out: "CBID".to_string(),
                    b_tokens: 12,
                    dry_run: false,
                    status: "pending".to_string(),
                    detail: None,
                },
            ])
            .await
            .expect("insert swaps");

        let live_pending = store.pending_swaps(false).await.expect("live pending");
        assert_eq!(live_pending.len(), 1);
        assert_eq!(live_pending[0].fill_key, "11".repeat(32));

        let dry_pending = store.pending_swaps(true).await.expect("dry pending");
        assert_eq!(dry_pending.len(), 1);
        assert_eq!(dry_pending[0].fill_key, format!("dry-run:{dry_id}"));

        assert_eq!(
            store
                .claim_swap(&format!("dry-run:{dry_id}"), "CLOT")
                .await
                .expect("claim dry-run refused"),
            None
        );
        Ok(())
    }
}
