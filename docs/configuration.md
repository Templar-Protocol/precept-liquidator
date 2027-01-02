# Configuration reference

`.env.example` is the copy-paste starting point: every variable this bot
reads, in the order a fresh deployment is likely to touch them, each with a
one-line comment. This document is the reference underneath it — every
variable's exact default, the bound its parser enforces, and what a startup
error naming it means. Read `.env.example` to get running; read this when a
value it suggests is not the one you want, or when the bot refuses to start
and you need to know why.

Some of these settings change what the bot does with funds it controls, not
just how it logs or where it listens. `DRY_RUN` and the two signing keys
(§1, "Safety first"), the health-factor thresholds (each pool's
`min_health_factor` in §4, `LIQ_HF_THRESHOLD` and `SCAN_HF_THRESHOLD` in
§5, `HF_SAFETY_MULTIPLIER` in §7) and `TARGET_HF` (§6) are that group —
read their sections before changing any of them on a deployment that
holds a key.

Every variable here is read once, at startup, by `Args` (`src/config.rs`)
or, for the five secrets and `RUST_LOG`, straight from the process
environment. There is no reload: changing a value means restarting the
process. An empty string counts as unset everywhere a variable is
described below as optional — except `RUST_LOG`, where an empty value is
a filter with no directives and silences every log line.

## 1. Safety first

`DRY_RUN` defaults to `true`, and there is no other way to opt into live
trading than setting it to exactly `false`. The parser accepts only the
literal strings `true` and `false` — not `1`, `yes`, `on`, `TRUE`, or an
empty string — because every extra spelling is another way into live
trading, and the dangerous direction (a value silently read as `false`) is
the one that must be loud instead. The flag takes an optional value so it
also works as a bare command-line switch: `--dry-run` alone means `true`.

| Variable | Default | Constraint |
|---|---|---|
| `DRY_RUN` | `true` | Only `true` or `false` (exact match) parses. `false` requires `FILLER_SECRET_KEY` to be set. |
| `ALERT_ONLY` | `false` | Only `true` or `false`. `true` requires `DRY_RUN=true` and refuses `FILLER_SECRET_KEY` and `AUCTIONEER_SECRET_KEY`. The auctioneer, filler, unwind and submission queues are not started. A borrower at or below `LIQ_HF_THRESHOLD` raises `position_eligible`, and one above that and at or below a `LIQ_WARN_HF_THRESHOLD` tier raises `position_approaching`, through the existing notifier, in this mode, in `RUN_MODE=scan-once`, and in a normal run; a positive `ALERT_MIN_BORROW_USD` suppresses both when every liability is priced and total priced borrow is at or under the floor. The two kinds do not share a cooldown, and each warning tier has its own. |
| `FILLER_SECRET_KEY` | unset | Secret, read from the environment only — never a `clap` argument, so it never appears in argv. Parsed at startup whether or not it signs anything. |
| `AUCTIONEER_SECRET_KEY` | unset | Secret, same as above. Unset, the auctioneer signs with `FILLER_SECRET_KEY` instead, through the one submission queue that key needs. |
| `STARTUP_DELAY_LEDGERS` | `0` | Ledgers the chain must advance past the first tick a task sees before that task submits anything. The auctioneer and the filler each count their own. |

The two signing keys are read straight from the environment in
`src/main.rs`, never through `clap`, for the same reason `DATABASE_URL` and
`RPC_API_KEY` are: argv is world-readable (`/proc/<pid>/cmdline`, `ps`,
`docker inspect`), and a signing key is the one value in this bot's
configuration that must never appear there. Both are parsed whether or not
they end up signing anything — `SigningKeys::own_addresses` needs both
addresses regardless, because the auctioneer must refuse to build a
liquidation auction against either one, and an address the bot does not
recognize as its own is not a safety property at all.

Two rules bind the pair, both checked once both keys are parsed
(`Args::signing_keys`):

- **`DRY_RUN=false` requires `FILLER_SECRET_KEY`.** The filler signs fills
  with its own key only, never the auctioneer's, so an armed bot without
  it would create auctions and never fill one. The startup error text:
  `DRY_RUN=false needs FILLER_SECRET_KEY: live trading fills auctions, and
  the filler signs with its own key only`.
- **The two keys must not be the same key.** Two roles submitting through
  the one key would need two submission queues on it, which is exactly the
  sequence-number race `src/queue.rs` exists to make unreachable. Sharing
  one key across both roles is spelled by leaving `AUCTIONEER_SECRET_KEY`
  unset, not by setting both variables to the same value. The startup
  error text: `AUCTIONEER_SECRET_KEY and FILLER_SECRET_KEY are the same
  key: leave AUCTIONEER_SECRET_KEY unset and the auctioneer signs with the
  filler's key, through the one queue that key needs`.

`STARTUP_DELAY_LEDGERS` defaults to `0`, so each task may submit from the
first tick it sees. Inside the delay the auctioneer and the filler still
decide and plan, and send nothing. A tick is published only once a
poller has drained its events up to the chain head it read, so the count
starts at chain head. Its use is a rolling deploy that runs two revisions
at once: set above the old revision's shutdown drain, it keeps the new
revision from submitting while the old one still may. The drain is
measured in seconds and this in ledgers — see `docs/deploy.md`, "5. Arm
it", for the conversion.

## 2. Network and RPC

| Variable | Default | Constraint |
|---|---|---|
| `NETWORK` | unset | One of `mainnet` or `testnet`. Give this or `NETWORK_PASSPHRASE`, never both — `clap` refuses both being set at once. |
| `NETWORK_PASSPHRASE` | unset | The network passphrase directly, for any network `NETWORK` does not name. Exactly one of `NETWORK`/`NETWORK_PASSPHRASE` is required; neither set is a startup error (`NETWORK_PASSPHRASE or NETWORK is required`). |
| `RPC_URL` | unset | Required — `RPC_URL is required` if missing. Must carry no credential: a provider's key goes in `RPC_API_KEY` (see below). |
| `RPC_API_KEY` | unset | Secret, read from the environment only. Both this and `RPC_API_KEY_HEADER` or neither: one alone is a startup error. |
| `RPC_API_KEY_HEADER` | unset | The header name the key is sent under. Validated as a well-formed HTTP header name. |
| `BASE_FEE` | `5000` | Inclusion-fee floor for normal-priority transactions, in stroops. |
| `HIGH_FEE` | `10000` | Inclusion-fee floor for high-priority transactions, in stroops (see `HIGH_FEE_PROFIT_THRESHOLD` below). |
| `MAX_FEE_STROOPS` | `500000000` | Hard ceiling on total transaction fee (plain or CAP-15 `FeeBumpTransaction` outer fee) for escalated submissions, in stroops (default 50 XLM). Bounds surge-pricing griefing; must be at least `HIGH_FEE`. |
| `FEE_ESCALATION_FACTOR` | `4` | Multiplier applied per consecutive `TxOutcome::Expired` on an auction fill when escalating inclusion fees (capped by `MAX_FEE_STROOPS`). Range `1..=100`. |
| `CONFLICT_OUTBID_MARGIN` | `100000` | Per-operation inclusion-fee margin (stroops) added on top of an observed conflicting footprint-lock transaction's per-op bid. At least `1`. |
| `AUCTION_AGE_ALERT_LEDGERS` | `190` | Open user-liquidation auction age threshold (ledgers) above which a `High`-severity `auction_aging` alert fires (before block-200 bid decay). Range `1..=500`. |
| `FOOTPRINT_LOCK_MIN_INSTRUCTIONS` | `100000000` | Declared-instruction threshold above which a non-pool transaction declaring a monitored pool's `Auction` or `Positions` key in `footprint.read_write` triggers a `High`-severity `footprint_lock_detected` alert. At least `1`. |
| `TX_POLL_LEDGERS` | `3` | How many ledgers a submitted transaction stays valid and is polled for. At least 1, at most 100000. Tightened automatically to 1 ledger in the critical block 190–205 window or while fee escalation is active. |

`NETWORK=mainnet` resolves to `Public Global Stellar Network ; September
2015`; `NETWORK=testnet` resolves to `Test SDF Network ; September 2015`.
Anything else — a private or future network — needs its passphrase given
directly through `NETWORK_PASSPHRASE`.

`RPC_API_KEY` and `RPC_API_KEY_HEADER` pair the same way the two signing
keys do: `RPC_API_KEY_HEADER` set without `RPC_API_KEY` fails with
`RPC_API_KEY_HEADER is set but RPC_API_KEY is not`, and the reverse fails
with `RPC_API_KEY is set but RPC_API_KEY_HEADER is not`. `RPC_API_KEY`
itself is a secret and, like `DATABASE_URL` and `TELEGRAM_BOT_TOKEN`, is
read from the environment only — it is never a `clap` argument and never
appears in this bot's own argv.

`RPC_URL` is not a secret, and must not carry one: put no credential in
it, and give a keyed provider's key through `RPC_API_KEY` with
`RPC_API_KEY_HEADER` instead. The resolved-configuration line shows only
the URL's origin, and an RPC call that fails at the transport level (DNS,
TLS, a timeout) is logged, and reported through the poller's
`RpcFailing` notification, with the URL stripped from the error. But
nothing keeps `RPC_URL` off the command line, and a debug print of the RPC
client renders it in full, so a provider that only takes a key in its URL
cannot be used safely with this release.

## 3. Store

| Variable | Default | Constraint |
|---|---|---|
| `DATABASE_URL` | unset | Secret, read from the environment only. Required — `DATABASE_URL is required` if missing. |
| `DATABASE_MAX_CONNECTIONS` | `10` | At least 1, at most 100. |

`DATABASE_MAX_CONNECTIONS` must cover every task that queries Postgres
concurrently: one ledger poller per pool, the tracker, the auctioneer and
the filler — roughly `pools + 3`, and the default of `10` covers up to
seven pools. Sizing it below that does not deadlock; it times out
acquiring a connection, and every store error in this bot is fatal, so a
load spike becomes a process exit rather than a slowdown.

## 4. Pools

| Variable | Default | Constraint |
|---|---|---|
| `POOLS_FILE` | unset | Path to the pools file. Give this or `POOLS_TOML`, never both — `clap` refuses both being set. |
| `POOLS_TOML` | unset | The pools file's contents inline, for an environment with no volume to mount. Exactly one of `POOLS_FILE`/`POOLS_TOML` is required — neither set is `one of POOLS_FILE or POOLS_TOML is required`. |

The file (or inline string) is TOML: one `[[pools]]` table per pool the
bot follows, at least one required (`at least one pool (a [[pools]] table)
is required`), and every pool's `address` must be unique (`duplicate pool
<address>`). `pools.example.toml` is an annotated, parseable example.
Every table below rejects a key it does not recognize.

**`[[pools]]` fields:**

| Key | Type | Default | Constraint |
|---|---|---|---|
| `address` | string | required | The pool contract address. |
| `name` | string | omitted | Display name for a `position_eligible` alert (`USPC/USDC`). The pool address stays the notification's dedup key. A blank name is the same as omitting it. |
| `primary_asset` | string | required | The asset the bot keeps as collateral in this pool. |
| `min_primary_collateral` | decimal string | required | Primary-asset collateral to keep supplied to this pool — the filler's position in the pool, not its wallet balance — in the asset's own decimals. The unwind pass withdraws the primary down to it and never supplies to reach it. On a Precept pool, zero or at least the primary reserve's `min_position`; anything strictly between is a startup error. Parsed as an integer amount (`min_primary_collateral: '<text>' is not an integer amount` on failure) and refused negative (`min_primary_collateral must not be negative`). |
| `min_health_factor` | decimal (7 places) | required | The health factor the filler keeps its own position above after a fill. Must be strictly above `1.00001` (the contract's own post-submit minimum) — at or under it, every failure names the pool: `min_health_factor is at or under the contract's own post-submit minimum (1.00001), so the filler would plan fills the contract refuses as InvalidHf`. |
| `default_profit_bps` | integer | required | Profit required, in basis points, when no `[[pools.profits]]` rule matches. |
| `force_fill` | boolean | `false` | Caps whichever ledger `fill_objective` picks at the 350-ledger mark, however little the lot covers by then. Does not waive the health check. |
| `fill_objective` | string | `"free-fill"` | `"free-fill"` or `"earliest-profitable"`; anything else names the pool and the bad value (see below). |
| `supported_bid` | list of strings | required | Bid assets the bot will pay, or `["*"]` for any reserve. |
| `supported_lot` | list of strings | required | Lot assets the bot will take, or `["*"]` for any reserve. |
| `profits` | list of `[[pools.profits]]` tables | `[]` | Ordered profit rules; the first whose lists cover a candidate auction wins over `default_profit_bps`. |
| `seed_file` | path | omitted | Optional seed file for this pool, same `[accounts]` shape as `SEED_FILE`, for a market the analytics API does not list. Loaded in addition to `SEED_FILE`; a path already loaded that way is not loaded twice. A missing or malformed file is a startup error. |

**`[[pools.profits]]` fields** (all required): `profit_bps` (integer),
`supported_bid` (list of strings, or `["*"]`), `supported_lot` (list of
strings, or `["*"]`).

`fill_objective` decides which ledger a fill aims at, before `force_fill`'s
cap (if any) is applied. `"free-fill"`, the default, waits for the ledger
the auction's bid has ramped away to nothing — the most the auction can
pay, and the last ledger to get it, since anyone willing to pay a real bid
can fill it first. `"earliest-profitable"` instead fills at the first
ledger the lot covers the bid plus the matching profit rule (or
`default_profit_bps`): less profit per fill, but landing where competition
for the auction is real rather than betting nothing else is watching this
pool. A value that is neither fails naming the pool and the value:
`` `<value>` is not a fill_objective: it is `free-fill` (the default,
which waits for the ledger the bid is gone) or `earliest-profitable`
(which fills as soon as the lot covers the bid plus the pool's margin) ``.

## 5. Tracking and seeding

| Variable | Default | Constraint |
|---|---|---|
| `POLL_INTERVAL_MS` | `1000` | How often the poller asks the RPC for chain head, in milliseconds. At least 100, at most 60000. |
| `USER_REFRESH_LEDGERS` | `241920` | A tracked user whose row is older than this many ledgers is refreshed, so accrued interest is never missed. Unvalued rows (no health factor, because the oracle has no price for one of their reserves) are due on every tick regardless of this setting. They share `REFRESH_BATCH` with the stale rows, oldest first, so each is re-read every tick only while they all fit in one batch. |
| `REFRESH_BATCH` | `20` | A rate, not a cap: how many stale users the tracker refreshes per tick, how many flagged borrowers the auctioneer decides and acts on per pool per tick, and the full scan's page size. At least 1, at most 1000. Never bounds the oracle scan, which flags every borrower a price move went against regardless of batch size. |
| `FULL_SCAN_LEDGERS` | `1200` | How often the full scan reports the least healthy borrowers, in ledgers. At least 1. |
| `SCAN_HF_THRESHOLD` | `1.2` | The health factor the full scan reports below (strictly). Must sit strictly above `LIQ_HF_THRESHOLD` (see below). |
| `LIQ_HF_THRESHOLD` | `0.998` | The health factor at or below which a borrower is liquidatable. Below the contract's own strict threshold of `1.0` on purpose, to absorb rounding and the interest accrued between planning and execution. |
| `LIQ_WARN_HF_THRESHOLD` | `1.01` | The health factor, or comma-separated health factors, at or below which a borrower who is not yet liquidatable raises `position_approaching`. A single value (`1.01`) is the historical spelling. A list (`1.01,1.02,1.04`) is the tiered one: each threshold is its own warning with its own cooldown, and a position that crosses several in one tick raises only the tightest. Every value is strictly above `LIQ_HF_THRESHOLD` and strictly below `SCAN_HF_THRESHOLD`. At most 16 tiers. Invalid, non-finite, empty, duplicate, negative, zero, scientific-notation, or over-precise values are refused at startup. On Cloud Run, `gcloud` splits `--set-env-vars` and `--update-env-vars` on commas, so a list needs a custom delimiter (`--update-env-vars "^##^LIQ_WARN_HF_THRESHOLD=1.01,1.02,1.04"`). `--env-vars-file` is the other spelling, and that file must hold the job's complete environment plus the tier value, because the flag replaces every existing environment variable. |
| `ALERT_MIN_BORROW_USD` | `0` | USD floor for `position_eligible` and `position_approaching` alerts. `0` alerts every position in the health-factor band. A positive value is scaled by `10^oracle_decimals` and suppresses the alert when every liability is priced and the integer sum of priced debt is at or under that floor. The oracle's unit is treated as USD. A negative or non-finite value is refused. An unpriced liability, or an overflow, does not suppress the alert. |
| `SEED_URL` | `https://api.precept.templarfi.org` | The analytics API the tracker seeds its initial tracked-user set from — Precept's public one by default, which lists mainnet markets only, refreshed hourly. An empty value disables it, leaving `SEED_FILE` and any pool's `seed_file` (if set) as the seed sources. |
| `SEED_HF_MAX` | `10` | Only accounts at or below this health factor are seeded. |
| `SEED_FILE` | unset | Path to a static file of pool-to-account lists; supplements or substitutes `SEED_URL`. |

`LIQ_HF_THRESHOLD` must sit strictly below `SCAN_HF_THRESHOLD`, checked
after parsing both (`Args::service_with_secrets`): the full scan only
flags borrowers strictly below `SCAN_HF_THRESHOLD`, so a liquidation
threshold at or above it would name borrowers nothing ever flags for a
decision — reachable only through an event or a price move, and silently.
The two equal is refused with `LIQ_HF_THRESHOLD is at or above
SCAN_HF_THRESHOLD: the full scan only flags borrowers strictly below
SCAN_HF_THRESHOLD, so a liquidation threshold at or above it names
borrowers nothing ever flags for a decision`.
`LIQ_WARN_HF_THRESHOLD` is checked the same way against both neighbours:
at or below `LIQ_HF_THRESHOLD` the approaching band is empty, and at or
above `SCAN_HF_THRESHOLD` the full scan never flags it. The same check
applies to every value in a comma-separated list. Whitespace around a
comma is ignored. The values are sorted, so `1.04,1.01,1.02` and
`1.01,1.02,1.04` name the same tiers. A position whose health factor
crosses several tiers in one observation raises only the tightest
(lowest) crossed threshold, and a later tick that is still under that
tier does not fire a looser one. A recovery into a looser band is also
silent while a tighter tier's cooldown is still active, including after
a restart that restored that tighter row. Each tier is persisted as its
own `notification_cooldowns.kind`, destination prefix included
(`telegram:<chat>:position_approaching:1.04`), so a 1.04 warning does
not suppress a later 1.02 or 1.01 warning on the way down, and none of
them suppress `position_eligible`. The existing `kind` text column
already holds those labels; no migration is required. A forward
upgrade from a build that stored unscoped `position_approaching` rows
holds every tier for that account until those rows expire. Rolling
back to such a build ignores `position_approaching:<tier>` rows and
may emit one duplicate alert per active position. Before starting the
older build, set `LIQ_WARN_HF_THRESHOLD` to one value that build
accepts, such as `1.01`. The older build rejects a comma-separated
list at startup.

`ALERT_MIN_BORROW_USD` filters those two alerts and nothing else. `0`,
the default, sends both for every position in the bands above. A
positive value suppresses `position_eligible` and `position_approaching`
when every liability has an oracle price and the sum of `price × amount`
(debt rounds up, the same figure the alert text labels `oracle`) is at
or under the floor. The comparison is strict, in integer oracle units:
the USD amount is parsed at 7 decimal places and scaled by
`10^oracle_decimals`, and the alert is suppressed only when every
liability is priced and priced borrow is at or under that amount. A
liability without a price, or a liability amount, sum or scale that
does not fit in 128 bits, is not suppressed — a missing price must not
hide a position that may be large. This knob treats the pool oracle's unit as USD. Precept's
live markets quote in dollars, so a dollar floor matches the number an
operator means; a pool whose oracle used another unit would be filtering
on that unit under a dollar name. The suppression clears any stale
pending retry and writes no notification, so it does not start that
kind's cooldown, and a later borrow above the floor can still alert. It
does not change the liquidation decision, the auction that is created,
the fill, or the unwind. A negative or non-finite value (`inf`, `nan`)
is refused at startup rather than clamped. The resolved configuration
prints it; it is not a secret.

`SEED_FILE`, when given, is TOML: one `[accounts]` table mapping pool
address to a list of account addresses to seed for that pool
(`seed.example.toml` has the shape). The table rejects an unrecognized
top-level key. Every account it lists is re-read and re-valued from chain
before the bot trusts it, so a stale or wrong entry in the file costs one
extra chain read and nothing more — it can never cause an incorrect
submission. A pool's own `seed_file` (see §4) is a second file of the
same shape, loaded beside this one.

## 6. Auctioneer

| Variable | Default | Constraint |
|---|---|---|
| `TARGET_HF` | `1.06` | The health factor a liquidation aims to leave the borrower at. At least `1.03`, and strictly below `1.15`. |
| `ORACLE_SCAN_LEDGERS` | `60` | How often, in ledgers, prices are re-read for a significant move. At least 1. |
| `PRICE_DELTA_BPS` | `250` | How far a price must move, in basis points, to be worth rechecking the borrowers exposed to it. At least 1. |
| `PLAN_ITERATIONS` | `5` | How many times a rejected liquidation percent is adjusted against the contract's own answer before the borrower is left until the next recheck. At least 1. |

`TARGET_HF`'s band is `[1.03, 1.15)`. The lower bound, `1.03`, is the
contract's own: below it the contract answers `InvalidLiqTooSmall`
(`1214`) for a partial liquidation. The upper bound is this bot's own
margin, one notch inside the contract's actual ceiling — the contract's
own check is strict (`is_hf_over` is `>`), so it accepts exactly `1.15`,
but aiming a liquidation at that ceiling leaves no room for the drift
between planning and fill: one ledger of interest on the borrower's debt
after planning can put the outcome over `1.15`, which the contract answers
`InvalidLiqTooLarge` (`1213`). A value outside the band is refused at
parse rather than clamped, because a silently clamped `TARGET_HF=0` would
make the planned excess non-positive for every borrower — every
liquidatable one recorded as "no plan", forever, with no warning at all —
and a value above the band would burn `PLAN_ITERATIONS` simulations per
borrower before skipping it.

`ORACLE_SCAN_LEDGERS` and `PRICE_DELTA_BPS` are both refused at `0`: a
zero scan period would not mean "every ledger", it would switch the
oracle scan off for the life of the process, and a zero delta computes to
`0` for an unchanged price, which flags every borrower on every scan as a
spurious price move. `PLAN_ITERATIONS` is refused at `0` for the same
reason — a walk that never simulates would skip every liquidation as
though the contract had refused it, silently.

## 7. Filler

| Variable | Default | Constraint |
|---|---|---|
| `HF_SAFETY_MULTIPLIER` | `1.1` | The pool's own `min_health_factor` is multiplied by this for the floor the filler keeps its own position at or above after a fill. At least `1`. |
| `REPLAN_LEDGERS` | `10` | How often, in ledgers, an auction the filler has already planned is planned again. At least 1. |
| `REPLAN_NEAR_LEDGERS` | `5` | Within this many ledgers of its planned fill ledger, an auction is planned again on every ledger. `0` is meaningful: it means only at the fill ledger itself. |
| `XLM_FEE_RESERVE` | `50` | XLM the filler never spends, kept back for transaction fees. Decimal XLM; since XLM has 7 decimals, the parsed value is exactly this many stroops. |
| `HIGH_FEE_PROFIT_THRESHOLD` | `10` | The estimated profit, in the pool oracle's own units, at or above which a fill pays `HIGH_FEE` rather than `BASE_FEE`. |
| `INVENTORY_REFRESH_SECS` | `30` | The longest the filler's wallet balances go unread, in seconds; also re-read after every transaction that landed or may have. At least 1. |

`HF_SAFETY_MULTIPLIER` under `1` is refused at parse rather than clamped:
under one, the filler's floor would sit below the pool's own
`min_health_factor` — the operator's stated minimum — letting a fill leave
the filler below it by design. `REPLAN_LEDGERS` at `0` is refused because
it would re-plan every open auction on every ledger, which is
`REPLAN_NEAR_LEDGERS`'s job and is meant to apply only near the fill
target. `INVENTORY_REFRESH_SECS` at `0` is refused because it would read
every wallet balance on every tick.

## 8. Operations

| Variable | Default | Constraint |
|---|---|---|
| `RUN_MODE` | `loop` | `loop` (follow the configured pools until shut down), `check-config` (validate everything, print it redacted, and exit), or `scan-once` (catch each pool up from the stored ledger, re-value every tracked position, send alerts, and exit). `scan-once` requires `ALERT_ONLY=true`. It does not start the HTTP server, the auctioneer, the filler, unwind or a submission queue, and it holds a Postgres advisory lock so a second execution does not alert. |
| `LOG_FORMAT` | `text` | `text` for a terminal, `json` for a log shipper (one JSON object per line). |
| `RUST_LOG` | `info,precept_liquidator=debug` in the image; unset outside it | Not a `clap` argument — read by `tracing_subscriber`'s `EnvFilter` in `src/main.rs`. The image sets it with `ENV` (and `docker-compose.yml` sets the same value); unset or invalid, the bot falls back to that same filter. Set but empty, it is a filter with no directives and the bot logs nothing at all, a startup error included. |
| `PORT` | unset | Turns the `/healthz`, `/livez` and `/metrics` server on. Wins over `HTTP_PORT` when both are set — this is the variable a platform such as Cloud Run injects. |
| `HTTP_PORT` | unset | Also turns the HTTP server on, for a deployment that does not inject `PORT`. Neither set leaves the server off entirely. |
| `HTTP_BIND_ADDR` | `127.0.0.1` | The address the HTTP server binds. Loopback by default; a `0.0.0.0` bind belongs behind an ingress that admits only the platform's probes and scraper, since the endpoints carry no authentication. |
| `HEALTH_MAX_LAG_LEDGERS` | `10` | `/healthz` answers ready only while the processed ledger is within this many ledgers of the chain head this process has observed, in either direction. At least 1. |
| `TELEGRAM_BOT_TOKEN` | unset | Secret, read from the environment only. Both this and `TELEGRAM_CHAT_ID` or neither: one alone is a startup error. |
| `TELEGRAM_CHAT_ID` | unset | Not a secret — an ordinary `clap` argument. The chat (or channel) notifications are sent to. |
| `FAILURE_NOTIFICATION_COOLDOWN_HOURS` | `24` | How long a repeated notification of the same `(pool, account, kind)` is suppressed for, in hours. At least 1 — there is no "no cooldown" spelling, only shorter ones. |

`TELEGRAM_CHAT_ID` set without `TELEGRAM_BOT_TOKEN` fails with
`TELEGRAM_CHAT_ID is set but TELEGRAM_BOT_TOKEN is not`, and the reverse
fails with `TELEGRAM_BOT_TOKEN is set but TELEGRAM_CHAT_ID is not` — a
token with nowhere to send is as useless as a destination with nothing to
send it with. The token's value is never logged: it is `Secret`-wrapped
and renders as `Secret(<redacted>)`. `TELEGRAM_CHAT_ID` is not a secret,
and the resolved-configuration line prints it beside the redacted token.

`HEALTH_MAX_LAG_LEDGERS` at `0` is refused: a bot exactly at chain head
would still report not-ready on every ledger boundary its own poll
interval crosses, which is not a readiness bound at all.
`FAILURE_NOTIFICATION_COOLDOWN_HOURS` at `0` is refused for the matching
reason on the notification side: it would suppress nothing, notifying on
every tick.

## 9. Swapping seized collateral

Off unless `SWAP_ENABLED=true`. After a confirmed live fill lands and
the unwind has withdrawn the collateral to the filler's wallet, the bot
asks Precept's swaps API (`POST /v1/swaps/stellar/quote` on
`SWAP_API_URL`) to sell that collateral for the pool's bid asset. Failed,
expired, unknown-outcome and historical fills without a recorded
`succeeded` status are not discovered for live swapping, and dry-run
fills are isolated from live execution. The collateral is sold for the
auction's bid asset as recorded when the fill was made, so a fill at the
end of the ramp (`free-fill`, the default), which takes on no bid, still
has one. The service returns the swap as one operation (`operationXdr`).
The bot verifies the network, pinned mainnet router and entry point
(`aquarius`, `sushi`, or `soroswap` router/aggregator), argument
positions (assets, route, filler recipient, input amount and minimum
out), and exact `SourceAccount` authorization tree, and refuses an
operation that names its own source. It then submits that operation on
the filler's existing queue, which builds the transaction with the filler
as its source; the envelope the service also returns is never read, since
its sequence number would race the queue. At most one swap is submitted
per filler tick, because each waits for its on-chain outcome inside the
tick and fills must not wait behind it.

The minimum out is the stricter of the pool oracle and the path quote,
each reduced by `SWAP_MAX_SLIPPAGE_BPS`. A path quote worse than the
slipped oracle is not signed. Native XLM is never spent below the
greater of `SWAP_XLM_RESERVE` and `XLM_FEE_RESERVE`. Collateral worth
less than `SWAP_MIN_VALUE_USD` at the oracle is left in the wallet.

Quote amounts are each token's own base units. The service reads
`decimals()` for a `C…` id (7 for `native` and every classic SAC) and
echoes that on the quote. The bot refuses a quote whose decimals do not
match the pool reserve. earnUSDC is 13 and deJAAA is 18; neither is
treated as 7. Aquarius encodes `in_amount` and `out_min` as `u128`.
Sushi and Soroswap encode their amounts as `i128`. The wrong width is
refused.

A missing route, a missing trustline or a transaction that does not pass
the check is skipped and reported (`swap_skipped`). The fill is not
failed and not retried. A swap that was claimed and then lost — the
process stopped before the outcome was recorded — is not sent again: it
is marked failed once, with its transaction hash when one was named, and
reported once (`swap_failed`).

`SWAP_ENABLED=true` with `ALERT_ONLY=true` is a startup error: alert-only
does not start the filler. `SWAP_ENABLED=true` with `DRY_RUN=true` is
allowed. A dry run sends the filler as `sourceAccount`, so the service
builds the unsigned transaction, and the bot runs the same check it
would before signing. It logs that the check passed and does not sign
or submit. A dry run with no filler account skips the swap. `check-config`
warns about that and does not call the API.

| Variable | Default | Constraint |
|---|---|---|
| `SWAP_ENABLED` | `false` | Only `true` or `false`. `true` requires `SWAP_API_KEY`, and refuses `ALERT_ONLY=true`. With `DRY_RUN=true` the bot builds and validates the unsigned transaction and does not sign. |
| `SWAP_API_URL` | `https://api.precept.templarfi.org` | `https`, or `http` only for loopback (`localhost`, `127.0.0.1`, `[::1]`), with no userinfo, query string or fragment. The quote path is `/v1/swaps/stellar/quote`. |
| `SWAP_API_KEY` | unset | Secret, read from the environment only, sent as the `X-API-Key` header. Required when `SWAP_ENABLED=true`. Never logged. |
| `SWAP_MAX_SLIPPAGE_BPS` | `100` | 1 to 5000. Applied to the oracle value and to the path quote; the higher floor is what the transaction must enforce. |
| `SWAP_XLM_RESERVE` | `5` | Decimal XLM left unsold, in addition to never going below `XLM_FEE_RESERVE`. The floor is the greater of the two. |
| `SWAP_MIN_VALUE_USD` | `0` | Oracle USD value below which a seized balance is not swapped. `0` disables the floor. |
