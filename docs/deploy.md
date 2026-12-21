# Deploy guide

This is the operator's path from pulling the image to running it armed.
It is a procedure, not a reference: `docs/configuration.md` is every
setting's default and bound, and `docs/deployment-contract.md` is what
this repository guarantees about the image and what a deployment must
provide around it. Read those alongside this — this document links to
them rather than repeating their tables.

**This bot holds a signing key and submits transactions that move money.
It is not non-custodial.** `DRY_RUN` defaults to `true`, and the only way
to opt into live trading is setting it to the exact literal string
`false` together with `FILLER_SECRET_KEY` — see "5. Arm it" below before
you do either.

## 1. Getting the image

The image is published to `ghcr.io/templar-protocol/precept-liquidator`
only on a `v*` tag push (`.github/workflows/release.yml`), tagged with
the version the tag names — its leading `v` stripped, so the git tag
`v0.2.0` publishes as image tag `0.2.0`, never `v0.2.0`
(`docs/deployment-contract.md`, "What this repository guarantees").
Whether the package is public is a GitHub package setting, not something
this repository controls; while it is private, pulling it needs a token
with the `read:packages` scope.

```bash
echo "$GHCR_TOKEN" | docker login ghcr.io -u <github-username> --password-stdin
docker pull ghcr.io/templar-protocol/precept-liquidator:<version>
```

Pin a specific version tag — never `:latest`. `:latest` moves to
whichever non-prerelease release most recently pushed it, so a plain
`docker pull`/restart of a container running `:latest` can silently
change what is deployed underneath an unrelated restart. A version tag
is what stays put. Check `CHANGELOG.md` — or the repository's GitHub
Releases page — for the version you want and what changed since the one
you are running.

## 2. Configure it

Its configuration arrives through the environment, the pools it follows
through `POOLS_FILE` or `POOLS_TOML`, and — only when `SEED_FILE` is set —
a seed file of accounts to track. It reads no other configuration file,
and writes nothing back (`docs/deployment-contract.md`, "What this
repository guarantees"). A file named by `POOLS_FILE` or `SEED_FILE` must
be mounted into the container. The required minimum to start it in any
mode:

- One of `NETWORK` (`mainnet` or `testnet`) or `NETWORK_PASSPHRASE`.
- `RPC_URL`, a Soroban RPC endpoint, carrying no credential (see below).
- `DATABASE_URL`, a Postgres instance the process can run DDL on — `loop`
  mode migrates it at every startup, under an advisory lock, so nothing
  else needs to create the schema first.
- A pools file (`POOLS_FILE`, mounted into the container) or its inline
  contents (`POOLS_TOML`), naming at least one pool. `pools.example.toml`
  is an annotated, parseable starting point.

Everything else — the health-factor thresholds, the filler's profit and
safety margins, the HTTP and Telegram surfaces — has a default and is
documented in `docs/configuration.md`. `.env.example` is the same set as
a copy-paste starting point, in the order a fresh deployment is likely to
touch them.

Secrets never go on the command line or into a `command:`/`args:` array:
`DATABASE_URL`, `RPC_API_KEY`, `TELEGRAM_BOT_TOKEN` and the two signing
keys are read from the process environment only, because argv is
world-readable (`/proc/<pid>/cmdline`, `ps`, `docker inspect`). Set them
through your platform's own secret-injection mechanism (a Kubernetes
`Secret`, Cloud Run's `--set-secrets`, and so on), not a plain
environment block a config dump would echo back.

Put no credential in `RPC_URL`. A keyed RPC provider's key goes in
`RPC_API_KEY`, sent under the header `RPC_API_KEY_HEADER` names, and goes
through the secret mechanism with the rest. An RPC call that fails at the
transport level is logged, and a run of such failures is sent to the
notification channel, with the URL stripped from the error. But `RPC_URL`
is still configuration, not a secret: it is an ordinary argument, so
nothing keeps it off the command line, and a debug print of the RPC
client renders it in full. A provider that only takes a key in its URL
cannot be used safely with this release.

## 3. Smoke-test it

Before trusting a configuration with real traffic, run the image once
with `RUN_MODE=check-config`. It connects to and pings the database,
validates every configured pool against chain (each pool answers, they
share one backstop, the configured assets are reserves, `max_positions`
is at least 2), validates the filler account when a key is configured,
and — when Telegram is configured — calls `getMe` to prove the bot token
works. It changes nothing in either mode: no migration runs and no
transaction is sent.

```bash
docker run --rm --env-file check.env \
  -e RUN_MODE=check-config \
  -e POOLS_FILE=/config/pools.toml \
  -v "$PWD/pools.toml:/config/pools.toml:ro" \
  ghcr.io/templar-protocol/precept-liquidator:<version>
```

`check.env` is an environment file on a machine you control. Three
things about it:

- **`DATABASE_URL` must be an address the container can reach.** The one
  `.env.example` ships is the host-side loopback address
  `docker-compose.yml` publishes Postgres on; inside a container,
  `127.0.0.1` is the container itself.
- **`--env-file` takes every line literally.** It strips no quotes — a
  quoted value arrives with its quotes — and it cannot carry the
  multi-line `POOLS_TOML` form `.env.example` shows, which is why the
  pools file is mounted instead.
- **Values passed with `--env-file` or `-e` are visible to `docker
  inspect`.** On the real platform, the secrets go through its own
  secret mechanism (step 2), not an environment file.

A pass logs the resolved configuration (redacted — no secret value is
ever printed) and every warning it found, then exits `0`. A failure logs
the reason at `ERROR` and exits `2` — the same code a bad signing key or
any other startup configuration problem uses. Run this again after any
change to the environment or the pools file.

**A pass with `DRY_RUN=true` does not prove the filler is ready.** In
dry-run a filler account that does not exist, or holds less than
`XLM_FEE_RESERVE`, is only a warning and the check still exits `0`, and
the per-pool `min_primary_collateral` check is skipped. Before the first
time a deployment sets `DRY_RUN=false`, run `check-config` once more with
`DRY_RUN=false` and `FILLER_SECRET_KEY` set: that run fails on either
account problem, and it is still safe, because `check-config` never sends
a transaction in either mode. Give it the key the way the real deployment
will — through the platform's secret mechanism, as a one-off run of the
same service — rather than by writing it into `check.env`: a signing key
belongs in no file on disk. If you must run it locally, pass
`-e FILLER_SECRET_KEY` with no `=value`, so Docker copies it from your
shell's environment rather than from a file, keep `--rm`, and know it is
visible to `docker inspect` for as long as that container exists. Its first log lines read "LIVE:
transactions will be submitted" all the same — that banner reads only
`DRY_RUN`, not the run mode.

## 4. Run it dry

`DRY_RUN` defaults to `true`, so a plain `RUN_MODE=loop` start is already
the safe path: the bot follows the configured pools, decides which
borrowers are liquidatable, plans the auctions it would create and the
fills it would take, and records every one of those decisions — but
submits nothing.

Run it dry first, against the real configuration, for long enough to see
it make a decision — a busy pool costs a real seed pass, which the log
shows starting and finishing. What to watch:

- **Logs.** The first line names whether it is armed
  (`dry_run = <bool>`, `alert_only = <bool>`) followed by one of three
  banners: `"alert-only: watching for liquidatable positions; the
  auctioneer, filler and unwind are not started"`, `"dry-run: no
  transaction will be submitted"`, or `"LIVE: transactions will be
  submitted"`. After that, in dry-run or live mode, watch for a decision
  naming a borrower, a planned liquidation percent, and a planned fill —
  the same log lines an armed run would produce, one step earlier.
- **`/metrics`**, if `PORT` or `HTTP_PORT` is set: `creations_total` and
  `fills_total` count dry-run attempts exactly like armed ones (the
  `result` label is `attempted` either way — dry-run never reaches
  `succeeded`/`failed`, since nothing was sent), so a nonzero
  `creations_total{result="attempted"}` on a pool with an unhealthy
  borrower is the dry run doing its job. `skips_total{reason=...}`
  counts the filler's skips, once per auction per reason; the
  auctioneer's reasons for leaving a borrower alone are not in
  `/metrics`, only in its `debug` log line "skip: no action taken".
- **`/healthz` and `/livez`**, if the HTTP server is on: both should
  settle to `200` once every configured pool's poller has caught up to
  chain head.

A dry run's decisions are still written to the store's `creations` and
`fills` audit tables (with `dry_run = true`), so what it would have done
is durable and reviewable, not just a log line that scrolled past.

### Alert-only

`ALERT_ONLY=true` is the locked watch: `DRY_RUN` must stay `true`, and
`FILLER_SECRET_KEY` and `AUCTIONEER_SECRET_KEY` must both be unset or the
process exits `2` before it follows a pool. The auctioneer, the filler
and unwind are not started, and no submission queue is spawned. The
poller and tracker still run. A borrower whose health factor is at or
below `LIQ_HF_THRESHOLD` raises `position_eligible` through the same
Telegram notifier a normal run uses — one message per pool, account and
kind, on `FAILURE_NOTIFICATION_COOLDOWN_HOURS` (24 by default). A
borrower above that and at or below a `LIQ_WARN_HF_THRESHOLD` tier
(default `1.01`, or a list such as `1.01,1.02,1.04`) raises
`position_approaching` instead, on that tier's own cooldown, so
the liquidatable alert still fires when the position crosses. A
recovery into a looser band does not raise that looser tier while a
tighter one is still cooling. Setting
`ALERT_MIN_BORROW_USD` (default `0`) to a positive USD amount
additionally suppresses both alerts when every liability is priced and
total priced borrow is at or under that floor; unpriced liabilities and
overflows still alert, and liquidation decisions are unchanged. That
pair also fires from a normal run. The README's alert-only section is
the runbook: token and chat id, RPC key, `ALERT_ONLY`, `DRY_RUN`, and
the pools file.

What the analytics seed will load for a pool:

```bash
curl "https://api.precept.templarfi.org/v1/analytics/state/positions?poolId=<id>&healthFactorMax=10"
```

#### Cloud Run Job

`RUN_MODE=scan-once` is the same watch as one shot: catch each pool up
from the stored ledger, seed a pool that has no cursor, re-seed and warn
when that ledger is outside the RPC's retention window, re-value every
tracked position, send the alerts and exit `0`. A failure exits
non-zero. It does not serve HTTP and does not start the auctioneer, the
filler, unwind or a submission queue. It requires `ALERT_ONLY=true`.
Cooldowns live in Postgres, so they hold across runs. The process also
takes a Postgres advisory lock, so an overlapping execution exits `2`
without alerting. Set `--parallelism 1` as well; parallelism limits
tasks within one execution rather than across scheduled executions, and
Cloud Run's default `--max-retries` (3) may still run a full scan once
the first pass finishes (persisted cooldowns keep it from repeating
alerts still inside their window; pass `--max-retries 0` if a late scan
is unacceptable, noting that also disables retries on scan failures).

```bash
gcloud run jobs deploy precept-liquidator-scan \
  --image ghcr.io/templar-protocol/precept-liquidator:<version> \
  --region REGION \
  --tasks 1 \
  --parallelism 1 \
  --set-env-vars RUN_MODE=scan-once,ALERT_ONLY=true,DRY_RUN=true,NETWORK=mainnet,RPC_URL=https://mainnet.sorobanrpc.com,TELEGRAM_CHAT_ID=CHAT \
  --set-secrets DATABASE_URL=DATABASE_URL:latest,TELEGRAM_BOT_TOKEN=TELEGRAM_BOT_TOKEN:latest

gcloud scheduler jobs create http precept-liquidator-scan \
  --location REGION \
  --schedule "*/5 * * * *" \
  --uri "https://REGION-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/PROJECT/jobs/precept-liquidator-scan:run" \
  --http-method POST \
  --oauth-service-account-email SCHEDULER_SA
```

No signing key. Mount `POOLS_FILE` or set `POOLS_TOML`. For a keyed RPC
provider, also set `RPC_API_KEY_HEADER` in `--set-env-vars` together
with `RPC_API_KEY=RPC_API_KEY:latest` in `--set-secrets` (setting one
without the other fails startup). Pin `<version>` to a release tag built
with `scan-once` (post-`0.2.0`, see `CHANGELOG.md`) or your own built
image tag — `:0.2.0` predates `scan-once`.

`gcloud` splits `--set-env-vars` and `--update-env-vars` on commas, so a
multi-tier `LIQ_WARN_HF_THRESHOLD=1.01,1.02,1.04` cannot sit in the
comma-separated list above. Pass it with a custom delimiter:

```bash
gcloud run jobs update precept-liquidator-scan \
  --region REGION \
  --update-env-vars "^##^LIQ_WARN_HF_THRESHOLD=1.01,1.02,1.04"
```

or put the job's complete environment, including the tier value, in an
`--env-vars-file`. That flag replaces every existing environment
variable, so a file that holds only `LIQ_WARN_HF_THRESHOLD` would drop
`NETWORK`, `RPC_URL`, `RUN_MODE` and the rest. A forward upgrade from
a build that stored unscoped `position_approaching` cooldown rows
holds every tier for that account until those rows expire. Rolling
back to such a build ignores `position_approaching:<tier>` rows and
may emit one duplicate alert per active position. Before starting the
older build, set `LIQ_WARN_HF_THRESHOLD` to one value that build
accepts, such as `1.01`. The older build rejects a comma-separated
list at startup.

## 5. Arm it

Arming means the bot signs and sends. Do this only once a dry run's
decisions look right and `check-config` passes against the real
configuration with `DRY_RUN=false` and `FILLER_SECRET_KEY` set (see "3.
Smoke-test it"). `docs/deployment-contract.md` makes that ordering a
requirement of the deployment, not a guarantee the image enforces on its
own: nothing in `src/` stops `DRY_RUN=false` from being set before
`check-config` has ever run against that configuration — this is the
operator's own line to hold, and evidence to have in hand before crossing
it.

**Two things, together, and nothing else opts in:**

- `DRY_RUN=false` — the literal string `false`, exactly. Every other
  spelling (`1`, `yes`, `on`, an empty string) fails to parse rather than
  being read as true or false; there is no silent way into live trading.
- `FILLER_SECRET_KEY` — the filler signs fills with its own key only,
  never the auctioneer's, so `DRY_RUN=false` without it is refused at
  startup (`docs/configuration.md` §1).

`AUCTIONEER_SECRET_KEY` is optional. Leave it unset and the auctioneer
signs auction-creation transactions with the filler's key too, through
the one submission queue that key needs — the ordinary deployment. Set
it only when you want the two roles on separate keys, and note the two
keys are refused if they are the same value.

**Fund the filler account's wallet before arming:** at least
`XLM_FEE_RESERVE` (default 50 XLM) of native XLM, held back from
everything else the filler spends. `check-config` and the run's own
startup validation both check this wallet balance, and it is a startup
*error* once armed (a warning in dry-run).

**Selling the seized collateral is a separate opt-in.** `SWAP_ENABLED`
defaults to false. Setting it asks Precept's swaps API
(`SWAP_API_URL`, default `https://api.precept.templarfi.org`,
`POST /v1/swaps/stellar/quote`) to sell withdrawn collateral for the
pool's bid asset and submits the checked transaction with the filler
key. `SWAP_API_KEY` is required and is sent as `X-API-Key`; it is not
logged. The filler needs a trustline for the bid asset (USDC on the
live markets): the API returns no transaction when it is missing, and
the bot skips the swap rather than adding one. Native XLM is never
sold below the greater of `SWAP_XLM_RESERVE` (default 5 XLM) and
`XLM_FEE_RESERVE`. `SWAP_MAX_SLIPPAGE_BPS` (default 100) is taken off
both the oracle value and the path quote, and the higher of those two
floors is the minimum the transaction must pay; a path worse than the
slipped oracle is not signed. `SWAP_MIN_VALUE_USD` (default 0, which
disables it) leaves dust in the wallet. Amounts are each token's own
base units: earnUSDC has 13 decimals and deJAAA has 18, and a quote
whose decimals do not match the pool reserve is skipped. A dry run
with the filler account set asks the API to build the unsigned
transaction, validates it, and does not sign. `check-config` prints
the swap settings and that warning, and does not call the API.

**`min_primary_collateral` is a separate check, on a different quantity,
and funding the wallet does not satisfy it.** Once armed, `check-config`
and startup also warn — never an error, either way — when each
configured pool's primary asset, *already supplied to that pool as
collateral*, is below the pool's own `min_primary_collateral`. This reads
the filler's on-chain position (b-tokens converted to underlying), not
its wallet balance, so sending the wallet more of the primary asset does
nothing to clear this warning by itself. The bot never tops the position
up to reach the floor on its own: a fill's own supply step sizes itself
to whatever that fill's post-fill health floor needs, not to
`min_primary_collateral`, and the unwind pass only ever trims the
primary asset supplied to a pool *down* to `min_primary_collateral` —
never up. So an operator who wants a standing buffer supplies it to the
pool directly, outside the bot, and sets `min_primary_collateral` to
exactly what they mean the bot to keep supplied there: anything supplied
above that floor is trimmed back to the wallet by the run's first unwind
pass that may submit — once armed, and once `STARTUP_DELAY_LEDGERS` has
passed. A dry run trims nothing.

**`STARTUP_DELAY_LEDGERS`** is the window in which the bot plans and
records but does not submit. The auctioneer and the filler each hold
their own gate for it, each counted in ledgers from the first tick that
task itself saw, so the two are not necessarily in lockstep at startup.
A tick is published only once a poller has caught up to the chain head,
so the count starts there. It defaults to `0` — an operator setting, not
something the image chooses for you (`docs/deployment-contract.md`,
"What a deployment must provide").

Set it for **a rolling deploy that runs overlapping revisions** (a new
container starts before the old one has fully drained), above the old
revision's shutdown drain, so the two revisions are never both
submitting for the same pools at once. The image does not keep that
window empty on its own at the default of `0`. The drain is measured in
seconds (`stop_grace_period` in Compose, the platform's own termination
grace period elsewhere) and the delay in ledgers, so convert: divide the
drain by the network's *shortest* ledger close time — mainnet closes a
ledger about every 5–6 seconds, so use 5, since dividing by a longer
close time gives fewer ledgers than the drain lasts — round up, and add
headroom. A 30-second grace period is 6 ledgers at 5 seconds each; set 10
or more.

## 6. Observe it

**Probes**, when `PORT` or `HTTP_PORT` is set (either turns the HTTP
server on; `PORT` wins when both are set):

- **`/livez`** is what a restart probe targets. It answers `200` while
  every pool's poller has heartbeated recently, in a window that already
  absorbs the poller's own worst-case backoff, so an RPC outage the
  poller is already riding out does not fail it — only a poller that has
  genuinely stopped making progress does.
- **`/healthz`** is readiness, not a restart signal: it answers `503`
  during an ordinary RPC hiccup, which is expected and recovers on its
  own. Restarting on it turns that hiccup into a restart loop.
- **`/metrics`** always answers `200` and renders whatever the process
  holds, empty or not — safe to scrape before the bot has made a single
  decision.

**Metrics**, all prefixed `precept_liquidator_`: per-pool ledger head and
processed ledger and poller heartbeat, events processed, users tracked
and auctions open; `creations_total`/`fills_total` by result
(`attempted`/`succeeded`/`failed`); `skips_total` by reason;
`estimated_profit_total`/`estimated_loss_total` in the pool oracle's own
units; `reserved_inventory` per asset; `unvalued_users` per pool (the
borrowers held without a health factor because a reserve they hold has no
oracle price); unwind passes; and notification
delivery counts by kind. `docs/configuration.md` §8 has the HTTP
variables that turn this on; the metric families themselves are defined
in `src/metrics.rs`.

**Telegram**, when both `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` are
set (both or neither — either alone is a startup error): notifications go
to that chat, and to the log only when delivery fails or a burst has
taken every in-flight delivery permit. A notification failure never
blocks or delays trading — delivery is fire-and-forget.

**On a stock pool, expect `StockWasmDetected`.** The bot raises this
notification at `High` severity on every `bad_debt` event — once per
pool and account within `FAILURE_NOTIFICATION_COOLDOWN_HOURS` — because
the fork it targets can never emit one. A stock pool emits one whenever a
defaulted borrower's debt moves to the backstop — through the bot's own
`bad_debt` call too. On a stock pool the alert is expected; on a Precept
pool it means the wrong wasm is deployed.

**`reserve_unpriced` means the oracle has stopped pricing a reserve.** The
bot raises `ReserveUnpriced` at `High` severity once per pool and asset
within `FAILURE_NOTIFICATION_COOLDOWN_HOURS`, and `unvalued_users{pool}`
above zero says how many borrowers are waiting on it. It is a tripped or
stale feed, not a fault in the bot: the bot keeps following the pool, stores
those borrowers without a health factor, and keeps re-reading them in its
stale pass until the price returns, so no restart or reseed is needed. That
pass takes `REFRESH_BATCH` rows a tick, oldest first, unvalued and stale
alike, so once the price is back `unvalued_users` falls to zero within a tick
only while those rows fit in one batch; with more of them, or a backlog of
stale rows ahead of them, it takes as many ticks as working through them
does. Act on the
oracle — the feed, its heartbeat, whatever tripped it — not on the bot. Until
it is priced, the contract refuses every priced action on that reserve, so no
liquidation can be created or filled against its holders either. A borrower
is valued collateral first and stops at the first asset with no price, so the
alarm names that first asset; if several feeds are down at once, such as both
of XLM/USDC's, later assets alarm only once the earlier ones return.

**The one thing never to do: run a deployment that holds a secret at
`RUST_LOG=trace`.** That no secret reaches a log line holds at the
default filter and at `RUST_LOG=debug`; logging at `TRACE`,
dependencies' included, is not audited for secrets. The Telegram bot
token is the plainest risk: it sits in the Bot API request *path*
(`/bot<token>/sendMessage`), never a header or the body, and every error
this bot displays near the Telegram client is scrubbed of it
(`reqwest::Error::without_url`), but a dependency's request-level
logging at `TRACE` could print that path, and `tracing_subscriber`'s
`log` bridge would carry it into your logs. If you need `TRACE`-level
diagnostics, take them from a deployment that holds no secret.

## 7. Upgrade it

An upgrade is a new image tag through the same path as the first deploy:
pull the version you want, run `check-config` against it before rolling
it out if anything in the configuration changed, and read
`CHANGELOG.md` for what changed in the versions between the one you are
running and the one you are moving to — the deployment contract's own
"Versioning" section states that any change to a guarantee it lists is
called out there.

For a rolling deploy specifically, see `STARTUP_DELAY_LEDGERS` in
"5. Arm it" above: set it above the old revision's shutdown drain,
converted to ledgers, so the new revision is not submitting for a pool
the old one might still be finishing.

**`fill_objective` is a per-pool choice of when fills land.** A pool
with no `fill_objective` set in its `[[pools]]` table aims fills at
`"free-fill"` — the ledger the auction's bid has ramped away to nothing,
the most the auction can pay, and the last ledger to get it, which
forfeits the auction to anyone who fills sooner. `fill_objective =
"earliest-profitable"` fills at the first ledger the lot covers the bid
plus that pool's profit margin instead, trading profit per fill for
landing where competition for the auction is real. See
`docs/configuration.md` §4 for the exact trade-off and error text.

## 8. Locally

`docker compose up` (after `cp .env.example .env`) runs the bot against a
local Postgres for development. It is **not a production reference**:
`docker-compose.yml`'s `DATABASE_URL` uses development-default credentials
(`liquidator`/`liquidator`) and Postgres is published to `127.0.0.1`
only — loopback, not a routable address, but still a plaintext local
credential rather than anything you'd carry into a real deployment. A
real deployment passes `DATABASE_URL` through the environment, never
through a file compose can render in full with `docker compose config`.
