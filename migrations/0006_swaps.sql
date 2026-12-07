-- Record each live fill transaction's outcome so swap discovery selects only
-- confirmed fills (`tx_status = 'succeeded'`). Pre-existing rows stay NULL
-- and fail closed rather than selling existing wallet inventory for a fill
-- whose outcome was never recorded.
ALTER TABLE fills
    ADD COLUMN tx_status text
    CONSTRAINT fills_tx_status CHECK (
        tx_status IN ('succeeded', 'failed', 'expired', 'unknown')
    );

-- The auction's bid asset before scaling, when it bids exactly one. A
-- fill at the end of the ramp (`free-fill`, the default) takes on no bid,
-- so `bid` is empty and cannot name what to sell the collateral for.
ALTER TABLE fills ADD COLUMN bid_asset text;

-- One row per seized collateral asset of one fill. The key is the fill
-- transaction when one was submitted, or `dry-run:<fills.id>` when the
-- fill was only recorded. `dry_run` isolates simulated swaps from armed
-- ones so switching `DRY_RUN` never submits a dry-run fill or marks a
-- live swap `logged`. A restart reads this table and does not quote or
-- submit a row that is no longer `pending`, so a crash cannot swap the
-- same fill twice. `b_tokens` is the auction lot, not the underlying the
-- wallet holds; the swap pass converts it at the reserve's `b_rate` when
-- it decides how much to sell.
CREATE TABLE swaps (
    fill_key    text        NOT NULL,
    pool        text        NOT NULL,
    asset_in    text        NOT NULL,
    asset_out   text        NOT NULL,
    b_tokens    numeric     NOT NULL,
    dry_run     boolean     NOT NULL,
    status      text        NOT NULL,
    attempts    integer     NOT NULL DEFAULT 0,
    waits       integer     NOT NULL DEFAULT 0,
    swap_tx_hash text,
    detail      text,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (fill_key, asset_in),
    CONSTRAINT swaps_status CHECK (
        status IN ('pending', 'submitted', 'completed', 'skipped', 'logged', 'failed')
    )
);

CREATE INDEX swaps_pending ON swaps (dry_run, created_at) WHERE status = 'pending';
