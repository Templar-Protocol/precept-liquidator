//! Selling seized collateral for the pool's bid asset after a fill.
//!
//! The route is not computed here. Precept's swaps service
//! (`POST /v1/swaps/stellar/quote`, `Templar-Protocol/precept-backend`
//! `api/openapi/swaps.yaml`) quotes Soroban liquidity and, when given the
//! filler's account, returns an unsigned transaction. This module checks
//! that transaction and submits its operation on the filler's existing
//! queue. With [`crate::config::SwapConfig::enabled`] false, which is the
//! default, nothing in this module runs.

mod api;
mod bound;
mod check;
mod engine;

pub use engine::SwapEngine;
