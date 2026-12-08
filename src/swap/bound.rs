//! How much USDC a collateral swap must receive, in integer base units.
//!
//! The floor is the stricter of two quotes, both reduced by
//! `SWAP_MAX_SLIPPAGE_BPS`:
//!
//! - the pool oracle's price of the collateral against the bid asset
//! - the swaps API's path quote (`best.amountOut`)
//!
//! A path quote below the slipped oracle is refused: the venue is worse
//! than the oracle by more than the slippage the operator allowed, and
//! nothing is signed. Floats are not used. A zero price or a product that
//! does not fit `i128` is an error, and the caller skips the swap.

use crate::math::{mul_floor, MathError};

/// Basis points in one whole. The swaps API uses the same denominator.
pub const BPS_DENOMINATOR: i128 = 10_000;

/// The two floors and the one the transaction must enforce.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DestMin {
    /// Collateral converted at the oracle, before slippage, in the bid
    /// asset's base units.
    pub oracle_out: i128,
    /// `oracle_out` after slippage, rounded down.
    pub oracle_min: i128,
    /// The path quote after the same slippage, rounded down.
    pub path_min: i128,
    /// `max(oracle_min, path_min)`. The signed transaction's minimum out
    /// must be at least this.
    pub required: i128,
}

/// Why a floor could not be taken.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundError {
    /// A scale, a price or a product the fixed-point helpers refused.
    Math(MathError),
    /// `path_out` is below [`DestMin::oracle_min`].
    QuoteBelowOracle,
}

impl From<MathError> for BoundError {
    fn from(error: MathError) -> Self {
        Self::Math(error)
    }
}

/// `dest_min` for selling `amount_in` of collateral.
///
/// `price_*` and `scalar_*` are the pool oracle's price and `10^decimals`
/// for that asset. `path_out` is the swaps API's `best.amountOut`, in the
/// bid asset's base units. `slippage_bps` is `1..=5000`.
///
/// # Errors
///
/// [`BoundError::Math`] when a price or a scale is zero or the product
/// overflows. [`BoundError::QuoteBelowOracle`] when the path quote does
/// not clear the slipped oracle.
pub fn dest_min(
    amount_in: i128,
    price_in: i128,
    scalar_in: i128,
    price_out: i128,
    scalar_out: i128,
    path_out: i128,
    slippage_bps: u32,
) -> Result<DestMin, BoundError> {
    if amount_in < 0 || path_out < 0 {
        return Err(BoundError::Math(MathError::InvalidInput(
            "swap amounts must be non-negative",
        )));
    }
    if !(1..=5_000).contains(&slippage_bps) {
        return Err(BoundError::Math(MathError::InvalidInput(
            "slippage basis points are outside 1..=5000",
        )));
    }
    // A zero collateral price would zero the oracle floor and leave the
    // path quote as the only bound; a zero bid price fails as a divisor.
    if price_in <= 0 || price_out <= 0 {
        return Err(BoundError::Math(MathError::InvalidInput(
            "oracle prices must be positive",
        )));
    }
    let oracle_value = mul_floor(amount_in, price_in, scalar_in)?;
    let oracle_out = mul_floor(oracle_value, scalar_out, price_out)?;
    let keep = BPS_DENOMINATOR - i128::from(slippage_bps);
    let oracle_min = mul_floor(oracle_out, keep, BPS_DENOMINATOR)?;
    let path_min = mul_floor(path_out, keep, BPS_DENOMINATOR)?;
    if path_out < oracle_min {
        return Err(BoundError::QuoteBelowOracle);
    }
    Ok(DestMin {
        oracle_out,
        oracle_min,
        path_min,
        required: oracle_min.max(path_min),
    })
}

/// Oracle value of `amount` at `price` / `scalar`, in the oracle's units.
/// This is what [`crate::config`]'s USD dust floor is compared with, after
/// the floor itself has been scaled into those units.
///
/// # Errors
///
/// The same arithmetic failures as [`dest_min`].
pub fn oracle_value(amount: i128, price: i128, scalar: i128) -> Result<i128, MathError> {
    if amount < 0 {
        return Err(MathError::InvalidInput("swap amount must be non-negative"));
    }
    mul_floor(amount, price, scalar)
}

/// `true` when `value` is strictly under a positive dust floor. A floor of
/// zero disables the check.
#[must_use]
pub fn below_dust(value: i128, min_value: i128) -> bool {
    min_value > 0 && value < min_value
}

/// How much of `asset` can be sold: the seized underlying, and never the
/// reserve. `reserve` is zero for every asset but native XLM. A balance
/// that does not cover the reserve sells nothing.
#[must_use]
pub fn spendable(balance: i128, seized: i128, reserve: i128) -> i128 {
    if balance <= 0 || seized <= 0 || reserve < 0 {
        return 0;
    }
    let available = balance.saturating_sub(reserve);
    if available <= 0 {
        return 0;
    }
    available.min(seized)
}

/// The largest slippage, in basis points, at which
/// `floor(path_out * (10_000 - bps) / 10_000)` is still at least `floor`.
///
/// The swaps API accepts `1..=5000` and applies that slippage to its own
/// quote. When the oracle floor is stricter than the quote at the
/// operator's slippage, the next request uses this tighter value so the
/// built transaction's `amountOutMin` clears `floor`. `None` when no
/// legal slippage does, which includes a path quote below `floor`.
#[must_use]
pub fn slippage_to_hold(path_out: i128, floor: i128) -> Option<u32> {
    if path_out <= 0 || floor < 0 || floor > path_out {
        return None;
    }
    if floor == 0 {
        return Some(5_000);
    }
    let numerator = floor.checked_mul(BPS_DENOMINATOR)?;
    let ceil_div = numerator.checked_add(path_out - 1)?.checked_div(path_out)?;
    let room = BPS_DENOMINATOR.checked_sub(ceil_div)?;
    let bps = u32::try_from(room).ok()?;
    // The API accepts 1..=5000. Zero would be a floor equal to the quote,
    // which it will not express. Above 5000 the floor is under half the
    // quote, and the API's loosest setting still clears it.
    if (1..=5_000).contains(&bps) {
        return Some(bps);
    }
    if bps > 5_000 {
        let at_cap = path_out.checked_mul(BPS_DENOMINATOR - 5_000)? / BPS_DENOMINATOR;
        if at_cap >= floor {
            return Some(5_000);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    const SCALAR: i128 = 10_000_000;
    /// XLM at $0.10 and USDC at $1, both 7-decimal oracle prices.
    const XLM_PRICE: i128 = 1_000_000;
    const USDC_PRICE: i128 = 10_000_000;

    fn bound(amount: i128, path_out: i128, bps: u32) -> DestMin {
        dest_min(amount, XLM_PRICE, SCALAR, USDC_PRICE, SCALAR, path_out, bps).unwrap()
    }

    #[test]
    fn oracle_conversion_uses_integer_prices_and_decimals() {
        // 100 XLM * $0.10 / $1 = 10 USDC, both 7 decimals.
        let amount = 100 * SCALAR;
        let got = bound(amount, 10 * SCALAR, 100);
        // 10 USDC, and 1% under it, both in 7-decimal base units.
        assert_eq!(got.oracle_out, 100_000_000);
        assert_eq!(got.oracle_min, 99_000_000);
    }

    #[test]
    fn one_base_unit_does_not_round_through_a_float() {
        // 1 stroop of XLM at $0.10 against $1 USDC is worth 0 USDC base
        // units after the floor. The path quote of 0 is not below that.
        let got = bound(1, 0, 100);
        assert_eq!(got.oracle_out, 0);
        assert_eq!(got.required, 0);
    }

    #[test]
    fn the_stricter_floor_wins() {
        let amount = 100 * SCALAR;
        // Path pays 12 USDC, oracle says 10. The path's own slipped floor
        // is stricter.
        let generous = bound(amount, 12 * SCALAR, 100);
        assert!(generous.path_min > generous.oracle_min);
        assert_eq!(generous.required, generous.path_min);
        // Path pays 9.95 USDC: above the 9.9 oracle floor, and its own
        // slipped floor is under that oracle floor, so the oracle wins.
        let tight = bound(amount, 99_500_000, 100);
        assert!(tight.oracle_min > tight.path_min);
        assert_eq!(tight.required, tight.oracle_min);
    }

    #[test]
    fn a_path_quote_worse_than_the_slipped_oracle_is_refused() {
        let amount = 100 * SCALAR;
        let error = dest_min(
            amount, XLM_PRICE, SCALAR, USDC_PRICE, SCALAR,
            98_000_000, // 9.8 USDC, under the 9.9 floor at 100 bps
            100,
        )
        .unwrap_err();
        assert_eq!(error, BoundError::QuoteBelowOracle);
    }

    #[test]
    fn earnusdc_and_dejaaa_are_not_seven_decimals() {
        // 1.0 of a 13-decimal token (earnUSDC) priced at $1, bought as
        // 7-decimal USDC at $1, is 1.0 USDC. The same for 18-decimal
        // deJAAA. The amount sent to the quote is the token's own base
        // units; the oracle scale is applied separately.
        let usdc = 10_000_000_i128;
        let price = 10_000_000_i128;
        let earn = 10_000_000_000_000_i128;
        let earn_usdc = dest_min(earn, price, earn, price, usdc, usdc, 100).unwrap();
        assert_eq!(earn_usdc.oracle_out, usdc);
        let eighteen = 1_000_000_000_000_000_000_i128;
        let dejaaa = dest_min(eighteen, price, eighteen, price, usdc, usdc, 100).unwrap();
        assert_eq!(dejaaa.oracle_out, usdc);
    }

    #[test]
    fn a_different_decimal_scale_is_not_assumed_to_be_seven() {
        // Collateral has 7 decimals, the bid asset has 6, prices are the
        // oracle's 7-decimal quote of one whole token. 1.0 collateral at
        // price 2 against a bid price of 1 is 2.0 of the bid asset, in
        // the bid asset's own decimals.
        let got = dest_min(
            10_000_000, 20_000_000, 10_000_000, 10_000_000, 1_000_000, 2_000_000, 100,
        )
        .unwrap();
        assert_eq!(got.oracle_out, 2_000_000);
        assert_eq!(got.oracle_min, 1_980_000);
    }

    #[test]
    fn a_zero_price_is_an_error() {
        // A zero bid price, and a zero collateral price, which as a
        // multiplier would otherwise leave the path quote as the only floor.
        for (price_in, price_out) in [(XLM_PRICE, 0), (0, SCALAR)] {
            let error =
                dest_min(SCALAR, price_in, SCALAR, price_out, SCALAR, SCALAR, 100).unwrap_err();
            assert!(matches!(
                error,
                BoundError::Math(MathError::InvalidInput(_))
            ));
        }
    }

    #[test]
    fn dust_and_the_reserve() {
        assert!(!below_dust(100, 0));
        assert!(!below_dust(100, 100));
        assert!(below_dust(99, 100));
        // 80 held, 50 reserved, 40 seized: sell 30, not the reserve and
        // not more than was seized.
        assert_eq!(spendable(80, 40, 50), 30);
        assert_eq!(spendable(50, 40, 50), 0);
        assert_eq!(spendable(49, 40, 50), 0);
        assert_eq!(spendable(1_000, 40, 0), 40);
        assert_eq!(spendable(10, 40, 0), 10);
    }

    #[test]
    fn slippage_tightens_until_the_floor_holds() {
        // 1000 out, floor 990 is exactly 100 bps.
        assert_eq!(slippage_to_hold(1_000, 990), Some(100));
        // A floor equal to the quote cannot be expressed: 1bp loses a unit.
        assert_eq!(slippage_to_hold(100, 100), None);
        // 1bp of 100_000 is 10 units, so a floor 10 under the quote holds.
        assert_eq!(slippage_to_hold(100_000, 99_990), Some(1));
        // A floor under half the quote is still expressible at the API's
        // maximum slippage.
        assert_eq!(slippage_to_hold(100, 40), Some(5_000));
        assert_eq!(slippage_to_hold(100, 101), None);
        assert_eq!(slippage_to_hold(0, 0), None);
    }
}
