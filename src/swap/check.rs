//! Checks a swaps-API transaction before the filler key signs it.
//!
//! The service returns an unsigned envelope whose source, swapper and
//! recipient are the account it was asked to build for. This bot does not
//! sign that envelope: its sequence would race the filler's queue. It
//! checks the envelope, then submits the one operation through that queue,
//! which keeps the exact authorisation tree the operation already carries.
//!
//! The check is closed against the four mainnet DEX contracts Precept's
//! swaps API encodes for (`aquarius`, `sushi`, and `soroswap`'s router and
//! aggregator). Anything it cannot account for is a reason not to sign:
//! a fee-bump wrapper, a second operation, a source that is not the filler,
//! an unknown router or entry point, an empty or mismatched authorisation
//! tree, an account other than the filler, or arguments that do not match
//! the quoted assets, input amount, recipient and minimum out.

use stellar_xdr::{
    AccountId, ContractId, Hash, HostFunction, InvokeContractArgs, MuxedAccount, Operation,
    OperationBody, PublicKey, ScAddress, ScMapEntry, ScVal, SorobanAuthorizedFunction,
    SorobanAuthorizedInvocation, SorobanCredentials, TransactionEnvelope, Uint256,
};

use crate::chain::xdr::encode::from_base64;

/// Aquarius mainnet router (`swap_chained`).
pub const AQUARIUS_ROUTER: &str = "CBQDHNBFBZYE4MKPWBSJOPIYLW4SFSXAXUTSXJN76GNKYVYPCKWC6QUK";

/// SushiSwap V3 mainnet router (`swap_exact_input_single_hints`).
pub const SUSHI_ROUTER: &str = "CDMIM23WOUL5CZBKX3GOA3V5R5AMVIMTCP52KCDQORWELAPLJ27WZCHL";

/// Soroswap mainnet router (`swap_exact_tokens_for_tokens`, single path).
pub const SOROSWAP_ROUTER: &str = "CAG5LRYQ5JVEUI5TEID72EYOVX44TTUJT5BQR2J6J77FH65PCCFAJDDH";

/// Soroswap mainnet aggregator (`swap_exact_tokens_for_tokens`, split path).
pub const SOROSWAP_AGGREGATOR: &str = "CAYP3UWLJM7ZPTUKL6R6BFGTRWLZ46LRKOXTERI2K6BIJAWGYY62TXTO";

/// Why the envelope is not signed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum VerifyError {
    /// The base64 was not a transaction envelope.
    #[error("the swap transaction could not be decoded")]
    Decode,
    /// Not a plain v1 transaction. A fee bump is someone else's wrapper.
    #[error("the swap transaction is not a plain v1 envelope")]
    Envelope,
    /// Built for a different network than this bot is on.
    #[error("the swap transaction was built for a different network")]
    Network,
    /// The source account is not the filler, or it is muxed.
    #[error("the swap transaction's source account is not the filler")]
    Source,
    /// More or fewer than one operation, or the operation has its own source.
    #[error("the swap transaction is not one operation from the filler")]
    Operation,
    /// The call is not `InvokeHostFunction` calling a contract.
    #[error("the swap transaction does not invoke a contract")]
    Call,
    /// The target contract, entry point, or declared venue is not one of the
    /// pinned routers this bot trusts.
    #[error("the swap transaction invokes an unsupported router or entry point")]
    Router,
    /// The authorization tree is missing, uses non-source credentials, does
    /// not match the top-level call, or authorizes unexpected sub-invocations.
    #[error("the swap transaction's authorization tree does not match the quoted swap")]
    Auth,
    /// A `G…` address other than the filler (or a muxed/pool/claimable
    /// address) appears in the call or its authorisation.
    #[error("the swap transaction names an account other than the filler")]
    Destination,
    /// The router arguments do not match the quoted assets, amounts, route
    /// or minimum out.
    #[error("the swap transaction does not match the quoted assets and amounts")]
    Contents,
}

/// What the quote said the envelope must contain, and who may sign it.
pub struct ExpectedSwap<'a> {
    /// The bot's network passphrase.
    pub network_passphrase: &'a str,
    /// The passphrase the service said it built for.
    pub quoted_passphrase: &'a str,
    /// The venue the quote named (`aquarius`, `sushi`, or `soroswap`).
    pub source: &'a str,
    /// The filler's `G…` address.
    pub filler: &'a str,
    /// The collateral contract id.
    pub asset_in: &'a str,
    /// The bid-asset contract id.
    pub asset_out: &'a str,
    /// Base units sold. Must be strictly positive.
    pub amount_in: i128,
    /// The quote's `amountOutMin`. Must be at least [`Self::dest_min`].
    pub amount_out_min: i128,
    /// The floor this bot computed. The quote's minimum must clear it.
    pub dest_min: i128,
}

/// The operation to submit, after the envelope passed the check.
///
/// The returned operation always carries a single verified
/// `SorobanCredentials::SourceAccount` authorization entry, so
/// [`crate::chain::tx::Submitter`] never overwrites its auth from RPC
/// simulation.
///
/// # Errors
///
/// [`VerifyError`] for every envelope this bot will not sign.
pub fn verify_swap(xdr: &str, expected: &ExpectedSwap<'_>) -> Result<Operation, VerifyError> {
    if expected.quoted_passphrase != expected.network_passphrase {
        return Err(VerifyError::Network);
    }
    if expected.amount_in <= 0
        || expected.amount_out_min < expected.dest_min
        || expected.amount_out_min < 0
        || expected.asset_in == expected.asset_out
    {
        return Err(VerifyError::Contents);
    }
    let envelope: TransactionEnvelope = from_base64(xdr).map_err(|_| VerifyError::Decode)?;
    let TransactionEnvelope::Tx(envelope) = envelope else {
        return Err(VerifyError::Envelope);
    };
    if account_address(&envelope.tx.source_account)? != expected.filler {
        return Err(VerifyError::Source);
    }
    let mut operations = envelope.tx.operations.into_vec();
    let Some(operation) = operations.pop() else {
        return Err(VerifyError::Operation);
    };
    if !operations.is_empty() {
        return Err(VerifyError::Operation);
    }
    if let Some(source) = &operation.source_account {
        if account_address(source)? != expected.filler {
            return Err(VerifyError::Source);
        }
    }
    let OperationBody::InvokeHostFunction(call) = &operation.body else {
        return Err(VerifyError::Call);
    };
    let HostFunction::InvokeContract(invoke) = &call.host_function else {
        return Err(VerifyError::Call);
    };
    if call.auth.len() != 1 {
        return Err(VerifyError::Auth);
    }
    let auth = &call.auth[0];
    if !matches!(auth.credentials, SorobanCredentials::SourceAccount) {
        return Err(VerifyError::Auth);
    }
    let SorobanAuthorizedFunction::ContractFn(root_fn) = &auth.root_invocation.function else {
        return Err(VerifyError::Auth);
    };
    if root_fn != invoke {
        return Err(VerifyError::Auth);
    }
    for arg in &invoke.args {
        check_no_foreign_accounts(arg, expected.filler)?;
    }
    check_invocations_accounts(&auth.root_invocation.sub_invocations, expected.filler)?;

    let router = contract_address(&invoke.contract_address).ok_or(VerifyError::Router)?;
    let subs = auth.root_invocation.sub_invocations.as_slice();
    match (
        expected.source,
        router.as_str(),
        invoke.function_name.as_slice(),
    ) {
        ("aquarius", AQUARIUS_ROUTER, b"swap_chained") => {
            verify_aquarius(invoke, subs, expected)?;
        }
        ("sushi", SUSHI_ROUTER, b"swap_exact_input_single_hints") => {
            verify_sushi(invoke, subs, expected)?;
        }
        ("soroswap", SOROSWAP_ROUTER, b"swap_exact_tokens_for_tokens") => {
            verify_soroswap_router(invoke, subs, expected)?;
        }
        ("soroswap", SOROSWAP_AGGREGATOR, b"swap_exact_tokens_for_tokens") => {
            verify_soroswap_aggregator(invoke, subs, expected)?;
        }
        _ => return Err(VerifyError::Router),
    }
    Ok(operation)
}

/// Aquarius `swap_chained(user, swaps_chain, token_in, in_amount: u128, out_min: u128)`.
///
/// `in_amount` and `out_min` are `u128`, as
/// `services/swaps/internal/adapter/stellardex/aquarius/encode.go` encodes
/// them (`stellarrpc.U128Val`). An `i128` in either position is refused.
/// The nested token `transfer` stays `i128`: that is the SEP-41 amount,
/// and Sushi (`I128Val` on `amount_in` / `amount_out_minimum`) and
/// Soroswap (`I128Val` on both router amounts) keep `i128` throughout.
fn verify_aquarius(
    invoke: &InvokeContractArgs,
    subs: &[SorobanAuthorizedInvocation],
    expected: &ExpectedSwap<'_>,
) -> Result<(), VerifyError> {
    if invoke.args.len() != 5 {
        return Err(VerifyError::Contents);
    }
    require_account(&invoke.args[0], expected.filler)?;
    verify_aquarius_chain(&invoke.args[1], expected.asset_in, expected.asset_out)?;
    require_contract(&invoke.args[2], expected.asset_in)?;
    let amount_in = u128::try_from(expected.amount_in).map_err(|_| VerifyError::Contents)?;
    let out_min = u128::try_from(expected.amount_out_min).map_err(|_| VerifyError::Contents)?;
    if sc_u128(&invoke.args[3]) != Some(amount_in) || sc_u128(&invoke.args[4]) != Some(out_min) {
        return Err(VerifyError::Contents);
    }
    if subs.len() != 1 {
        return Err(VerifyError::Auth);
    }
    verify_transfer(
        &subs[0],
        expected.asset_in,
        expected.filler,
        Some(AQUARIUS_ROUTER),
        expected.amount_in,
    )
}

/// Checks `Vec<(Vec<Address>, BytesN<32>, Address)>` runs `asset_in` to `asset_out`.
fn verify_aquarius_chain(val: &ScVal, asset_in: &str, asset_out: &str) -> Result<(), VerifyError> {
    let ScVal::Vec(Some(hops)) = val else {
        return Err(VerifyError::Contents);
    };
    if hops.is_empty() {
        return Err(VerifyError::Contents);
    }
    let mut current = asset_in.to_string();
    for hop in hops.as_slice() {
        let ScVal::Vec(Some(parts)) = hop else {
            return Err(VerifyError::Contents);
        };
        if parts.len() != 3 {
            return Err(VerifyError::Contents);
        }
        let ScVal::Vec(Some(token_set)) = &parts[0] else {
            return Err(VerifyError::Contents);
        };
        if token_set.len() < 2 {
            return Err(VerifyError::Contents);
        }
        let ScVal::Bytes(pool_index) = &parts[1] else {
            return Err(VerifyError::Contents);
        };
        if pool_index.len() != 32 {
            return Err(VerifyError::Contents);
        }
        let step_out = sc_contract(&parts[2]).ok_or(VerifyError::Contents)?;
        let mut has_in = false;
        let mut has_out = false;
        for token in token_set.as_slice() {
            let id = sc_contract(token).ok_or(VerifyError::Contents)?;
            has_in |= id == current;
            has_out |= id == step_out;
        }
        if !has_in || !has_out {
            return Err(VerifyError::Contents);
        }
        current = step_out;
    }
    if current != asset_out {
        return Err(VerifyError::Contents);
    }
    Ok(())
}

/// SushiSwap V3 `swap_exact_input_single_hints(params, hints)`.
fn verify_sushi(
    invoke: &InvokeContractArgs,
    subs: &[SorobanAuthorizedInvocation],
    expected: &ExpectedSwap<'_>,
) -> Result<(), VerifyError> {
    if invoke.args.len() != 2 {
        return Err(VerifyError::Contents);
    }
    let ScVal::Map(Some(params)) = &invoke.args[0] else {
        return Err(VerifyError::Contents);
    };
    if params.len() != 9 {
        return Err(VerifyError::Contents);
    }
    let fields = params.as_slice();
    require_contract(
        map_field(fields, "token_in").ok_or(VerifyError::Contents)?,
        expected.asset_in,
    )?;
    require_contract(
        map_field(fields, "token_out").ok_or(VerifyError::Contents)?,
        expected.asset_out,
    )?;
    require_account(
        map_field(fields, "sender").ok_or(VerifyError::Contents)?,
        expected.filler,
    )?;
    require_account(
        map_field(fields, "recipient").ok_or(VerifyError::Contents)?,
        expected.filler,
    )?;
    if !matches!(map_field(fields, "fee"), Some(ScVal::U32(_)))
        || !matches!(map_field(fields, "deadline"), Some(ScVal::U64(d)) if *d > 0)
        || !matches!(
            map_field(fields, "sqrt_price_limit_x96"),
            Some(ScVal::U128(_))
        )
        || map_field(fields, "amount_in").and_then(sc_i128) != Some(expected.amount_in)
        || map_field(fields, "amount_out_minimum").and_then(sc_i128)
            != Some(expected.amount_out_min)
    {
        return Err(VerifyError::Contents);
    }
    verify_sushi_hints(&invoke.args[1])?;

    let zero_for_one = contract_bytes(expected.asset_in)? < contract_bytes(expected.asset_out)?;
    if subs.len() != 1 {
        return Err(VerifyError::Auth);
    }
    let pool_swap = &subs[0];
    let SorobanAuthorizedFunction::ContractFn(pool_fn) = &pool_swap.function else {
        return Err(VerifyError::Auth);
    };
    let pool_id = contract_address(&pool_fn.contract_address).ok_or(VerifyError::Auth)?;
    if pool_fn.function_name.as_slice() != b"swap" || pool_fn.args.len() != 6 {
        return Err(VerifyError::Auth);
    }
    if sc_account(&pool_fn.args[0]).as_deref() != Some(expected.filler)
        || sc_account(&pool_fn.args[1]).as_deref() != Some(expected.filler)
        || pool_fn.args[2] != ScVal::Bool(zero_for_one)
        || sc_i128(&pool_fn.args[3]) != Some(expected.amount_in)
        || !matches!(pool_fn.args[4], ScVal::U256(_))
        || pool_fn.args[5] != invoke.args[1]
    {
        return Err(VerifyError::Auth);
    }
    if pool_swap.sub_invocations.len() != 1 {
        return Err(VerifyError::Auth);
    }
    verify_transfer(
        &pool_swap.sub_invocations[0],
        expected.asset_in,
        expected.filler,
        Some(&pool_id),
        expected.amount_in,
    )
}

/// Checks `OracleHints{checkpoint: u32, checkpoint_min: u32, slot: u128}`.
fn verify_sushi_hints(val: &ScVal) -> Result<(), VerifyError> {
    let ScVal::Map(Some(hints)) = val else {
        return Err(VerifyError::Contents);
    };
    if hints.len() != 3 {
        return Err(VerifyError::Contents);
    }
    let fields = hints.as_slice();
    if !matches!(map_field(fields, "checkpoint"), Some(ScVal::U32(_)))
        || !matches!(map_field(fields, "checkpoint_min"), Some(ScVal::U32(_)))
        || !matches!(map_field(fields, "slot"), Some(ScVal::U128(_)))
    {
        return Err(VerifyError::Contents);
    }
    Ok(())
}

/// Soroswap router `swap_exact_tokens_for_tokens(amount_in, amount_out_min, path, to, deadline)`.
fn verify_soroswap_router(
    invoke: &InvokeContractArgs,
    subs: &[SorobanAuthorizedInvocation],
    expected: &ExpectedSwap<'_>,
) -> Result<(), VerifyError> {
    if invoke.args.len() != 5 {
        return Err(VerifyError::Contents);
    }
    if sc_i128(&invoke.args[0]) != Some(expected.amount_in)
        || sc_i128(&invoke.args[1]) != Some(expected.amount_out_min)
        || !matches!(invoke.args[4], ScVal::U64(d) if d > 0)
    {
        return Err(VerifyError::Contents);
    }
    verify_path(&invoke.args[2], expected.asset_in, expected.asset_out)?;
    require_account(&invoke.args[3], expected.filler)?;
    if subs.len() != 1 {
        return Err(VerifyError::Auth);
    }
    verify_transfer(
        &subs[0],
        expected.asset_in,
        expected.filler,
        None,
        expected.amount_in,
    )
}

/// Soroswap aggregator `swap_exact_tokens_for_tokens(token_in, token_out,
/// amount_in, amount_out_min, distribution, to, deadline)`.
fn verify_soroswap_aggregator(
    invoke: &InvokeContractArgs,
    subs: &[SorobanAuthorizedInvocation],
    expected: &ExpectedSwap<'_>,
) -> Result<(), VerifyError> {
    if invoke.args.len() != 7 {
        return Err(VerifyError::Contents);
    }
    require_contract(&invoke.args[0], expected.asset_in)?;
    require_contract(&invoke.args[1], expected.asset_out)?;
    let ScVal::U64(deadline) = invoke.args[6] else {
        return Err(VerifyError::Contents);
    };
    if sc_i128(&invoke.args[2]) != Some(expected.amount_in)
        || sc_i128(&invoke.args[3]) != Some(expected.amount_out_min)
        || deadline == 0
    {
        return Err(VerifyError::Contents);
    }
    require_account(&invoke.args[5], expected.filler)?;

    let ScVal::Vec(Some(dist)) = &invoke.args[4] else {
        return Err(VerifyError::Contents);
    };
    if dist.is_empty() {
        return Err(VerifyError::Contents);
    }
    let mut dist_paths = Vec::with_capacity(dist.len());
    for entry in dist.as_slice() {
        let ScVal::Map(Some(fields)) = entry else {
            return Err(VerifyError::Contents);
        };
        if fields.len() != 4 {
            return Err(VerifyError::Contents);
        }
        let entries = fields.as_slice();
        if map_field(entries, "bytes") != Some(&ScVal::Void)
            || !matches!(map_field(entries, "parts"), Some(ScVal::U32(p)) if *p > 0)
            || map_field(entries, "protocol_id") != Some(&ScVal::U32(0))
        {
            return Err(VerifyError::Contents);
        }
        let path = map_field(entries, "path").ok_or(VerifyError::Contents)?;
        verify_path(path, expected.asset_in, expected.asset_out)?;
        dist_paths.push(path);
    }
    if subs.len() != dist_paths.len() {
        return Err(VerifyError::Auth);
    }
    let mut total_in: i128 = 0;
    for (leg, dist_path) in subs.iter().zip(dist_paths.iter()) {
        let SorobanAuthorizedFunction::ContractFn(leg_fn) = &leg.function else {
            return Err(VerifyError::Auth);
        };
        if contract_address(&leg_fn.contract_address).as_deref() != Some(SOROSWAP_ROUTER)
            || leg_fn.function_name.as_slice() != b"swap_exact_tokens_for_tokens"
            || leg_fn.args.len() != 5
        {
            return Err(VerifyError::Auth);
        }
        let Some(share) = sc_i128(&leg_fn.args[0]).filter(|&amount| amount > 0) else {
            return Err(VerifyError::Auth);
        };
        if sc_i128(&leg_fn.args[1]) != Some(0)
            || &leg_fn.args[2] != *dist_path
            || sc_account(&leg_fn.args[3]).as_deref() != Some(expected.filler)
            || leg_fn.args[4] != ScVal::U64(deadline)
        {
            return Err(VerifyError::Auth);
        }
        if leg.sub_invocations.len() != 1 {
            return Err(VerifyError::Auth);
        }
        verify_transfer(
            &leg.sub_invocations[0],
            expected.asset_in,
            expected.filler,
            None,
            share,
        )?;
        total_in = total_in.checked_add(share).ok_or(VerifyError::Auth)?;
    }
    if total_in != expected.amount_in {
        return Err(VerifyError::Auth);
    }
    Ok(())
}

/// Checks `token.transfer(filler, recipient_contract, amount)` with no child
/// authorizations. When `recipient` is `None`, any contract address is
/// accepted (the pinned router resolves its own pool contract on chain); a
/// `G…` account is always refused.
fn verify_transfer(
    invocation: &SorobanAuthorizedInvocation,
    token: &str,
    filler: &str,
    recipient: Option<&str>,
    amount: i128,
) -> Result<(), VerifyError> {
    if !invocation.sub_invocations.is_empty() {
        return Err(VerifyError::Auth);
    }
    let SorobanAuthorizedFunction::ContractFn(call) = &invocation.function else {
        return Err(VerifyError::Auth);
    };
    if contract_address(&call.contract_address).as_deref() != Some(token)
        || call.function_name.as_slice() != b"transfer"
        || call.args.len() != 3
    {
        return Err(VerifyError::Auth);
    }
    if sc_account(&call.args[0]).as_deref() != Some(filler)
        || sc_i128(&call.args[2]) != Some(amount)
    {
        return Err(VerifyError::Auth);
    }
    let to = sc_contract(&call.args[1]).ok_or(VerifyError::Auth)?;
    if let Some(expected_to) = recipient {
        if to != expected_to {
            return Err(VerifyError::Auth);
        }
    }
    Ok(())
}

/// Checks `Vec<Address>` holds at least two contract ids, starting at
/// `asset_in` and ending at `asset_out`.
fn verify_path(val: &ScVal, asset_in: &str, asset_out: &str) -> Result<(), VerifyError> {
    let ScVal::Vec(Some(items)) = val else {
        return Err(VerifyError::Contents);
    };
    if items.len() < 2 {
        return Err(VerifyError::Contents);
    }
    let mut first = None;
    let mut last = None;
    for item in items.as_slice() {
        let id = sc_contract(item).ok_or(VerifyError::Contents)?;
        if first.is_none() {
            first = Some(id.clone());
        }
        last = Some(id);
    }
    if first.as_deref() != Some(asset_in) || last.as_deref() != Some(asset_out) {
        return Err(VerifyError::Contents);
    }
    Ok(())
}

fn check_invocations_accounts(
    invocations: &[SorobanAuthorizedInvocation],
    filler: &str,
) -> Result<(), VerifyError> {
    for invocation in invocations {
        if let SorobanAuthorizedFunction::ContractFn(call) = &invocation.function {
            check_address_account(&call.contract_address, filler)?;
            for arg in &call.args {
                check_no_foreign_accounts(arg, filler)?;
            }
        }
        check_invocations_accounts(&invocation.sub_invocations, filler)?;
    }
    Ok(())
}

fn check_no_foreign_accounts(val: &ScVal, filler: &str) -> Result<(), VerifyError> {
    match val {
        ScVal::Address(address) => check_address_account(address, filler),
        ScVal::Vec(Some(items)) => {
            for item in items.as_slice() {
                check_no_foreign_accounts(item, filler)?;
            }
            Ok(())
        }
        ScVal::Map(Some(entries)) => {
            for entry in entries.as_slice() {
                check_no_foreign_accounts(&entry.key, filler)?;
                check_no_foreign_accounts(&entry.val, filler)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn check_address_account(address: &ScAddress, filler: &str) -> Result<(), VerifyError> {
    match address {
        ScAddress::Account(account) if account.to_string() == filler => Ok(()),
        ScAddress::Contract(_) => Ok(()),
        _ => Err(VerifyError::Destination),
    }
}

fn account_address(account: &MuxedAccount) -> Result<String, VerifyError> {
    match account {
        MuxedAccount::Ed25519(Uint256(bytes)) => {
            Ok(AccountId(PublicKey::PublicKeyTypeEd25519(Uint256(*bytes))).to_string())
        }
        MuxedAccount::MuxedEd25519(_) => Err(VerifyError::Source),
    }
}

fn contract_address(address: &ScAddress) -> Option<String> {
    match address {
        ScAddress::Contract(ContractId(Hash(bytes))) => {
            Some(stellar_strkey::Contract(*bytes).to_string())
        }
        _ => None,
    }
}

fn contract_bytes(contract_id: &str) -> Result<[u8; 32], VerifyError> {
    stellar_strkey::Contract::from_string(contract_id)
        .map(|contract| contract.0)
        .map_err(|_| VerifyError::Contents)
}

fn sc_account(val: &ScVal) -> Option<String> {
    match val {
        ScVal::Address(ScAddress::Account(account)) => Some(account.to_string()),
        _ => None,
    }
}

fn sc_contract(val: &ScVal) -> Option<String> {
    match val {
        ScVal::Address(address) => contract_address(address),
        _ => None,
    }
}

fn sc_i128(val: &ScVal) -> Option<i128> {
    match val {
        ScVal::I128(parts) => Some(i128::from(parts)),
        _ => None,
    }
}

fn sc_u128(val: &ScVal) -> Option<u128> {
    match val {
        ScVal::U128(parts) => Some((u128::from(parts.hi) << 64) | u128::from(parts.lo)),
        _ => None,
    }
}

fn require_account(val: &ScVal, expected: &str) -> Result<(), VerifyError> {
    match sc_account(val) {
        Some(account) if account == expected => Ok(()),
        Some(_) => Err(VerifyError::Destination),
        None => Err(VerifyError::Contents),
    }
}

fn require_contract(val: &ScVal, expected: &str) -> Result<(), VerifyError> {
    if sc_contract(val).as_deref() == Some(expected) {
        Ok(())
    } else {
        Err(VerifyError::Contents)
    }
}

fn map_field<'a>(entries: &'a [ScMapEntry], name: &str) -> Option<&'a ScVal> {
    entries.iter().find_map(|entry| match &entry.key {
        ScVal::Symbol(symbol) if symbol.as_slice() == name.as_bytes() => Some(&entry.val),
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use stellar_xdr::{
        BytesM, InvokeHostFunctionOp, Memo, Preconditions, ScBytes, ScMap, ScSymbol, ScVec,
        SequenceNumber, SorobanAuthorizationEntry, StringM, Transaction, TransactionExt,
        TransactionV1Envelope, UInt128Parts, UInt256Parts, VecM,
    };

    use crate::chain::signer::Signer;
    use crate::chain::xdr::encode::{address, i128_val, to_base64};

    const PASSPHRASE: &str = "Standalone Network ; February 2017";

    fn signer() -> Signer {
        Signer::from_secret(
            &stellar_strkey::ed25519::PrivateKey(
                ed25519_dalek::SigningKey::from_bytes(&[7_u8; 32]).to_bytes(),
            )
            .to_string(),
        )
        .unwrap()
    }

    fn other_signer() -> Signer {
        Signer::from_secret(
            &stellar_strkey::ed25519::PrivateKey(
                ed25519_dalek::SigningKey::from_bytes(&[9_u8; 32]).to_bytes(),
            )
            .to_string(),
        )
        .unwrap()
    }

    fn contract(byte: u8) -> String {
        stellar_strkey::Contract([byte; 32]).to_string()
    }

    fn sc_address(id: &str) -> ScAddress {
        let ScVal::Address(addr) = address(id).unwrap() else {
            panic!("not an address");
        };
        addr
    }

    fn u128_val(value: u128) -> ScVal {
        ScVal::U128(UInt128Parts {
            hi: u64::try_from(value >> 64).unwrap(),
            lo: u64::try_from(value & u128::from(u64::MAX)).unwrap(),
        })
    }

    fn sym(name: &str) -> ScVal {
        ScVal::Symbol(ScSymbol(StringM::try_from(name).unwrap()))
    }

    fn sc_vec(items: Vec<ScVal>) -> ScVal {
        ScVal::Vec(Some(ScVec(VecM::try_from(items).unwrap())))
    }

    fn sc_map(entries: Vec<(&str, ScVal)>) -> ScVal {
        let entries: Vec<ScMapEntry> = entries
            .into_iter()
            .map(|(key, val)| ScMapEntry { key: sym(key), val })
            .collect();
        ScVal::Map(Some(ScMap(VecM::try_from(entries).unwrap())))
    }

    fn invoke_args(contract_id: &str, function: &str, args: Vec<ScVal>) -> InvokeContractArgs {
        InvokeContractArgs {
            contract_address: sc_address(contract_id),
            function_name: ScSymbol(StringM::try_from(function).unwrap()),
            args: VecM::try_from(args).unwrap(),
        }
    }

    fn transfer_auth(
        token: &str,
        from: &str,
        to: &str,
        amount: i128,
    ) -> SorobanAuthorizedInvocation {
        SorobanAuthorizedInvocation {
            function: SorobanAuthorizedFunction::ContractFn(invoke_args(
                token,
                "transfer",
                vec![
                    address(from).unwrap(),
                    address(to).unwrap(),
                    i128_val(amount),
                ],
            )),
            sub_invocations: VecM::default(),
        }
    }

    fn op_with_auth(
        invoke: InvokeContractArgs,
        subs: Vec<SorobanAuthorizedInvocation>,
    ) -> Operation {
        let auth = SorobanAuthorizationEntry {
            credentials: SorobanCredentials::SourceAccount,
            root_invocation: SorobanAuthorizedInvocation {
                function: SorobanAuthorizedFunction::ContractFn(invoke.clone()),
                sub_invocations: VecM::try_from(subs).unwrap(),
            },
        };
        Operation {
            source_account: None,
            body: OperationBody::InvokeHostFunction(InvokeHostFunctionOp {
                host_function: HostFunction::InvokeContract(invoke),
                auth: VecM::try_from(vec![auth]).unwrap(),
            }),
        }
    }

    fn envelope(source: &Signer, operation: Operation) -> String {
        let tx = Transaction {
            source_account: source.muxed(),
            fee: 100,
            seq_num: SequenceNumber(1),
            cond: Preconditions::None,
            memo: Memo::None,
            operations: VecM::try_from(vec![operation]).unwrap(),
            ext: TransactionExt::V0,
        };
        to_base64(&TransactionEnvelope::Tx(TransactionV1Envelope {
            tx,
            signatures: VecM::default(),
        }))
        .unwrap()
    }

    fn expected<'a>(
        source: &'a str,
        filler: &'a str,
        asset_in: &'a str,
        asset_out: &'a str,
        quoted: &'a str,
    ) -> ExpectedSwap<'a> {
        ExpectedSwap {
            network_passphrase: PASSPHRASE,
            quoted_passphrase: quoted,
            source,
            filler,
            asset_in,
            asset_out,
            amount_in: 5_000_000,
            amount_out_min: 4_000_000,
            dest_min: 3_900_000,
        }
    }

    fn soroswap_router_op(
        filler: &str,
        asset_in: &str,
        asset_out: &str,
        amount_in: i128,
        out_min: i128,
    ) -> Operation {
        let invoke = invoke_args(
            SOROSWAP_ROUTER,
            "swap_exact_tokens_for_tokens",
            vec![
                i128_val(amount_in),
                i128_val(out_min),
                sc_vec(vec![
                    address(asset_in).unwrap(),
                    address(asset_out).unwrap(),
                ]),
                address(filler).unwrap(),
                ScVal::U64(1_800_000_000),
            ],
        );
        op_with_auth(
            invoke,
            vec![transfer_auth(asset_in, filler, &contract(77), amount_in)],
        )
    }

    #[test]
    fn aquarius_u128_swap_is_accepted() {
        let filler = signer();
        let asset_in = contract(1);
        let mid = contract(2);
        let asset_out = contract(3);
        let hop1 = sc_vec(vec![
            sc_vec(vec![address(&asset_in).unwrap(), address(&mid).unwrap()]),
            ScVal::Bytes(ScBytes(BytesM::try_from(vec![0xaa; 32]).unwrap())),
            address(&mid).unwrap(),
        ]);
        let hop2 = sc_vec(vec![
            sc_vec(vec![address(&mid).unwrap(), address(&asset_out).unwrap()]),
            ScVal::Bytes(ScBytes(BytesM::try_from(vec![0xbb; 32]).unwrap())),
            address(&asset_out).unwrap(),
        ]);
        let invoke = invoke_args(
            AQUARIUS_ROUTER,
            "swap_chained",
            vec![
                address(filler.address()).unwrap(),
                sc_vec(vec![hop1, hop2]),
                address(&asset_in).unwrap(),
                u128_val(5_000_000),
                u128_val(4_000_000),
            ],
        );
        let op = op_with_auth(
            invoke,
            vec![transfer_auth(
                &asset_in,
                filler.address(),
                AQUARIUS_ROUTER,
                5_000_000,
            )],
        );
        let xdr = envelope(&filler, op);
        let checked = verify_swap(
            &xdr,
            &expected(
                "aquarius",
                filler.address(),
                &asset_in,
                &asset_out,
                PASSPHRASE,
            ),
        )
        .unwrap();
        assert!(matches!(checked.body, OperationBody::InvokeHostFunction(_)));
    }

    #[test]
    fn an_i128_aquarius_amount_is_rejected() {
        let filler = signer();
        let asset_in = contract(1);
        let asset_out = contract(3);
        let hop = sc_vec(vec![
            sc_vec(vec![
                address(&asset_in).unwrap(),
                address(&asset_out).unwrap(),
            ]),
            ScVal::Bytes(ScBytes(BytesM::try_from(vec![0xaa; 32]).unwrap())),
            address(&asset_out).unwrap(),
        ]);
        let aquarius = invoke_args(
            AQUARIUS_ROUTER,
            "swap_chained",
            vec![
                address(filler.address()).unwrap(),
                sc_vec(vec![hop]),
                address(&asset_in).unwrap(),
                i128_val(5_000_000),
                i128_val(4_000_000),
            ],
        );
        let xdr = envelope(
            &filler,
            op_with_auth(
                aquarius,
                vec![transfer_auth(
                    &asset_in,
                    filler.address(),
                    AQUARIUS_ROUTER,
                    5_000_000,
                )],
            ),
        );
        assert_eq!(
            verify_swap(
                &xdr,
                &expected(
                    "aquarius",
                    filler.address(),
                    &asset_in,
                    &asset_out,
                    PASSPHRASE
                ),
            )
            .unwrap_err(),
            VerifyError::Contents
        );
    }

    #[test]
    fn a_u128_sushi_amount_is_rejected() {
        let filler = signer();
        let asset_in = contract(1);
        let asset_out = contract(3);
        let params = sc_map(vec![
            ("amount_in", u128_val(5_000_000)),
            ("amount_out_minimum", u128_val(4_000_000)),
            ("deadline", ScVal::U64(1_800_000_000)),
            ("fee", ScVal::U32(3_000)),
            ("recipient", address(filler.address()).unwrap()),
            ("sender", address(filler.address()).unwrap()),
            ("sqrt_price_limit_x96", u128_val(0)),
            ("token_in", address(&asset_in).unwrap()),
            ("token_out", address(&asset_out).unwrap()),
        ]);
        let hints = sc_map(vec![
            ("checkpoint", ScVal::U32(1)),
            ("checkpoint_min", ScVal::U32(0)),
            ("slot", u128_val(10)),
        ]);
        let sushi = invoke_args(
            SUSHI_ROUTER,
            "swap_exact_input_single_hints",
            vec![params, hints],
        );
        let xdr = envelope(&filler, op_with_auth(sushi, vec![]));
        assert_eq!(
            verify_swap(
                &xdr,
                &expected("sushi", filler.address(), &asset_in, &asset_out, PASSPHRASE),
            )
            .unwrap_err(),
            VerifyError::Contents
        );
    }

    #[test]
    fn a_u128_soroswap_amount_is_rejected() {
        let filler = signer();
        let asset_in = contract(1);
        let asset_out = contract(3);
        let soroswap = invoke_args(
            SOROSWAP_ROUTER,
            "swap_exact_tokens_for_tokens",
            vec![
                u128_val(5_000_000),
                u128_val(4_000_000),
                sc_vec(vec![
                    address(&asset_in).unwrap(),
                    address(&asset_out).unwrap(),
                ]),
                address(filler.address()).unwrap(),
                ScVal::U64(1_800_000_000),
            ],
        );
        let xdr = envelope(
            &filler,
            op_with_auth(
                soroswap,
                vec![transfer_auth(
                    &asset_in,
                    filler.address(),
                    &contract(77),
                    5_000_000,
                )],
            ),
        );
        assert_eq!(
            verify_swap(
                &xdr,
                &expected(
                    "soroswap",
                    filler.address(),
                    &asset_in,
                    &asset_out,
                    PASSPHRASE
                ),
            )
            .unwrap_err(),
            VerifyError::Contents
        );
    }

    #[test]
    fn sushi_swap_with_hints_and_pool_auth_is_accepted() {
        let filler = signer();
        let asset_in = contract(1);
        let asset_out = contract(2);
        let pool = contract(44);
        let params = sc_map(vec![
            ("amount_in", i128_val(5_000_000)),
            ("amount_out_minimum", i128_val(4_000_000)),
            ("deadline", ScVal::U64(1_800_000_000)),
            ("fee", ScVal::U32(3_000)),
            ("recipient", address(filler.address()).unwrap()),
            ("sender", address(filler.address()).unwrap()),
            ("sqrt_price_limit_x96", u128_val(0)),
            ("token_in", address(&asset_in).unwrap()),
            ("token_out", address(&asset_out).unwrap()),
        ]);
        let hints = sc_map(vec![
            ("checkpoint", ScVal::U32(1)),
            ("checkpoint_min", ScVal::U32(0)),
            ("slot", u128_val(10)),
        ]);
        let invoke = invoke_args(
            SUSHI_ROUTER,
            "swap_exact_input_single_hints",
            vec![params, hints.clone()],
        );
        let pool_swap = SorobanAuthorizedInvocation {
            function: SorobanAuthorizedFunction::ContractFn(invoke_args(
                &pool,
                "swap",
                vec![
                    address(filler.address()).unwrap(),
                    address(filler.address()).unwrap(),
                    ScVal::Bool(true),
                    i128_val(5_000_000),
                    ScVal::U256(UInt256Parts {
                        hi_hi: 0,
                        hi_lo: 0,
                        lo_hi: 0,
                        lo_lo: 1,
                    }),
                    hints,
                ],
            )),
            sub_invocations: VecM::try_from(vec![transfer_auth(
                &asset_in,
                filler.address(),
                &pool,
                5_000_000,
            )])
            .unwrap(),
        };
        let xdr = envelope(&filler, op_with_auth(invoke, vec![pool_swap]));
        let checked = verify_swap(
            &xdr,
            &expected("sushi", filler.address(), &asset_in, &asset_out, PASSPHRASE),
        )
        .unwrap();
        assert!(matches!(checked.body, OperationBody::InvokeHostFunction(_)));
    }

    #[test]
    fn soroswap_router_swap_is_accepted() {
        let filler = signer();
        let asset_in = contract(1);
        let asset_out = contract(3);

        let router_xdr = envelope(
            &filler,
            soroswap_router_op(
                filler.address(),
                &asset_in,
                &asset_out,
                5_000_000,
                4_000_000,
            ),
        );
        verify_swap(
            &router_xdr,
            &expected(
                "soroswap",
                filler.address(),
                &asset_in,
                &asset_out,
                PASSPHRASE,
            ),
        )
        .unwrap();
    }

    #[test]
    fn soroswap_aggregator_split_swap_is_accepted() {
        let filler = signer();
        let asset_in = contract(1);
        let mid = contract(2);
        let asset_out = contract(3);

        let path_a = sc_vec(vec![
            address(&asset_in).unwrap(),
            address(&asset_out).unwrap(),
        ]);
        let path_b = sc_vec(vec![
            address(&asset_in).unwrap(),
            address(&mid).unwrap(),
            address(&asset_out).unwrap(),
        ]);
        let dist = sc_vec(vec![
            sc_map(vec![
                ("bytes", ScVal::Void),
                ("parts", ScVal::U32(3)),
                ("path", path_a.clone()),
                ("protocol_id", ScVal::U32(0)),
            ]),
            sc_map(vec![
                ("bytes", ScVal::Void),
                ("parts", ScVal::U32(7)),
                ("path", path_b.clone()),
                ("protocol_id", ScVal::U32(0)),
            ]),
        ]);
        let deadline = 1_800_000_000_u64;
        let invoke = invoke_args(
            SOROSWAP_AGGREGATOR,
            "swap_exact_tokens_for_tokens",
            vec![
                address(&asset_in).unwrap(),
                address(&asset_out).unwrap(),
                i128_val(5_000_000),
                i128_val(4_000_000),
                dist,
                address(filler.address()).unwrap(),
                ScVal::U64(deadline),
            ],
        );
        let leg_a = SorobanAuthorizedInvocation {
            function: SorobanAuthorizedFunction::ContractFn(invoke_args(
                SOROSWAP_ROUTER,
                "swap_exact_tokens_for_tokens",
                vec![
                    i128_val(1_500_000),
                    i128_val(0),
                    path_a,
                    address(filler.address()).unwrap(),
                    ScVal::U64(deadline),
                ],
            )),
            sub_invocations: VecM::try_from(vec![transfer_auth(
                &asset_in,
                filler.address(),
                &contract(70),
                1_500_000,
            )])
            .unwrap(),
        };
        let leg_b = SorobanAuthorizedInvocation {
            function: SorobanAuthorizedFunction::ContractFn(invoke_args(
                SOROSWAP_ROUTER,
                "swap_exact_tokens_for_tokens",
                vec![
                    i128_val(3_500_000),
                    i128_val(0),
                    path_b,
                    address(filler.address()).unwrap(),
                    ScVal::U64(deadline),
                ],
            )),
            sub_invocations: VecM::try_from(vec![transfer_auth(
                &asset_in,
                filler.address(),
                &contract(71),
                3_500_000,
            )])
            .unwrap(),
        };
        let agg_xdr = envelope(&filler, op_with_auth(invoke, vec![leg_a, leg_b]));
        verify_swap(
            &agg_xdr,
            &expected(
                "soroswap",
                filler.address(),
                &asset_in,
                &asset_out,
                PASSPHRASE,
            ),
        )
        .unwrap();
    }

    #[test]
    fn unknown_router_and_mismatched_source_are_refused() {
        let filler = signer();
        let asset_in = contract(1);
        let asset_out = contract(2);

        // Arbitrary contract carrying all the right values as arguments.
        let evil = invoke_args(
            &contract(99),
            "swap_exact_tokens_for_tokens",
            vec![
                i128_val(5_000_000),
                i128_val(4_000_000),
                sc_vec(vec![
                    address(&asset_in).unwrap(),
                    address(&asset_out).unwrap(),
                ]),
                address(filler.address()).unwrap(),
                ScVal::U64(1_800_000_000),
            ],
        );
        let evil_xdr = envelope(
            &filler,
            op_with_auth(
                evil,
                vec![transfer_auth(
                    &asset_in,
                    filler.address(),
                    &contract(99),
                    5_000_000,
                )],
            ),
        );
        assert_eq!(
            verify_swap(
                &evil_xdr,
                &expected(
                    "soroswap",
                    filler.address(),
                    &asset_in,
                    &asset_out,
                    PASSPHRASE
                ),
            )
            .unwrap_err(),
            VerifyError::Router
        );

        // Valid Soroswap envelope claimed to be from Aquarius.
        let soroswap_xdr = envelope(
            &filler,
            soroswap_router_op(
                filler.address(),
                &asset_in,
                &asset_out,
                5_000_000,
                4_000_000,
            ),
        );
        assert_eq!(
            verify_swap(
                &soroswap_xdr,
                &expected(
                    "aquarius",
                    filler.address(),
                    &asset_in,
                    &asset_out,
                    PASSPHRASE
                ),
            )
            .unwrap_err(),
            VerifyError::Router
        );
    }

    #[test]
    fn swapped_amounts_and_empty_or_extra_auth_are_refused() {
        let filler = signer();
        let asset_in = contract(1);
        let asset_out = contract(2);

        // Swapped amount_in and amount_out_min fails semantic position check.
        let swapped = envelope(
            &filler,
            soroswap_router_op(
                filler.address(),
                &asset_in,
                &asset_out,
                4_000_000,
                5_000_000,
            ),
        );
        assert_eq!(
            verify_swap(
                &swapped,
                &expected(
                    "soroswap",
                    filler.address(),
                    &asset_in,
                    &asset_out,
                    PASSPHRASE
                ),
            )
            .unwrap_err(),
            VerifyError::Contents
        );

        // Empty auth would let Submitter::assemble accept arbitrary RPC auth.
        let mut op = soroswap_router_op(
            filler.address(),
            &asset_in,
            &asset_out,
            5_000_000,
            4_000_000,
        );
        if let OperationBody::InvokeHostFunction(ref mut call) = op.body {
            call.auth = VecM::default();
        }
        assert_eq!(
            verify_swap(
                &envelope(&filler, op),
                &expected(
                    "soroswap",
                    filler.address(),
                    &asset_in,
                    &asset_out,
                    PASSPHRASE
                ),
            )
            .unwrap_err(),
            VerifyError::Auth
        );

        // Extra unauthorized transfer in the auth tree is refused.
        let invoke = invoke_args(
            SOROSWAP_ROUTER,
            "swap_exact_tokens_for_tokens",
            vec![
                i128_val(5_000_000),
                i128_val(4_000_000),
                sc_vec(vec![
                    address(&asset_in).unwrap(),
                    address(&asset_out).unwrap(),
                ]),
                address(filler.address()).unwrap(),
                ScVal::U64(1_800_000_000),
            ],
        );
        let extra_auth = envelope(
            &filler,
            op_with_auth(
                invoke,
                vec![
                    transfer_auth(&asset_in, filler.address(), &contract(77), 5_000_000),
                    transfer_auth(&asset_out, filler.address(), &contract(88), 1_000_000),
                ],
            ),
        );
        assert_eq!(
            verify_swap(
                &extra_auth,
                &expected(
                    "soroswap",
                    filler.address(),
                    &asset_in,
                    &asset_out,
                    PASSPHRASE
                ),
            )
            .unwrap_err(),
            VerifyError::Auth
        );
    }

    #[test]
    fn another_account_anywhere_in_the_call_is_refused() {
        let filler = signer();
        let other = other_signer();
        let asset_in = contract(1);
        let asset_out = contract(2);
        let invoke = invoke_args(
            SOROSWAP_ROUTER,
            "swap_exact_tokens_for_tokens",
            vec![
                i128_val(5_000_000),
                i128_val(4_000_000),
                sc_vec(vec![
                    address(&asset_in).unwrap(),
                    address(&asset_out).unwrap(),
                ]),
                address(other.address()).unwrap(),
                ScVal::U64(1_800_000_000),
            ],
        );
        let xdr = envelope(
            &filler,
            op_with_auth(
                invoke,
                vec![transfer_auth(
                    &asset_in,
                    filler.address(),
                    &contract(77),
                    5_000_000,
                )],
            ),
        );
        let error = verify_swap(
            &xdr,
            &expected(
                "soroswap",
                filler.address(),
                &asset_in,
                &asset_out,
                PASSPHRASE,
            ),
        )
        .unwrap_err();
        assert_eq!(error, VerifyError::Destination);
    }

    #[test]
    fn a_minimum_below_the_floor_is_refused_before_the_envelope_matters() {
        let filler = signer();
        let asset_in = contract(1);
        let asset_out = contract(2);
        let mut expected = expected(
            "soroswap",
            filler.address(),
            &asset_in,
            &asset_out,
            PASSPHRASE,
        );
        expected.amount_out_min = expected.dest_min - 1;
        let error = verify_swap("AAAA", &expected).unwrap_err();
        assert_eq!(error, VerifyError::Contents);
    }

    #[test]
    fn a_different_network_is_refused() {
        let filler = signer();
        let asset_in = contract(1);
        let asset_out = contract(2);
        let error = verify_swap(
            "AAAA",
            &expected(
                "soroswap",
                filler.address(),
                &asset_in,
                &asset_out,
                "Public Global Stellar Network ; September 2015",
            ),
        )
        .unwrap_err();
        assert_eq!(error, VerifyError::Network);
    }

    #[test]
    fn sushi_wrong_direction_is_refused() {
        let filler = signer();
        let asset_in = contract(1);
        let asset_out = contract(2);
        let pool = contract(44);

        // asset_in < asset_out so zero_for_one must be true; false is refused.
        let params = sc_map(vec![
            ("amount_in", i128_val(5_000_000)),
            ("amount_out_minimum", i128_val(4_000_000)),
            ("deadline", ScVal::U64(1_800_000_000)),
            ("fee", ScVal::U32(3_000)),
            ("recipient", address(filler.address()).unwrap()),
            ("sender", address(filler.address()).unwrap()),
            ("sqrt_price_limit_x96", u128_val(0)),
            ("token_in", address(&asset_in).unwrap()),
            ("token_out", address(&asset_out).unwrap()),
        ]);
        let hints = sc_map(vec![
            ("checkpoint", ScVal::U32(1)),
            ("checkpoint_min", ScVal::U32(0)),
            ("slot", u128_val(10)),
        ]);
        let invoke = invoke_args(
            SUSHI_ROUTER,
            "swap_exact_input_single_hints",
            vec![params, hints.clone()],
        );
        let bad_dir = SorobanAuthorizedInvocation {
            function: SorobanAuthorizedFunction::ContractFn(invoke_args(
                &pool,
                "swap",
                vec![
                    address(filler.address()).unwrap(),
                    address(filler.address()).unwrap(),
                    ScVal::Bool(false),
                    i128_val(5_000_000),
                    ScVal::U256(UInt256Parts {
                        hi_hi: 0,
                        hi_lo: 0,
                        lo_hi: 0,
                        lo_lo: 1,
                    }),
                    hints,
                ],
            )),
            sub_invocations: VecM::try_from(vec![transfer_auth(
                &asset_in,
                filler.address(),
                &pool,
                5_000_000,
            )])
            .unwrap(),
        };
        assert_eq!(
            verify_swap(
                &envelope(&filler, op_with_auth(invoke, vec![bad_dir])),
                &expected("sushi", filler.address(), &asset_in, &asset_out, PASSPHRASE),
            )
            .unwrap_err(),
            VerifyError::Auth
        );
    }

    #[test]
    fn soroswap_aggregator_bad_share_sum_is_refused() {
        let filler = signer();
        let asset_in = contract(1);
        let asset_out = contract(2);

        let path = sc_vec(vec![
            address(&asset_in).unwrap(),
            address(&asset_out).unwrap(),
        ]);
        let dist = sc_vec(vec![sc_map(vec![
            ("bytes", ScVal::Void),
            ("parts", ScVal::U32(1)),
            ("path", path.clone()),
            ("protocol_id", ScVal::U32(0)),
        ])]);
        let agg = invoke_args(
            SOROSWAP_AGGREGATOR,
            "swap_exact_tokens_for_tokens",
            vec![
                address(&asset_in).unwrap(),
                address(&asset_out).unwrap(),
                i128_val(5_000_000),
                i128_val(4_000_000),
                dist,
                address(filler.address()).unwrap(),
                ScVal::U64(1_800_000_000),
            ],
        );
        let over_leg = SorobanAuthorizedInvocation {
            function: SorobanAuthorizedFunction::ContractFn(invoke_args(
                SOROSWAP_ROUTER,
                "swap_exact_tokens_for_tokens",
                vec![
                    i128_val(6_000_000),
                    i128_val(0),
                    path,
                    address(filler.address()).unwrap(),
                    ScVal::U64(1_800_000_000),
                ],
            )),
            sub_invocations: VecM::try_from(vec![transfer_auth(
                &asset_in,
                filler.address(),
                &contract(70),
                6_000_000,
            )])
            .unwrap(),
        };
        assert_eq!(
            verify_swap(
                &envelope(&filler, op_with_auth(agg, vec![over_leg])),
                &expected(
                    "soroswap",
                    filler.address(),
                    &asset_in,
                    &asset_out,
                    PASSPHRASE
                ),
            )
            .unwrap_err(),
            VerifyError::Auth
        );
    }
}
