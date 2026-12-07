//! Checks a swaps-API transaction before the filler key signs it.
//!
//! The service returns an unsigned envelope whose source, swapper and
//! recipient are the account it was asked to build for. This bot does not
//! sign that envelope: its sequence would race the filler's queue. It
//! checks the envelope, then submits the one operation through that queue,
//! which keeps any authorisation the operation already carries.
//!
//! The check is closed. Anything it cannot account for is a reason not to
//! sign: a fee-bump wrapper, a second operation, a source that is not the
//! filler, a `G…` address that is not the filler, a missing asset, or a
//! minimum-out that is not the one the quote named.

use stellar_xdr::{
    AccountId, ContractId, Hash, HostFunction, MuxedAccount, Operation, OperationBody, PublicKey,
    ScAddress, ScVal, SorobanAddressCredentials, SorobanAuthorizedFunction, SorobanCredentials,
    SorobanDelegateSignature, TransactionEnvelope, Uint256, VecM,
};

use crate::chain::xdr::encode::from_base64;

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
    /// The call is not `InvokeHostFunction`.
    #[error("the swap transaction does not invoke a contract")]
    Call,
    /// A `G…` address other than the filler appears in the call or its
    /// authorisation. The destination has to be the filler.
    #[error("the swap transaction names an account other than the filler")]
    Destination,
    /// An asset or an amount the quote promised is not in the call.
    #[error("the swap transaction does not contain the quoted assets and amounts")]
    Contents,
}

/// What the quote said the envelope must contain, and who may sign it.
pub struct ExpectedSwap<'a> {
    /// The bot's network passphrase.
    pub network_passphrase: &'a str,
    /// The passphrase the service said it built for.
    pub quoted_passphrase: &'a str,
    /// The filler's `G…` address.
    pub filler: &'a str,
    /// The collateral contract id.
    pub asset_in: &'a str,
    /// The bid-asset contract id.
    pub asset_out: &'a str,
    /// Base units sold.
    pub amount_in: i128,
    /// The quote's `amountOutMin`. Must be at least [`Self::dest_min`].
    pub amount_out_min: i128,
    /// The floor this bot computed. The quote's minimum must clear it.
    pub dest_min: i128,
}

/// The operation to submit, after the envelope passed the check.
///
/// # Errors
///
/// [`VerifyError`] for every envelope this bot will not sign.
pub fn verify_swap(xdr: &str, expected: &ExpectedSwap<'_>) -> Result<Operation, VerifyError> {
    if expected.quoted_passphrase != expected.network_passphrase {
        return Err(VerifyError::Network);
    }
    if expected.amount_out_min < expected.dest_min || expected.amount_in < 0 {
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
    let mut found = Found::default();
    if let HostFunction::InvokeContract(args) = &call.host_function {
        for arg in &args.args {
            walk_val(arg, &mut found);
        }
    }
    for entry in &call.auth {
        match &entry.credentials {
            SorobanCredentials::SourceAccount => {}
            SorobanCredentials::Address(credentials)
            | SorobanCredentials::AddressV2(credentials) => {
                note_credentials(credentials, &mut found);
            }
            SorobanCredentials::AddressWithDelegates(credentials) => {
                note_credentials(&credentials.address_credentials, &mut found);
                note_delegates(&credentials.delegates, &mut found);
            }
        }
        walk_invocation(&entry.root_invocation.function, &mut found);
        walk_invocations(&entry.root_invocation.sub_invocations, &mut found);
    }
    if found.foreign_account {
        return Err(VerifyError::Destination);
    }
    for account in &found.accounts {
        if account != expected.filler {
            return Err(VerifyError::Destination);
        }
    }
    let sold = found.contracts.iter().any(|id| id == expected.asset_in);
    let bought = found.contracts.iter().any(|id| id == expected.asset_out);
    let sold_amount = found.ints.contains(&expected.amount_in);
    let minimum = found.ints.contains(&expected.amount_out_min);
    if !sold || !bought || !sold_amount || !minimum {
        return Err(VerifyError::Contents);
    }
    Ok(operation)
}

fn account_address(account: &MuxedAccount) -> Result<String, VerifyError> {
    match account {
        MuxedAccount::Ed25519(Uint256(bytes)) => {
            Ok(AccountId(PublicKey::PublicKeyTypeEd25519(Uint256(*bytes))).to_string())
        }
        MuxedAccount::MuxedEd25519(_) => Err(VerifyError::Source),
    }
}

#[derive(Default)]
struct Found {
    accounts: Vec<String>,
    contracts: Vec<String>,
    ints: Vec<i128>,
    foreign_account: bool,
}

fn note_address(address: &ScAddress, found: &mut Found) {
    match address {
        ScAddress::Account(account) => found.accounts.push(account.to_string()),
        ScAddress::Contract(ContractId(Hash(bytes))) => {
            found
                .contracts
                .push(stellar_strkey::Contract(*bytes).to_string());
        }
        _ => found.foreign_account = true,
    }
}

fn walk_val(val: &ScVal, found: &mut Found) {
    match val {
        ScVal::I128(parts) => found.ints.push(i128::from(parts)),
        ScVal::Address(address) => note_address(address, found),
        ScVal::Vec(Some(items)) => {
            for item in &items.0 {
                walk_val(item, found);
            }
        }
        ScVal::Map(Some(entries)) => {
            for entry in &entries.0 {
                walk_val(&entry.key, found);
                walk_val(&entry.val, found);
            }
        }
        _ => {}
    }
}

fn walk_invocation(function: &SorobanAuthorizedFunction, found: &mut Found) {
    if let SorobanAuthorizedFunction::ContractFn(args) = function {
        for arg in &args.args {
            walk_val(arg, found);
        }
    }
}

fn note_credentials(credentials: &SorobanAddressCredentials, found: &mut Found) {
    note_address(&credentials.address, found);
    walk_val(&credentials.signature, found);
}

fn note_delegates(delegates: &VecM<SorobanDelegateSignature>, found: &mut Found) {
    for delegate in delegates {
        note_address(&delegate.address, found);
        walk_val(&delegate.signature, found);
        note_delegates(&delegate.nested_delegates, found);
    }
}

fn walk_invocations(
    invocations: &VecM<stellar_xdr::SorobanAuthorizedInvocation>,
    found: &mut Found,
) {
    for invocation in invocations {
        walk_invocation(&invocation.function, found);
        walk_invocations(&invocation.sub_invocations, found);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stellar_xdr::{
        Memo, Preconditions, SequenceNumber, Transaction, TransactionExt, TransactionV1Envelope,
        VecM,
    };

    use crate::chain::signer::Signer;
    use crate::chain::xdr::encode::{address, i128_val, invoke_contract_op, to_base64};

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

    fn envelope(source: &Signer, operation: stellar_xdr::Operation) -> String {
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
        filler: &'a str,
        asset_in: &'a str,
        asset_out: &'a str,
        quoted: &'a str,
    ) -> ExpectedSwap<'a> {
        ExpectedSwap {
            network_passphrase: PASSPHRASE,
            quoted_passphrase: quoted,
            filler,
            asset_in,
            asset_out,
            amount_in: 5_000_000,
            amount_out_min: 4_000_000,
            dest_min: 3_900_000,
        }
    }

    #[test]
    fn a_call_that_names_the_filler_the_assets_and_both_amounts_is_accepted() {
        let filler = signer();
        let asset_in = contract(1);
        let asset_out = contract(2);
        let operation = invoke_contract_op(
            &contract(9),
            "swap",
            vec![
                address(filler.address()).unwrap(),
                address(&asset_in).unwrap(),
                address(&asset_out).unwrap(),
                i128_val(5_000_000),
                i128_val(4_000_000),
            ],
        )
        .unwrap();
        let xdr = envelope(&filler, operation);
        let checked = verify_swap(
            &xdr,
            &expected(filler.address(), &asset_in, &asset_out, PASSPHRASE),
        )
        .unwrap();
        assert!(matches!(checked.body, OperationBody::InvokeHostFunction(_)));
    }

    #[test]
    fn another_account_anywhere_in_the_call_is_refused() {
        let filler = signer();
        let other = other_signer();
        let asset_in = contract(1);
        let asset_out = contract(2);
        let operation = invoke_contract_op(
            &contract(9),
            "swap",
            vec![
                address(other.address()).unwrap(),
                address(&asset_in).unwrap(),
                address(&asset_out).unwrap(),
                i128_val(5_000_000),
                i128_val(4_000_000),
            ],
        )
        .unwrap();
        let xdr = envelope(&filler, operation);
        let error = verify_swap(
            &xdr,
            &expected(filler.address(), &asset_in, &asset_out, PASSPHRASE),
        )
        .unwrap_err();
        assert_eq!(error, VerifyError::Destination);
    }

    #[test]
    fn a_minimum_below_the_floor_is_refused_before_the_envelope_matters() {
        let filler = signer();
        let asset_in = contract(1);
        let asset_out = contract(2);
        let mut expected = expected(filler.address(), &asset_in, &asset_out, PASSPHRASE);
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
    fn a_missing_amount_is_refused() {
        let filler = signer();
        let asset_in = contract(1);
        let asset_out = contract(2);
        let operation = invoke_contract_op(
            &contract(9),
            "swap",
            vec![
                address(&asset_in).unwrap(),
                address(&asset_out).unwrap(),
                i128_val(5_000_000),
            ],
        )
        .unwrap();
        let xdr = envelope(&filler, operation);
        let error = verify_swap(
            &xdr,
            &expected(filler.address(), &asset_in, &asset_out, PASSPHRASE),
        )
        .unwrap_err();
        assert_eq!(error, VerifyError::Contents);
    }
}
