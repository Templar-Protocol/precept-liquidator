//! Client for Precept's swaps API.
//!
//! `POST /v1/swaps/stellar/quote` on `services/swaps` (see
//! `api/openapi/swaps.yaml` in `Templar-Protocol/precept-backend`). The
//! service builds an unsigned Soroban transaction and does not sign or
//! submit it. The gateway requires `X-API-Key`; the service itself does
//! not. The key is a header, never part of the URL, and a transport error
//! is logged only after `reqwest` has dropped the URL.

use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderValue, CONTENT_TYPE};
use serde::Deserialize;

use crate::config::Secret;

/// How long one quote may take. A built transaction is simulated upstream
/// and the OpenAPI documents that as up to about half a minute.
const QUOTE_TIMEOUT: Duration = Duration::from_secs(45);

/// One successful quote. Amounts are base units of the asset named beside
/// them — the token's own `decimals()`, not a fixed 7. `transaction` is
/// present when the request sent `sourceAccount`, which both an armed
/// submit and a dry run do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SwapQuote {
    /// The contract the service priced as the asset sold.
    pub asset_in_contract: String,
    /// `assetIn.decimals`. Base units of [`Self::amount_in`] are `10` to
    /// this power. Classic assets and SACs are 7; a Soroban token is
    /// whatever its `decimals()` returns.
    pub asset_in_decimals: u32,
    /// The contract the service priced as the asset bought.
    pub asset_out_contract: String,
    /// `assetOut.decimals`. Base units of the output amounts.
    pub asset_out_decimals: u32,
    /// `best.amountIn`.
    pub amount_in: i128,
    /// `best.amountOut`.
    pub amount_out: i128,
    /// `best.amountOutMin`, the floor the service put on the route.
    pub amount_out_min: i128,
    /// Which venue won: `aquarius`, `sushi` or `soroswap`.
    pub source: String,
    /// The route, for the dry-run log: contract ids from the asset sold
    /// to the asset bought, joined. Never a secret.
    pub path: String,
    /// The slippage the service applied, in basis points.
    pub slippage_bps: u32,
    /// The unsigned envelope, present only when a source account was sent.
    pub transaction: Option<BuiltTransaction>,
    /// The service refused to build a transaction because the source
    /// account has no trustline for the asset bought. Nothing was built
    /// and this bot does not add the trustline itself.
    pub needs_trustline: bool,
}

/// The swap the service built and simulated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuiltTransaction {
    /// `operationXdr`: the swap as a base64 `Operation` with its
    /// authorisation entries and no source account. The spec gives it for
    /// a caller that builds its own transaction, which the filler's queue
    /// does, so the envelope around it is never read.
    pub operation_xdr: String,
    /// The passphrase the service built for. Checked against the bot's
    /// own network before anything is signed.
    pub network_passphrase: String,
}

/// Why a quote did not come back usable.
#[derive(Debug, thiserror::Error)]
pub enum QuoteError {
    /// The request did not complete. The text has no URL.
    #[error("swaps API request failed: {0}")]
    Transport(String),
    /// The service or the gateway refused. `code` is the body's `error`
    /// field when it had one, otherwise `http`.
    #[error("swaps API refused the quote ({status} {code})")]
    Rejected {
        /// HTTP status.
        status: u16,
        /// A short code, not the response body.
        code: String,
    },
    /// A 200 whose body was not the quote shape.
    #[error("swaps API returned a quote this bot could not read: {0}")]
    Shape(String),
}

impl QuoteError {
    /// A refusal that will not change on a retry: the asset, the route,
    /// or the credentials. A transport failure and a 5xx are not.
    #[must_use]
    pub fn terminal(&self) -> bool {
        match self {
            Self::Rejected { status, code } => {
                *status < 500
                    && (matches!(*status, 400 | 401 | 403 | 404 | 422)
                        || matches!(
                            code.as_str(),
                            "no-liquidity" | "invalid-asset" | "stellar-route-unexecutable"
                        ))
            }
            Self::Shape(_) => true,
            Self::Transport(_) => false,
        }
    }
}

/// The quote call.
#[derive(Clone)]
pub struct SwapClient {
    http: reqwest::Client,
    base_url: String,
    api_key: Secret,
}

impl std::fmt::Debug for SwapClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SwapClient")
            .field("base_url", &self.base_url)
            .finish_non_exhaustive()
    }
}

impl SwapClient {
    /// A client for `base_url`. The key is sent as `X-API-Key`.
    ///
    /// Redirects are disabled so `X-API-Key` is never forwarded to another
    /// host or downgraded to cleartext HTTP.
    ///
    /// # Errors
    ///
    /// When the HTTP client cannot be built, which is a local
    /// configuration failure rather than a network one.
    pub fn new(base_url: &str, api_key: Secret) -> Result<Self, QuoteError> {
        let http = reqwest::Client::builder()
            .timeout(QUOTE_TIMEOUT)
            .connect_timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("precept-liquidator/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|error| QuoteError::Transport(error.without_url().to_string()))?;
        Ok(Self {
            http,
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key,
        })
    }

    /// `POST /v1/swaps/stellar/quote`.
    ///
    /// `asset_in` and `asset_out` are what the API accepts: `native`,
    /// `CODE:ISSUER`, or a `C…` contract id. `amount` is base units.
    /// `source_account` is the filler's `G…` address when a transaction
    /// should be built, and absent for a quote that only names the route.
    ///
    /// # Errors
    ///
    /// [`QuoteError`]. A no-route answer is [`QuoteError::Rejected`], not
    /// an empty success.
    pub async fn quote(
        &self,
        asset_in: &str,
        asset_out: &str,
        amount: i128,
        slippage_bps: u32,
        source_account: Option<&str>,
    ) -> Result<SwapQuote, QuoteError> {
        let mut body = serde_json::json!({
            "assetIn": asset_in,
            "assetOut": asset_out,
            "amount": amount.to_string(),
            "tradeType": "EXACT_IN",
            "slippageBps": slippage_bps,
        });
        if let Some(account) = source_account {
            body["sourceAccount"] = serde_json::Value::String(account.to_string());
        }
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let mut key = HeaderValue::from_str(self.api_key.expose()).map_err(|_| {
            QuoteError::Shape("the API key is not a valid header value".to_string())
        })?;
        key.set_sensitive(true);
        headers.insert("X-API-Key", key);
        let url = format!("{}/v1/swaps/stellar/quote", self.base_url);
        let response = self
            .http
            .post(&url)
            .headers(headers)
            .json(&body)
            .send()
            .await
            .map_err(|error| QuoteError::Transport(error.without_url().to_string()))?;
        let status = response.status();
        let bytes = response
            .bytes()
            .await
            .map_err(|error| QuoteError::Transport(error.without_url().to_string()))?;
        if !status.is_success() {
            let code = error_code(&bytes);
            return Err(QuoteError::Rejected {
                status: status.as_u16(),
                code,
            });
        }
        // Position only: serde's own text can quote the value it refused,
        // and this reaches logs, `swaps.detail` and notifications.
        let parsed: RawQuote = serde_json::from_slice(&bytes).map_err(|error| {
            QuoteError::Shape(format!(
                "the quote body is not the spec's shape (line {}, column {})",
                error.line(),
                error.column()
            ))
        })?;
        parsed.into_quote()
    }
}

/// The problem codes the swaps API emits (`…/errors/<code>`). Any other
/// type is reported as `http`: the code reaches logs, `swaps.detail` and
/// notifications, and a type outside this list may carry anything, a
/// credential included.
const KNOWN_CODES: [&str; 7] = [
    "no-liquidity",
    "invalid-asset",
    "stellar-route-unexecutable",
    "invalid-parameter",
    "unavailable",
    "provider-error",
    "internal",
];

/// The problem type's last segment when it is one of [`KNOWN_CODES`], or
/// `http`. `detail` is left out: it is free text and a gateway page can
/// echo the request.
fn error_code(bytes: &[u8]) -> String {
    #[derive(Deserialize)]
    struct Body {
        #[serde(rename = "type")]
        kind: Option<String>,
    }
    let kind = serde_json::from_slice::<Body>(bytes)
        .ok()
        .and_then(|body| body.kind);
    let Some(kind) = kind else {
        return "http".to_string();
    };
    let code = kind.rsplit(['/', '#']).next().unwrap_or("http");
    KNOWN_CODES
        .iter()
        .find(|known| **known == code)
        .map_or_else(|| "http".to_string(), |known| (*known).to_string())
}

fn parse_units(text: &str, field: &str) -> Result<i128, QuoteError> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(QuoteError::Shape(format!(
            "{field} is not a base-unit amount"
        )));
    }
    text.parse()
        .map_err(|_| QuoteError::Shape(format!("{field} does not fit an i128")))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawQuote {
    asset_in: RawAsset,
    asset_out: RawAsset,
    slippage_bps: u32,
    best: Option<RawBest>,
    transaction: Option<RawTransaction>,
    operation_xdr: Option<String>,
    #[serde(default)]
    actions: Vec<RawAction>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawAsset {
    contract_id: String,
    decimals: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawBest {
    source: String,
    amount_in: String,
    amount_out: String,
    amount_out_min: String,
    /// Contract ids from the asset sold to the asset bought. The spec's
    /// `path` is that list, not a list of hop objects.
    #[serde(default)]
    path: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawTransaction {
    network_passphrase: String,
}

#[derive(Deserialize)]
struct RawAction {
    #[serde(rename = "type")]
    kind: String,
}

impl RawQuote {
    fn into_quote(self) -> Result<SwapQuote, QuoteError> {
        let needs_trustline = self
            .actions
            .iter()
            .any(|action| action.kind == "CREATE_TRUSTLINE");
        let Some(best) = self.best else {
            return Err(QuoteError::Shape("the quote named no route".to_string()));
        };
        let path = best.path.join(" -> ");
        let transaction = match (self.transaction, self.operation_xdr) {
            (Some(tx), Some(operation_xdr)) => Some(BuiltTransaction {
                operation_xdr,
                network_passphrase: tx.network_passphrase,
            }),
            (Some(_), None) => {
                return Err(QuoteError::Shape(
                    "the quote built a transaction without its operationXdr".to_string(),
                ));
            }
            (None, _) => None,
        };
        Ok(SwapQuote {
            asset_in_contract: self.asset_in.contract_id,
            asset_in_decimals: self.asset_in.decimals,
            asset_out_contract: self.asset_out.contract_id,
            asset_out_decimals: self.asset_out.decimals,
            amount_in: parse_units(&best.amount_in, "amountIn")?,
            amount_out: parse_units(&best.amount_out, "amountOut")?,
            amount_out_min: parse_units(&best.amount_out_min, "amountOutMin")?,
            source: best.source,
            path,
            slippage_bps: self.slippage_bps,
            transaction,
            needs_trustline,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{body_partial_json, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn quote_body() -> serde_json::Value {
        serde_json::json!({
            "assetIn": {"type": "contract", "contractId": "CAIN", "decimals": 7},
            "assetOut": {"type": "contract", "contractId": "CAOUT", "decimals": 7},
            "tradeType": "EXACT_IN",
            "slippageBps": 100,
            "best": {
                "source": "soroswap",
                "amountIn": "10000000",
                "amountOut": "9900000",
                "amountOutMin": "9801000",
                "path": ["CAIN", "CAOUT"],
            },
            "alternatives": [],
            "transaction": {
                "chain": "stellar",
                "description": "swap",
                "xdr": "AAAA",
                "networkPassphrase": "Standalone Network ; February 2017"
            },
            "operationXdr": "AAAA",
            "fee": "100000",
            "simulatedAmountOut": "9900000",
            "expiresAt": "2026-12-07T00:10:00Z",
            "actions": []
        })
    }

    #[tokio::test]
    async fn a_quote_is_read_and_the_key_goes_in_the_header() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/swaps/stellar/quote"))
            .and(header("X-API-Key", "test-key"))
            .and(body_partial_json(serde_json::json!({
                "assetIn": "native",
                "assetOut": "CAOUT",
                "amount": "10000000",
                "tradeType": "EXACT_IN",
                "slippageBps": 100,
                "sourceAccount": "GABC"
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(quote_body()))
            .expect(1)
            .mount(&server)
            .await;
        let client = SwapClient::new(&server.uri(), Secret::new("test-key")).unwrap();
        let quote = client
            .quote("native", "CAOUT", 10_000_000, 100, Some("GABC"))
            .await
            .unwrap();
        assert_eq!(quote.amount_in, 10_000_000);
        assert_eq!(quote.amount_out, 9_900_000);
        assert_eq!(quote.amount_out_min, 9_801_000);
        assert_eq!(quote.asset_in_contract, "CAIN");
        assert_eq!(quote.asset_in_decimals, 7);
        assert_eq!(quote.asset_out_decimals, 7);
        assert_eq!(quote.source, "soroswap");
        assert_eq!(quote.path, "CAIN -> CAOUT");
        let tx = quote.transaction.expect("built");
        assert_eq!(tx.network_passphrase, "Standalone Network ; February 2017");
        let rendered = format!("{client:?}");
        assert!(!rendered.contains("test-key"), "{rendered}");
    }

    #[tokio::test]
    async fn a_quote_without_a_source_account_has_no_transaction() {
        let server = MockServer::start().await;
        let mut body = quote_body();
        body.as_object_mut().unwrap().remove("transaction");
        Mock::given(method("POST"))
            .and(path("/v1/swaps/stellar/quote"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;
        let client = SwapClient::new(&server.uri(), Secret::new("test-key")).unwrap();
        let quote = client.quote("CAIN", "CAOUT", 10, 100, None).await.unwrap();
        assert!(quote.transaction.is_none());
    }

    #[tokio::test]
    async fn no_liquidity_is_a_terminal_refusal_and_the_body_is_not_the_error() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/swaps/stellar/quote"))
            .respond_with(ResponseTemplate::new(422).set_body_json(serde_json::json!({
                "type": "https://api.precept.templarfi.org/errors/no-liquidity",
                "title": "No Liquidity",
                "status": 422,
                "detail": "no route, and this text is not the code"
            })))
            .mount(&server)
            .await;
        let client = SwapClient::new(&server.uri(), Secret::new("test-key")).unwrap();
        let error = client
            .quote("CAIN", "CAOUT", 10, 100, None)
            .await
            .unwrap_err();
        assert!(error.terminal());
        let text = error.to_string();
        assert!(text.contains("no-liquidity"), "{text}");
        assert!(!text.contains("this text is not the code"), "{text}");
    }

    #[test]
    fn an_error_code_is_a_known_code_or_http() {
        let code =
            |kind: &str| error_code(serde_json::json!({ "type": kind }).to_string().as_bytes());
        assert_eq!(code("https://x/errors/no-liquidity"), "no-liquidity");
        assert_eq!(code("https://x/errors/no-liq\nuidity"), "http");
        // A bare token that is not a known code may be a credential.
        assert_eq!(code("https://x/errors/secret123"), "http");
    }

    #[test]
    fn a_5xx_is_retried_whatever_its_problem_type() {
        let rejected = |status, code: &str| QuoteError::Rejected {
            status,
            code: code.to_string(),
        };
        assert!(!rejected(503, "stellar-route-unexecutable").terminal());
        assert!(rejected(422, "no-liquidity").terminal());
        assert!(rejected(409, "stellar-route-unexecutable").terminal());
    }

    #[tokio::test]
    async fn a_trustline_action_is_reported_and_not_built() {
        let server = MockServer::start().await;
        let mut body = quote_body();
        body["transaction"] = serde_json::Value::Null;
        body["actions"] =
            serde_json::json!([{"type": "CREATE_TRUSTLINE", "description": "add one"}]);
        Mock::given(method("POST"))
            .and(path("/v1/swaps/stellar/quote"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;
        let client = SwapClient::new(&server.uri(), Secret::new("test-key")).unwrap();
        let quote = client
            .quote("CAIN", "CAOUT", 10, 100, Some("GABC"))
            .await
            .unwrap();
        assert!(quote.needs_trustline);
        assert!(quote.transaction.is_none());
    }
}
