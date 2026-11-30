//! Solana JSON-RPC transport (spec §2.1): HTTP client + WS subscription
//! client. `SolanaRpc` is the mockable seam — `tx/send.rs`'s expiry test
//! (M1a acceptance 7) runs against a mock impl, and the execution-client
//! tests (`tests/exec_client.rs`) against `tests/common/mod.rs`'s
//! `ScriptedRpc`.

pub mod auth;
pub mod http;
pub mod ws;

pub use auth::{ApiKey, API_KEY_HEADER};
pub use http::{decode_account_data, DeriverseRpcClient};

use tokio_tungstenite::tungstenite::http::Uri;

pub(crate) const HTTP_SCHEMES: [&str; 2] = ["http", "https"];
pub(crate) const WS_SCHEMES: [&str; 2] = ["ws", "wss"];

/// `<host>[:<port>]` of `url`, an absolute URL of one of `schemes`: the
/// host only, since a URL's user, path and query may hold a credential.
/// `Err` for any other value, naming `field` and nothing of the value: a
/// key given where the URL goes parses as a host name, and the HTTP
/// client's error for a URL it cannot use holds the URL. A value passes as
/// the transports open it: `ws` and `wss` as typed (the websocket library
/// matches them case-sensitively; `Uri` and the HTTP client read `http` and
/// `https` in any case), a port that is a `u16` (any other reads as no
/// port, and the scheme's default is opened), and a host that is not empty.
pub(crate) fn endpoint_host(field: &str, url: &str, schemes: [&str; 2]) -> anyhow::Result<String> {
    let host = || {
        let uri = url.parse::<Uri>().ok()?;
        if !schemes.contains(&uri.scheme_str()?) {
            return None;
        }
        let authority = uri.authority()?;
        let host = authority.host();
        if host.is_empty() {
            return None;
        }
        match authority.port_u16() {
            Some(port) => Some(format!("{host}:{port}")),
            None if authority.as_str().rsplit('@').next() == Some(host) => Some(host.to_string()),
            None => None,
        }
    };
    host().ok_or_else(|| {
        anyhow::anyhow!(
            "{field} is not an absolute {} or {} URL",
            schemes[0],
            schemes[1]
        )
    })
}

/// One entry of `getSignatureStatuses`.
#[derive(Clone, Debug)]
pub struct SignatureStatus {
    pub slot: u64,
    pub confirmation_status: String,
    pub err: Option<serde_json::Value>,
}

/// Send-error split (spec §1.6): a definitive RPC error response (preflight
/// or program error; skip_preflight = false) is terminal — reason verbatim,
/// `err` the simulation's transaction error (`error.data.err`, as
/// `SignatureStatus.err`) when the node returns one; a transport-level
/// failure is UNKNOWN (the tx may have reached the leader) and resolves only
/// via the Pending/expiry path (Invariant 5).
#[derive(Debug)]
pub enum SendError {
    Definitive {
        reason: String,
        err: Option<serde_json::Value>,
    },
    Transport(String),
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Definitive { reason, .. } => write!(f, "definitive RPC reject: {reason}"),
            Self::Transport(m) => write!(f, "transport failure (outcome unknown): {m}"),
        }
    }
}
impl std::error::Error for SendError {}

#[async_trait::async_trait]
pub trait SolanaRpc: Send + Sync {
    /// `getAccountInfo` with `encoding: base64+zstd` (+ optional dataSlice).
    /// `Ok(None)` = account does not exist. Returns `(slot, bytes)`.
    async fn get_account_info(
        &self,
        pubkey: &str,
        data_slice: Option<(u64, u64)>,
    ) -> anyhow::Result<Option<(u64, Vec<u8>)>>;
    /// `getProgramAccounts` filtered by a memcmp at offset 0 (base58 of the
    /// 8-byte discriminator: tag u32 LE ++ version u32 LE — NOT the PDA seed
    /// order). Returns `(pubkey_base58, bytes)` per account.
    async fn get_program_accounts(
        &self,
        memcmp_offset0_base58: &str,
        data_slice: Option<(u64, u64)>,
    ) -> anyhow::Result<Vec<(String, Vec<u8>)>>;
    /// `(blockhash_base58, last_valid_block_height)`.
    async fn get_latest_blockhash(&self) -> anyhow::Result<(String, u64)>;
    async fn get_block_height(&self) -> anyhow::Result<u64>;
    /// `getEpochInfo` → `(absolute_slot, block_height)` — one atomic
    /// response, so BOTH readings come from the same answering node. The
    /// expiry proving sequence keys on this pairing: `block_height` is
    /// compared against `last_valid_block_height` (like units), and
    /// `absolute_slot` anchors the slot-to-slot acceptance gate for the
    /// searched status re-check.
    async fn get_epoch_info(&self) -> anyhow::Result<(u64, u64)>;
    async fn get_slot(&self) -> anyhow::Result<u64>;
    /// Lamports.
    async fn get_balance(&self, pubkey: &str) -> anyhow::Result<u64>;
    /// `getSignatureStatuses` with `searchTransactionHistory: false` — a
    /// RECENT-STATUS-CACHE read (evicts ~150 blocks past the blockhash's
    /// last valid height). Cheap; the hot confirm poll uses it. `None` from
    /// this read is NEVER proof of absence.
    async fn get_signature_status(
        &self,
        signature: &str,
    ) -> anyhow::Result<Option<SignatureStatus>>;
    /// `getSignatureStatuses` with `searchTransactionHistory: true` — a
    /// LEDGER-backed read that survives cache eviction. Returns the
    /// answering node's `context.slot` alongside the status. More expensive;
    /// used ONLY for the expiry proof-of-absence re-check, never the hot
    /// poll.
    async fn get_signature_status_searched(
        &self,
        signature: &str,
    ) -> anyhow::Result<(u64, Option<SignatureStatus>)>;
    /// `sendTransaction` (base64, skipPreflight = false).
    async fn send_transaction(&self, tx_base64: &str) -> Result<String, SendError>;
    /// `(slot, log_messages)` of a confirmed transaction; `Ok(None)` if the
    /// node does not (yet) know the signature. `meta.logMessages` is null when
    /// the node did not record the transaction's logs (Solana JSON-RPC
    /// `getTransaction`: `logMessages: <array|null>`); it reads as an empty
    /// list, and an executed transaction's recorded logs are never empty
    /// (each top-level instruction logs its `invoke`).
    async fn get_transaction(&self, signature: &str) -> anyhow::Result<Option<(u64, Vec<String>)>>;
}
