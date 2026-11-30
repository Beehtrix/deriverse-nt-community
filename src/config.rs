//! Client configs (spec §2.5 — field names/types verbatim).
//! `program_id`/`program_version` default to the mainnet constants;
//! overriding BOTH selects devnet. `keypair_path` and `api_key_path` are
//! PATHS (the values never appear in logs/Debug/errors — Invariant 10; the
//! paths themselves are not secret and may be shown). `rpc_url` and `ws_url`
//! carry no credential: a keyed provider is authenticated by `api_key_path`
//! (spec §2.7).

use std::path::PathBuf;

use crate::common::consts::{
    DEFAULT_RPC_HTTP_URL, DEFAULT_RPC_WS_URL, PROGRAM_ID, PROGRAM_VERSION,
};
use crate::common::enums::Commitment;
use crate::rpc::ws::DeriverseRpcSubscriptionClient;
use crate::rpc::{ApiKey, DeriverseRpcClient};

/// The endpoint flags the bins share: `--rpc-url <url>`, `--ws-url <url>`,
/// `--api-key-file <path>`. An absent flag leaves the config's value.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EndpointArgs {
    pub rpc_url: Option<String>,
    pub ws_url: Option<String>,
    pub api_key_path: Option<PathBuf>,
}

impl EndpointArgs {
    /// `Err` when one of the flags is the last argument or is followed by
    /// another flag: its value is missing.
    pub fn parse(args: &[String]) -> anyhow::Result<Self> {
        let value = |flag: &str| -> anyhow::Result<Option<String>> {
            let Some(at) = args.iter().position(|a| a == flag) else {
                return Ok(None);
            };
            match args.get(at + 1) {
                Some(v) if !v.starts_with("--") => Ok(Some(v.clone())),
                _ => anyhow::bail!("{flag} needs a value"),
            }
        };
        Ok(Self {
            rpc_url: value("--rpc-url")?,
            ws_url: value("--ws-url")?,
            api_key_path: value("--api-key-file")?.map(PathBuf::from),
        })
    }
}

/// The key of `api_key_path`, when one is configured.
fn load_api_key(api_key_path: Option<&PathBuf>) -> anyhow::Result<Option<ApiKey>> {
    api_key_path.map(|path| ApiKey::load(path)).transpose()
}

#[derive(Clone, Debug)]
pub struct DeriverseDataClientConfig {
    pub rpc_url: Option<String>,       // default DEFAULT_RPC_HTTP_URL
    pub ws_url: Option<String>,        // default DEFAULT_RPC_WS_URL
    pub api_key_path: Option<PathBuf>, // RPC provider key file; None = keyless
    pub program_id: Option<String>,    // default PROGRAM_ID (mainnet)
    pub program_version: Option<u32>,  // default PROGRAM_VERSION (mainnet)
    pub commitment: Commitment,        // default Confirmed
    pub http_timeout_secs: u64,
    pub reconcile_interval_secs: u64,   // §3 REST reconcile timer
    pub staleness_threshold_slots: u64, // §3 alarm
}

impl Default for DeriverseDataClientConfig {
    fn default() -> Self {
        Self {
            rpc_url: None,
            ws_url: None,
            api_key_path: None,
            program_id: None,
            program_version: None,
            commitment: Commitment::Confirmed,
            http_timeout_secs: 15,
            reconcile_interval_secs: 30,
            // About 10.7 s at the 214 ms slot measured 2026-11-30.
            staleness_threshold_slots: 50,
        }
    }
}

impl DeriverseDataClientConfig {
    /// This config with the endpoint flags given on a command line.
    #[must_use]
    pub fn with_endpoint(mut self, args: &EndpointArgs) -> Self {
        self.rpc_url = args.rpc_url.clone().or(self.rpc_url);
        self.ws_url = args.ws_url.clone().or(self.ws_url);
        self.api_key_path = args.api_key_path.clone().or(self.api_key_path);
        self
    }

    /// The HTTP client of this config's endpoint, authenticated by the key
    /// of `api_key_path` when set.
    pub fn rpc_client(&self) -> anyhow::Result<DeriverseRpcClient> {
        DeriverseRpcClient::new(
            self.effective_rpc_url(),
            self.effective_program_id(),
            self.commitment,
            self.http_timeout_secs,
            load_api_key(self.api_key_path.as_ref())?,
        )
    }

    /// The websocket client of this config's endpoint, authenticated alike.
    pub fn subscription_client(&self) -> anyhow::Result<DeriverseRpcSubscriptionClient> {
        Ok(DeriverseRpcSubscriptionClient::new(
            self.effective_ws_url(),
            self.commitment,
            load_api_key(self.api_key_path.as_ref())?,
        ))
    }

    #[must_use]
    pub fn effective_rpc_url(&self) -> String {
        self.rpc_url
            .clone()
            .unwrap_or_else(|| DEFAULT_RPC_HTTP_URL.to_string())
    }
    #[must_use]
    pub fn effective_ws_url(&self) -> String {
        self.ws_url
            .clone()
            .unwrap_or_else(|| DEFAULT_RPC_WS_URL.to_string())
    }
    #[must_use]
    pub fn effective_program_id(&self) -> String {
        self.program_id
            .clone()
            .unwrap_or_else(|| PROGRAM_ID.to_string())
    }
    #[must_use]
    pub fn effective_program_version(&self) -> u32 {
        self.program_version.unwrap_or(PROGRAM_VERSION)
    }
}

#[derive(Clone, Debug)]
pub struct DeriverseExecClientConfig {
    pub keypair_path: Option<PathBuf>, // secrets dir; value never logged
    pub rpc_url: Option<String>,
    pub ws_url: Option<String>,
    pub api_key_path: Option<PathBuf>, // RPC provider key file; None = keyless
    pub program_id: Option<String>,    // default PROGRAM_ID (mainnet)
    pub program_version: Option<u32>,  // default PROGRAM_VERSION (mainnet)
    pub commitment: Commitment,
    pub http_timeout_secs: u64,
    pub priority_fee_microlamports: u64,
    pub compute_unit_limit: u32, // budget includes crank CU (§4)
    pub blockhash_refresh_secs: u64,
    pub signature_poll_interval_ms: u64,
    pub market_slippage_bps: u32, // → edge_price
    pub leverage: Option<u8>,     // 1–100; None = venue max (0)
}

impl Default for DeriverseExecClientConfig {
    fn default() -> Self {
        Self {
            keypair_path: None,
            rpc_url: None,
            ws_url: None,
            api_key_path: None,
            program_id: None,
            program_version: None,
            commitment: Commitment::Confirmed,
            http_timeout_secs: 15,
            priority_fee_microlamports: 1_000,
            compute_unit_limit: 400_000,
            blockhash_refresh_secs: 30,
            signature_poll_interval_ms: 500,
            market_slippage_bps: 50,
            leverage: None,
        }
    }
}

impl DeriverseExecClientConfig {
    /// This config with the endpoint flags given on a command line.
    #[must_use]
    pub fn with_endpoint(mut self, args: &EndpointArgs) -> Self {
        self.rpc_url = args.rpc_url.clone().or(self.rpc_url);
        self.ws_url = args.ws_url.clone().or(self.ws_url);
        self.api_key_path = args.api_key_path.clone().or(self.api_key_path);
        self
    }

    /// The HTTP client of this config's endpoint, authenticated by the key
    /// of `api_key_path` when set. `Err` at `Commitment::Processed`: the
    /// expiry proof (spec Invariant 5) reads the block height at this
    /// commitment and holds on a finalized bank, and the node refuses
    /// `getTransaction` below `confirmed`.
    pub fn rpc_client(&self) -> anyhow::Result<DeriverseRpcClient> {
        anyhow::ensure!(
            self.commitment != Commitment::Processed,
            "DeriverseExecClientConfig.commitment is processed: execution reads at confirmed \
             or finalized"
        );
        DeriverseRpcClient::new(
            self.effective_rpc_url(),
            self.effective_program_id(),
            self.commitment,
            self.http_timeout_secs,
            load_api_key(self.api_key_path.as_ref())?,
        )
    }

    #[must_use]
    pub fn effective_rpc_url(&self) -> String {
        self.rpc_url
            .clone()
            .unwrap_or_else(|| DEFAULT_RPC_HTTP_URL.to_string())
    }
    #[must_use]
    pub fn effective_ws_url(&self) -> String {
        self.ws_url
            .clone()
            .unwrap_or_else(|| DEFAULT_RPC_WS_URL.to_string())
    }
    #[must_use]
    pub fn effective_program_id(&self) -> String {
        self.program_id
            .clone()
            .unwrap_or_else(|| PROGRAM_ID.to_string())
    }
    #[must_use]
    pub fn effective_program_version(&self) -> u32 {
        self.program_version.unwrap_or(PROGRAM_VERSION)
    }
    /// Wire leverage byte: None ⇒ 0 = venue max (spec §1.4).
    #[must_use]
    pub fn wire_leverage(&self) -> u8 {
        self.leverage.unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn argv(args: &[&str]) -> Vec<String> {
        args.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn endpoint_flags_override_both_configs() {
        let args = EndpointArgs::parse(&argv(&[
            "drv-probe",
            "soak",
            "--rpc-url",
            "https://rpc.example",
            "--minutes",
            "2",
            "--ws-url",
            "wss://rpc.example",
            "--api-key-file",
            "/secrets/provider-key",
        ]))
        .expect("flags");
        let data = DeriverseDataClientConfig::default().with_endpoint(&args);
        let exec = DeriverseExecClientConfig::default().with_endpoint(&args);
        for (rpc, ws, key) in [
            (
                data.effective_rpc_url(),
                data.effective_ws_url(),
                data.api_key_path,
            ),
            (
                exec.effective_rpc_url(),
                exec.effective_ws_url(),
                exec.api_key_path,
            ),
        ] {
            assert_eq!(rpc, "https://rpc.example");
            assert_eq!(ws, "wss://rpc.example");
            assert_eq!(key, Some(PathBuf::from("/secrets/provider-key")));
        }
    }

    #[test]
    fn absent_endpoint_flags_leave_the_config() {
        let args = EndpointArgs::parse(&argv(&["drv-probe", "version"])).expect("flags");
        assert_eq!(args, EndpointArgs::default());
        let data = DeriverseDataClientConfig::default().with_endpoint(&args);
        assert_eq!(data.effective_rpc_url(), DEFAULT_RPC_HTTP_URL);
        assert_eq!(data.effective_ws_url(), DEFAULT_RPC_WS_URL);
        assert_eq!(data.api_key_path, None);
    }

    #[test]
    fn an_endpoint_flag_without_a_value_is_an_error() {
        for args in [
            argv(&["drv-probe", "version", "--api-key-file"]),
            argv(&[
                "drv-probe",
                "version",
                "--rpc-url",
                "--ws-url",
                "wss://rpc.example",
            ]),
        ] {
            let err = EndpointArgs::parse(&args)
                .expect_err("missing value")
                .to_string();
            assert!(err.ends_with("needs a value"), "{err}");
        }
    }

    /// The expiry proof reads the block height at this commitment, and it
    /// is a proof only on a finalized bank; the node also refuses
    /// `getTransaction` at `processed`. The data feed is a latency hint and
    /// may read there.
    #[test]
    fn the_exec_config_builds_no_client_at_processed() {
        for (commitment, builds) in [
            (Commitment::Processed, false),
            (Commitment::Confirmed, true),
            (Commitment::Finalized, true),
        ] {
            let exec = DeriverseExecClientConfig {
                commitment,
                ..Default::default()
            };
            assert_eq!(exec.rpc_client().is_ok(), builds, "{commitment:?}");
        }
        let err = DeriverseExecClientConfig {
            commitment: Commitment::Processed,
            ..Default::default()
        }
        .rpc_client()
        .map(|_| ())
        .expect_err("processed");
        assert!(err.to_string().contains("processed"), "{err}");
        let data = DeriverseDataClientConfig {
            commitment: Commitment::Processed,
            ..Default::default()
        };
        assert!(data.rpc_client().is_ok());
    }

    #[test]
    fn a_missing_api_key_file_fails_the_client_build_and_names_the_path() {
        let path = PathBuf::from("/nonexistent/provider-key");
        let config = DeriverseDataClientConfig {
            api_key_path: Some(path.clone()),
            ..Default::default()
        };
        for err in [
            config.rpc_client().map(|_| ()).expect_err("rpc"),
            config.subscription_client().map(|_| ()).expect_err("ws"),
        ] {
            assert!(
                err.to_string().contains("/nonexistent/provider-key"),
                "{err}"
            );
        }
    }

    #[test]
    fn defaults_select_mainnet_and_spec_constants() {
        let d = DeriverseDataClientConfig::default();
        assert_eq!(d.effective_rpc_url(), "https://rpc-mainnet.deriverse.io");
        assert_eq!(d.effective_ws_url(), "wss://rpc-mainnet.deriverse.io");
        assert_eq!(d.effective_program_id(), PROGRAM_ID);
        assert_eq!(d.effective_program_version(), 1);
        assert_eq!(d.commitment, Commitment::Confirmed);
        let e = DeriverseExecClientConfig::default();
        assert_eq!(e.wire_leverage(), 0);
        assert!(e.keypair_path.is_none());
    }

    #[test]
    fn devnet_selection_is_both_overrides() {
        use crate::common::consts::{DEVNET_PROGRAM_ID, DEVNET_PROGRAM_VERSION};
        let d = DeriverseDataClientConfig {
            program_id: Some(DEVNET_PROGRAM_ID.to_string()),
            program_version: Some(DEVNET_PROGRAM_VERSION),
            ..Default::default()
        };
        assert_eq!(d.effective_program_id(), DEVNET_PROGRAM_ID);
        assert_eq!(d.effective_program_version(), 7);
    }

    #[test]
    fn debug_shows_path_not_key_material() {
        // keypair_path is a PATH — visible by design; no key bytes exist in
        // the config at all, so derived Debug cannot leak them.
        let e = DeriverseExecClientConfig {
            keypair_path: Some(PathBuf::from("secrets/deriverse-wallet-keypair.json")),
            ..Default::default()
        };
        let s = format!("{e:?}");
        assert!(s.contains("deriverse-wallet-keypair.json"));
    }
}
