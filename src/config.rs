//! Client configs (spec §2.5 — field names/types verbatim).
//! `program_id`/`program_version` default to the mainnet constants;
//! overriding BOTH selects devnet. `keypair_path` and `api_key_path` are
//! PATHS (the values never appear in this crate's logs, Debug or errors —
//! Invariant 10, with its two limits outside the crate; the paths
//! themselves are not secret and may be shown). `rpc_url` and `ws_url`
//! carry no credential: a keyed provider is authenticated by `api_key_path`
//! (spec §2.7), and the key goes to the endpoints the config names, never
//! to a default one.

use std::path::PathBuf;

use tokio_tungstenite::tungstenite::http::Uri;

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
    /// `Err` when one of the flags has no value (it is the last argument or
    /// is followed by another flag), is given more than once, or is written
    /// `--flag=value`.
    pub fn parse(args: &[String]) -> anyhow::Result<Self> {
        let value = |flag: &str| -> anyhow::Result<Option<String>> {
            let joined = |a: &String| a.strip_prefix(flag).is_some_and(|v| v.starts_with('='));
            anyhow::ensure!(
                !args.iter().any(joined),
                "{flag}=<value> is not read: write {flag} <value>"
            );
            let mut at = (0..args.len()).filter(|i| args[*i] == flag);
            let Some(first) = at.next() else {
                return Ok(None);
            };
            anyhow::ensure!(at.next().is_none(), "{flag} is given more than once");
            match args.get(first + 1) {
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

/// The key file of the endpoint at `url`: `api_key_path` when the config
/// names that endpoint, none when it is a default one (`url` is `None`).
/// `Err` when a key is configured and the config names neither endpoint.
fn endpoint_key_path<'a>(
    url: Option<&String>,
    other_url: Option<&String>,
    api_key_path: Option<&'a PathBuf>,
) -> anyhow::Result<Option<&'a PathBuf>> {
    let Some(path) = api_key_path else {
        return Ok(None);
    };
    anyhow::ensure!(
        url.is_some() || other_url.is_some(),
        "api_key_path is set and neither rpc_url nor ws_url is: a key is sent only to an \
         endpoint the config names"
    );
    Ok(url.map(|_| path))
}

/// The key in the file at `key_path`, when the endpoint has one.
fn load_api_key(key_path: Option<&PathBuf>) -> anyhow::Result<Option<ApiKey>> {
    key_path.map(|path| ApiKey::load(path)).transpose()
}

/// `<host>[:<port>] (api key)` or `(no api key)`. The host only: a URL's
/// user, path and query may hold a credential.
fn describe_endpoint(url: &str, keyed: bool) -> String {
    let host = url.parse::<Uri>().ok().and_then(|uri| {
        let host = uri.host()?.to_string();
        Some(
            uri.port_u16()
                .map_or(host.clone(), |port| format!("{host}:{port}")),
        )
    });
    format!(
        "{} ({})",
        host.as_deref().unwrap_or("<a url without a host>"),
        if keyed { "api key" } else { "no api key" }
    )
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

    fn rpc_key_path(&self) -> anyhow::Result<Option<&PathBuf>> {
        endpoint_key_path(
            self.rpc_url.as_ref(),
            self.ws_url.as_ref(),
            self.api_key_path.as_ref(),
        )
    }

    fn ws_key_path(&self) -> anyhow::Result<Option<&PathBuf>> {
        endpoint_key_path(
            self.ws_url.as_ref(),
            self.rpc_url.as_ref(),
            self.api_key_path.as_ref(),
        )
    }

    /// Where this config points, for an operator to read: `rpc <host> (api
    /// key), ws <host> (no api key)`. `Err` as the client builders are.
    pub fn endpoints(&self) -> anyhow::Result<String> {
        Ok(format!(
            "rpc {}, ws {}",
            describe_endpoint(&self.effective_rpc_url(), self.rpc_key_path()?.is_some()),
            describe_endpoint(&self.effective_ws_url(), self.ws_key_path()?.is_some()),
        ))
    }

    /// The HTTP client of this config's endpoint, authenticated by the key
    /// of `api_key_path` when `rpc_url` is set.
    pub fn rpc_client(&self) -> anyhow::Result<DeriverseRpcClient> {
        DeriverseRpcClient::new(
            self.effective_rpc_url(),
            self.effective_program_id(),
            self.commitment,
            self.http_timeout_secs,
            load_api_key(self.rpc_key_path()?)?,
        )
    }

    /// The websocket client of this config's endpoint, authenticated by the
    /// key of `api_key_path` when `ws_url` is set.
    pub fn subscription_client(&self) -> anyhow::Result<DeriverseRpcSubscriptionClient> {
        Ok(DeriverseRpcSubscriptionClient::new(
            self.effective_ws_url(),
            self.commitment,
            load_api_key(self.ws_key_path()?)?,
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

    fn rpc_key_path(&self) -> anyhow::Result<Option<&PathBuf>> {
        endpoint_key_path(
            self.rpc_url.as_ref(),
            self.ws_url.as_ref(),
            self.api_key_path.as_ref(),
        )
    }

    /// Where this config points, for an operator to read: `rpc <host> (api
    /// key)`. `Err` as `rpc_client` is for the key.
    pub fn endpoints(&self) -> anyhow::Result<String> {
        Ok(format!(
            "rpc {}",
            describe_endpoint(&self.effective_rpc_url(), self.rpc_key_path()?.is_some()),
        ))
    }

    /// The HTTP client of this config's endpoint, authenticated by the key
    /// of `api_key_path` when `rpc_url` is set. `Err` at
    /// `Commitment::Processed`: the expiry proof (spec Invariant 5) reads
    /// the block height at this commitment and holds on a finalized bank,
    /// and the node refuses `getTransaction` below `confirmed`.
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
            load_api_key(self.rpc_key_path()?)?,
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

    /// `--rpc-url=https://p` was read as no flag at all, and of two
    /// `--rpc-url` the second was dropped: both ran on a default endpoint.
    #[test]
    fn an_endpoint_flag_joined_to_its_value_or_repeated_is_an_error() {
        for (args, says) in [
            (
                argv(&["drv-probe", "version", "--rpc-url=https://rpc.example"]),
                "--rpc-url=",
            ),
            (
                argv(&["drv-probe", "soak", "--ws-url=wss://rpc.example"]),
                "--ws-url=",
            ),
            (
                argv(&["drv-probe", "soak", "--api-key-file=/secrets/k"]),
                "--api-key-file=",
            ),
            (
                argv(&[
                    "drv-probe",
                    "version",
                    "--rpc-url",
                    "https://a.example",
                    "--rpc-url",
                    "https://b.example",
                ]),
                "--rpc-url is given more than once",
            ),
        ] {
            let err = EndpointArgs::parse(&args).expect_err("refused").to_string();
            assert!(err.contains(says), "{args:?}: {err}");
        }
    }

    /// A file that is not there: a builder errs exactly when it reads the
    /// key, and only a key that was read can be sent.
    fn unreadable_key() -> Option<PathBuf> {
        Some(PathBuf::from("/nonexistent/provider-key"))
    }

    /// Reads at a keyed provider, feed on the default endpoint: the key
    /// stays with the provider. And the mirror.
    #[test]
    fn a_default_endpoint_is_built_without_the_key() {
        let reads_at_provider = DeriverseDataClientConfig {
            rpc_url: Some("https://rpc.example".to_string()),
            api_key_path: unreadable_key(),
            ..Default::default()
        };
        assert!(reads_at_provider.rpc_client().is_err(), "named: keyed");
        assert!(
            reads_at_provider.subscription_client().is_ok(),
            "the default websocket endpoint read the key"
        );
        let feed_at_provider = DeriverseDataClientConfig {
            ws_url: Some("wss://rpc.example".to_string()),
            api_key_path: unreadable_key(),
            ..Default::default()
        };
        assert!(
            feed_at_provider.subscription_client().is_err(),
            "named: keyed"
        );
        assert!(
            feed_at_provider.rpc_client().is_ok(),
            "the default HTTP endpoint read the key"
        );
        let exec = DeriverseExecClientConfig {
            ws_url: Some("wss://rpc.example".to_string()),
            api_key_path: unreadable_key(),
            ..Default::default()
        };
        assert!(
            exec.rpc_client().is_ok(),
            "the default HTTP endpoint read the key"
        );
    }

    /// A key and no endpoint named: nothing to send it to but a default.
    #[test]
    fn a_key_with_no_endpoint_named_is_an_error() {
        let key_path = std::env::temp_dir().join(format!("{}-apikey-nowhere", std::process::id()));
        std::fs::write(&key_path, "k-9d4e-secret\n").expect("write key file");
        let data = DeriverseDataClientConfig {
            api_key_path: Some(key_path.clone()),
            ..Default::default()
        };
        let exec = DeriverseExecClientConfig {
            api_key_path: Some(key_path),
            ..Default::default()
        };
        for err in [
            data.rpc_client().map(|_| ()).expect_err("data rpc"),
            data.subscription_client().map(|_| ()).expect_err("data ws"),
            exec.rpc_client().map(|_| ()).expect_err("exec rpc"),
        ] {
            let err = err.to_string();
            assert!(err.contains("api_key_path"), "{err}");
            assert!(!err.contains("9d4e"), "{err}");
        }
    }

    /// What a bin prints at start: the host of each endpoint and whether
    /// the key goes to it, and nothing else of the URL.
    #[test]
    fn endpoints_names_hosts_and_key_use_and_nothing_else_of_a_url() {
        let default = DeriverseDataClientConfig::default();
        assert_eq!(
            default.endpoints().expect("default"),
            "rpc rpc-mainnet.deriverse.io (no api key), ws rpc-mainnet.deriverse.io (no api key)"
        );
        let url = "https://user:pw-SECRET@rpc.example:8899/v1/path-SECRET?token=q-SECRET";
        let data = DeriverseDataClientConfig {
            rpc_url: Some(url.to_string()),
            api_key_path: unreadable_key(),
            ..Default::default()
        };
        assert_eq!(
            data.endpoints().expect("data"),
            "rpc rpc.example:8899 (api key), ws rpc-mainnet.deriverse.io (no api key)"
        );
        let exec = DeriverseExecClientConfig {
            rpc_url: Some(url.to_string()),
            api_key_path: unreadable_key(),
            ..Default::default()
        };
        assert_eq!(
            exec.endpoints().expect("exec"),
            "rpc rpc.example:8899 (api key)"
        );
        let feed_only = DeriverseExecClientConfig {
            ws_url: Some("wss://rpc.example".to_string()),
            api_key_path: unreadable_key(),
            ..Default::default()
        };
        assert_eq!(
            feed_only.endpoints().expect("exec, feed only"),
            "rpc rpc-mainnet.deriverse.io (no api key)"
        );
        let hostless = DeriverseExecClientConfig {
            rpc_url: Some("not a url SECRET".to_string()),
            ..Default::default()
        };
        assert_eq!(
            hostless.endpoints().expect("hostless"),
            "rpc <a url without a host> (no api key)"
        );
        let nowhere = DeriverseDataClientConfig {
            api_key_path: unreadable_key(),
            ..Default::default()
        };
        assert!(nowhere.endpoints().is_err());
    }

    #[test]
    fn a_missing_api_key_file_fails_the_client_build_and_names_the_path() {
        let path = PathBuf::from("/nonexistent/provider-key");
        let config = DeriverseDataClientConfig {
            rpc_url: Some("https://rpc.example".to_string()),
            ws_url: Some("wss://rpc.example".to_string()),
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
