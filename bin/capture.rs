//! Fixture capture, read-only; writes the bytes + a sidecar under
//! tests/fixtures/.
//! - `--account instr` (default; M1a acceptance 3): the WSOL/USDC (instr 0)
//!   account's 2344-byte snapshot region → `instr{i}_mainnet.{bin,json}`.
//! - `--account spot-client-infos` (M1c, spec §1.8): instr `i`'s whole
//!   `SpotClientInfos` account → `spot_client_infos_instr{i}.{bin,json}`.
//!
//! Endpoint flags (every subcommand): `--rpc-url <url>`, `--ws-url <url>`,
//! `--api-key-file <path>` (the key travels as a header, never in a URL).
//! The first line on stderr names the endpoint the run uses.
//!
//! Usage: drv-capture [--account instr|spot-client-infos] [--instr 0]
//!                    [--out-dir crates/adapters/deriverse/tests/fixtures]

use std::str::FromStr;

use solana_pubkey::Pubkey;

use nautilus_deriverse::common::consts::{INSTR_SNAPSHOT_LEN, PROGRAM_ID, PROGRAM_VERSION};
use nautilus_deriverse::config::{DeriverseDataClientConfig, EndpointArgs};
use nautilus_deriverse::decode::instr::decode_instr_account;
use nautilus_deriverse::decode::spot::spot_client_info;
use nautilus_deriverse::rpc::SolanaRpc;
use nautilus_deriverse::tx::accounts::{resolve_directory, spot_client_infos_address};

fn arg(name: &str, default: &str) -> String {
    let args: Vec<String> = std::env::args().collect();
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .cloned()
        .unwrap_or_else(|| default.to_string())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    env_logger::init();
    let account = arg("--account", "instr");
    let instr_id: u32 = arg("--instr", "0").parse()?;
    let out_dir = arg("--out-dir", "crates/adapters/deriverse/tests/fixtures");
    anyhow::ensure!(
        account == "instr" || account == "spot-client-infos",
        "--account must be instr or spot-client-infos, got {account}"
    );
    let endpoint = EndpointArgs::parse(&std::env::args().collect::<Vec<_>>())?;
    let cfg = DeriverseDataClientConfig::default().with_endpoint(&endpoint);
    eprintln!("endpoints: {}", cfg.endpoints()?);
    let rpc = cfg.rpc_client()?;
    let program_id = Pubkey::from_str(PROGRAM_ID)?;
    let dir = resolve_directory(&rpc, &program_id, PROGRAM_VERSION).await?;
    let meta = dir
        .instruments
        .get(&instr_id)
        .ok_or_else(|| anyhow::anyhow!("instr {instr_id} not found on mainnet"))?;

    if account == "spot-client-infos" {
        let pubkey = spot_client_infos_address(&dir, meta);
        let (slot, bytes) = rpc
            .get_account_info(&pubkey.to_string(), None)
            .await?
            .ok_or_else(|| anyhow::anyhow!("spot client infos account {pubkey} missing"))?;
        // Sanity before writing: tag, version, instr_id and row 0 decode.
        spot_client_info(&bytes, PROGRAM_VERSION, instr_id, 0)?;
        std::fs::write(
            format!("{out_dir}/spot_client_infos_instr{instr_id}.bin"),
            &bytes,
        )?;
        std::fs::write(
            format!("{out_dir}/spot_client_infos_instr{instr_id}.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "len": bytes.len(),
                "instr_id": instr_id,
            }))?,
        )?;
        println!(
            "captured spot client infos of instr {instr_id} ({pubkey}): {} bytes at slot {slot}",
            bytes.len()
        );
        return Ok(());
    }

    let (slot, bytes) = rpc
        .get_account_info(
            &meta.account.to_string(),
            Some((0, INSTR_SNAPSHOT_LEN as u64)),
        )
        .await?
        .ok_or_else(|| anyhow::anyhow!("instrument account missing"))?;
    // Sanity before writing: it must decode with a two-sided spot book.
    let snap = decode_instr_account(&bytes, slot, PROGRAM_VERSION)?;
    anyhow::ensure!(
        snap.spot_bids.len > 0 && snap.spot_asks.len > 0,
        "captured book is one-sided; re-run during active quoting"
    );
    std::fs::write(format!("{out_dir}/instr{instr_id}_mainnet.bin"), &bytes)?;
    std::fs::write(
        format!("{out_dir}/instr{instr_id}_mainnet.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "pubkey": meta.account.to_string(),
            "slot": slot,
            "len": bytes.len(),
            "asset_decs": meta.asset_decs,
        }))?,
    )?;
    println!(
        "captured instr {instr_id}: {} bytes at slot {slot}; spot TOB raw bid={} ask={}",
        bytes.len(),
        snap.spot_bids.top().unwrap().px,
        snap.spot_asks.top().unwrap().px,
    );
    Ok(())
}
