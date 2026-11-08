//! Transaction-log decode (spec §1.5): log lines with prefix
//! `Program data: ` carry base64-encoded tag-prefixed Pod reports
//! (drv-models `log.rs`; reference decoder kit `logs-decoder.ts`).
//! `DeriverseLogEvent` is the tag union over the §1.5 report structs.
//! Unknown tags and non-report lines return `None` (the venue logs many
//! other tags; only the §1.5 set is adapter-relevant). All ids are integer
//! types end to end — nothing routes through f64 (Invariant 8).

use base64::Engine;
use drv_models::log::{
    log_type, PerpChangeLeverageReport, PerpFeesReport, PerpFillOrderReport, PerpFundingReport,
    PerpMassCancelReport, PerpNewOrderReport, PerpOrderCancelReport, PerpOrderRevokeReport,
    PerpPlaceOrderReport, SpotFeesReport, SpotFillOrderReport, SpotNewOrderReport,
    SpotOrderCancelReport, SpotPlaceOrderReport,
};

/// Prefix of a program-data log line.
pub const PROGRAM_DATA_PREFIX: &str = "Program data: ";

/// The line the Solana runtime appends once a transaction's log bytes hit
/// the cap; every line after it is lost (spec §1.9).
pub const LOG_TRUNCATED: &str = "Log truncated";

/// Tag union over the §1.5 report structs.
#[derive(Clone, Copy)]
pub enum DeriverseLogEvent {
    SpotPlaceOrder(SpotPlaceOrderReport),         // tag 10
    SpotFillOrder(SpotFillOrderReport),           // tag 11
    SpotNewOrder(SpotNewOrderReport),             // tag 12
    SpotOrderCancel(SpotOrderCancelReport),       // tag 13
    SpotFees(SpotFeesReport),                     // tag 15
    PerpPlaceOrder(PerpPlaceOrderReport),         // tag 18
    PerpFillOrder(PerpFillOrderReport),           // tag 19
    PerpNewOrder(PerpNewOrderReport),             // tag 20
    PerpOrderCancel(PerpOrderCancelReport),       // tag 21
    PerpOrderRevoke(PerpOrderRevokeReport),       // tag 22
    PerpFees(PerpFeesReport),                     // tag 23
    PerpFunding(PerpFundingReport),               // tag 24
    PerpMassCancel(PerpMassCancelReport),         // tag 26
    PerpChangeLeverage(PerpChangeLeverageReport), // tag 28
}

fn cast<T: bytemuck::Pod>(payload: &[u8]) -> Option<T> {
    // The venue may append fields in later program versions; require AT
    // LEAST the struct size and read the prefix (tag-prefixed Pod layout;
    // copy-out, alignment-proof).
    let need = std::mem::size_of::<T>();
    if payload.len() < need {
        return None;
    }
    bytemuck::try_pod_read_unaligned(&payload[..need]).ok()
}

/// Decode one raw log line. `None` for non-`Program data:` lines, bad
/// base64, empty payloads, and tags outside the §1.5 set.
#[must_use]
pub fn decode_program_data_line(line: &str) -> Option<DeriverseLogEvent> {
    let b64 = line.strip_prefix(PROGRAM_DATA_PREFIX)?;
    let payload = base64::engine::general_purpose::STANDARD
        .decode(b64.trim())
        .ok()?;
    let tag = *payload.first()?;
    match tag {
        log_type::SPOT_PLACE_ORDER => cast(&payload).map(DeriverseLogEvent::SpotPlaceOrder),
        log_type::SPOT_FILL_ORDER => cast(&payload).map(DeriverseLogEvent::SpotFillOrder),
        log_type::SPOT_NEW_ORDER => cast(&payload).map(DeriverseLogEvent::SpotNewOrder),
        log_type::SPOT_ORDER_CANCEL => cast(&payload).map(DeriverseLogEvent::SpotOrderCancel),
        log_type::SPOT_FEES => cast(&payload).map(DeriverseLogEvent::SpotFees),
        log_type::PERP_PLACE_ORDER => cast(&payload).map(DeriverseLogEvent::PerpPlaceOrder),
        log_type::PERP_FILL_ORDER => cast(&payload).map(DeriverseLogEvent::PerpFillOrder),
        log_type::PERP_NEW_ORDER => cast(&payload).map(DeriverseLogEvent::PerpNewOrder),
        log_type::PERP_ORDER_CANCEL => cast(&payload).map(DeriverseLogEvent::PerpOrderCancel),
        log_type::PERP_ORDER_REVOKE => cast(&payload).map(DeriverseLogEvent::PerpOrderRevoke),
        log_type::PERP_FEES => cast(&payload).map(DeriverseLogEvent::PerpFees),
        log_type::PERP_FUNDING => cast(&payload).map(DeriverseLogEvent::PerpFunding),
        log_type::PERP_MASS_CANCEL => cast(&payload).map(DeriverseLogEvent::PerpMassCancel),
        log_type::PERP_CHANGE_LEVERAGE => cast(&payload).map(DeriverseLogEvent::PerpChangeLeverage),
        _ => None,
    }
}

/// `true` iff a line equals [`LOG_TRUNCATED`] (spec §1.9).
#[must_use]
pub fn logs_truncated(logs: &[String]) -> bool {
    logs.iter().any(|l| l == LOG_TRUNCATED)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line_for<T: bytemuck::Pod>(report: &T) -> String {
        format!(
            "{PROGRAM_DATA_PREFIX}{}",
            base64::engine::general_purpose::STANDARD.encode(bytemuck::bytes_of(report))
        )
    }

    #[test]
    fn spot_place_order_round_trips() {
        let r = SpotPlaceOrderReport {
            tag: log_type::SPOT_PLACE_ORDER,
            side: 0,
            order_id: 987_654_321_012_345,
            qty: 33_000_000,
            price: 152_250_000_000,
            seq_no: 77,
            ..Default::default()
        };
        let Some(DeriverseLogEvent::SpotPlaceOrder(d)) = decode_program_data_line(&line_for(&r))
        else {
            panic!("expected SpotPlaceOrder");
        };
        assert_eq!(d.order_id, 987_654_321_012_345);
        assert_eq!(d.seq_no, 77);
    }

    #[test]
    fn spot_fill_and_cancel_round_trip() {
        let f = SpotFillOrderReport {
            tag: log_type::SPOT_FILL_ORDER,
            order_id: 42,
            seq_no: 78,
            ..Default::default()
        };
        assert!(matches!(
            decode_program_data_line(&line_for(&f)),
            Some(DeriverseLogEvent::SpotFillOrder(d)) if d.order_id == 42
        ));
        let c = SpotOrderCancelReport {
            tag: log_type::SPOT_ORDER_CANCEL,
            order_id: 43,
            seq_no: 79,
            ..Default::default()
        };
        assert!(matches!(
            decode_program_data_line(&line_for(&c)),
            Some(DeriverseLogEvent::SpotOrderCancel(d)) if d.order_id == 43
        ));
    }

    #[test]
    fn spot_new_order_and_fees_round_trip() {
        let n = SpotNewOrderReport {
            tag: log_type::SPOT_NEW_ORDER,
            side: 1,
            qty: 64_514_173,
            crncy: 4_949_518,
            seq_no: 80,
            ..Default::default()
        };
        let Some(e) = decode_program_data_line(&line_for(&n)) else {
            panic!("expected SpotNewOrder");
        };
        let DeriverseLogEvent::SpotNewOrder(d) = e else {
            panic!("expected SpotNewOrder");
        };
        assert_eq!((d.side, d.qty, d.crncy), (1, 64_514_173, 4_949_518));

        let f = SpotFeesReport {
            tag: log_type::SPOT_FEES,
            fees: 246,
            ref_payment: 3,
            seq_no: 81,
            ..Default::default()
        };
        let Some(e) = decode_program_data_line(&line_for(&f)) else {
            panic!("expected SpotFees");
        };
        let DeriverseLogEvent::SpotFees(d) = e else {
            panic!("expected SpotFees");
        };
        assert_eq!((d.fees, d.ref_payment), (246, 3));
    }

    #[test]
    fn truncation_marker_detected() {
        let lines = |ls: &[&str]| ls.iter().map(|l| (*l).to_string()).collect::<Vec<_>>();
        assert!(logs_truncated(&lines(&[
            "Program DRVSpZ2YUYYKgZP8XtLhAGtT1zYSCKzeHfb4DgRnrgqD invoke [1]",
            "Log truncated",
        ])));
        assert!(!logs_truncated(&lines(&[
            "Program DRVSpZ2YUYYKgZP8XtLhAGtT1zYSCKzeHfb4DgRnrgqD invoke [1]",
            "Program log: Log truncated",
            "Log truncated now",
        ])));
        assert!(!logs_truncated(&[]));
    }

    #[test]
    fn non_report_lines_are_none() {
        assert!(decode_program_data_line("Program log: Instruction: NewSpotOrder").is_none());
        assert!(decode_program_data_line("Program data: !!!not-base64!!!").is_none());
        assert!(decode_program_data_line("Program data: ").is_none());
        // Unknown tag (200) — payload decodes, tag unmatched.
        let unk = format!(
            "{PROGRAM_DATA_PREFIX}{}",
            base64::engine::general_purpose::STANDARD.encode([200u8, 0, 0, 0])
        );
        assert!(decode_program_data_line(&unk).is_none());
    }

    #[test]
    fn truncated_payload_is_none_not_panic() {
        let short = format!(
            "{PROGRAM_DATA_PREFIX}{}",
            base64::engine::general_purpose::STANDARD.encode([log_type::SPOT_FILL_ORDER, 1, 2])
        );
        assert!(decode_program_data_line(&short).is_none());
    }
}
