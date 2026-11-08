#!/usr/bin/env node
// One-shot: decode the captured SpotClientInfos account bytes with
// @deriverse/kit's own models (SpotTradeAccountHeaderModel +
// SpotClientInfoModel, kit structure_models) and dump every 64-byte row.
// u32 fields come from SpotClientInfoModel.fromBuffer; i64 fields are read
// as BigInt at the model's OFFSET_* constants and written as decimal strings
// (fromBuffer's readI64 goes through Number, inexact above 2^53). The order
// counts are the kit's own reads (client-queries.ts:182-185).
// Usage: node dump_kit_spot_client_infos.cjs <kit-clone-root> <spot_client_infos_instr0.bin> > spot_client_infos_instr0_kit.json
'use strict';
const fs = require('fs');
const path = require('path');

const kitRoot = process.argv[2];
const binPath = process.argv[3];
if (!kitRoot || !binPath) {
  console.error('usage: node dump_kit_spot_client_infos.cjs <kit-clone-root> <spot_client_infos_instr0.bin>');
  process.exit(1);
}
const req = (p) => require(path.join(kitRoot, p));
const { SpotTradeAccountHeaderModel, SpotClientInfoModel } = req('dist/structure_models.js');

const raw = fs.readFileSync(binPath);
const asB64Response = [raw.toString('base64'), 'base64'];
const header = SpotTradeAccountHeaderModel.fromBuffer(asB64Response);
const H = SpotTradeAccountHeaderModel.LENGTH;
const R = SpotClientInfoModel.LENGTH;

const rows = [];
for (let t = 0; H + (t + 1) * R <= raw.length; ++t) {
  const off = H + t * R;
  const m = SpotClientInfoModel.fromBuffer(asB64Response, off);
  const i64 = (o) => raw.readBigInt64LE(off + o).toString();
  rows.push({
    temp_id: t,
    client: m.client,
    filled_orders: m.filledOrders,
    bids_entry: m.bidsEntry,
    asks_entry: m.asksEntry,
    bids_count: raw.readUint16LE(off + SpotClientInfoModel.OFFSET_BIDS_ENTRY + 2),
    asks_count: raw.readUint16LE(off + SpotClientInfoModel.OFFSET_ASKS_ENTRY + 2),
    avail_asset_tokens: i64(SpotClientInfoModel.OFFSET_AVAIL_ASSET_TOKENS),
    avail_crncy_tokens: i64(SpotClientInfoModel.OFFSET_AVAIL_CRNCY_TOKENS),
    in_orders_asset_tokens: i64(SpotClientInfoModel.OFFSET_IN_ORDERS_ASSET_TOKENS),
    in_orders_crncy_tokens: i64(SpotClientInfoModel.OFFSET_IN_ORDERS_CRNCY_TOKENS),
    bid_slot: m.bidSlot,
    ask_slot: m.askSlot,
  });
}

process.stdout.write(JSON.stringify({
  kit_version: req('package.json').version,
  header: {
    version: header.version,
    instr_id: header.instrId,
  },
  rows,
}, null, 2));
