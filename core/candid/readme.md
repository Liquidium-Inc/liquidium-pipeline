# Lending Candid

`lending.did` is copied from `canisters/lending/lending.did` at
[`Liquidium-Inc/liquidium-pool` dev commit `58fab617`](https://github.com/Liquidium-Inc/liquidium-pool/blob/58fab617b8bb50928ac19a73d82190ed5c7c39dd/canisters/lending/lending.did).
Use the committed file at that revision, not an uncommitted Candid in a local canister checkout.

It also includes `LiquidationSharesDebited` from
[`liquidium-pool` PR 239](https://github.com/Liquidium-Inc/liquidium-pool/pull/239), which that
revision predates. The bot must read this event before Lending starts writing it.
Drop this note when the pinned revision contains the event.

Generate wire types with the existing `didc 0.5.3` executable:

```bash
python3 scripts/generate_lending_bindings.py
python3 scripts/generate_lending_bindings.py --check
```

The generator keeps only wire types, maps byte buffers to existing `Vec<u8>` types,
and adds the derives needed by the bot's journal and contract tests. Live calls
continue through `PipelineAgent`, including its authentication and recovery paths.
The bot-facing adapters remain in `core/src/types/protocol_types.rs`.

## Dev API verification

Read `candid:service` metadata from `nja4y-2yaaa-aaaae-qddxa-cai` on `ic-dev`
with provider `https://icp0.io`. Verify supply submission/lookup, funding metadata,
and the new event variants without making an update call:

```bash
TERM=xterm-256color dfx --identity anonymous canister --network https://icp0.io \
  metadata nja4y-2yaaa-aaaae-qddxa-cai candid:service
```

Metadata verifies the deployed wire interface; it does not prove which nonce
implementation is deployed. The canonical supply signing message is defined in
`canisters/lending/src/interface/liquidation.rs` at the pinned revision.

The Phase 1 comparison used structural equality for `liquidate_from_supply`,
`get_supply_funded_liquidation`, `get_liquidation`, `liquidate_with_slippage`,
`list_events`, `get_nonce`, `get_wallet_profile`, `get_emergency_pause`, and
`get_liquidators`; all nine matched, including reachable event variants.
Compare this method subset without the source constructor: the deployed metadata
omits that constructor and exposes additional dev-only methods, so equality of
the entire service is not expected.

## Separate SDK follow-up

This bot change does not update the SDK repository. That work must refresh its
Candid, JavaScript, and TypeScript bindings from the same revision, including
`EmergencyPauseUpdated`, `LiquidationSharesCredited` and `LiquidationSharesDebited`.

- Add supply execution and lookup methods plus token/share payout selection.
- Keep wallet allowance handling on wallet funding only, and reuse prepared wallet actions and signature normalization for external signing.
- Build the supply signing message exactly as the canister does and read the signing wallet's current nonce.
- Format repayment and minimum amounts with Candid `Nat` underscore grouping; format expiry and nonce as ordinary decimal integers.
- Use actual ingress caller authentication for ICP and the linked profile for funding; ICP authorization does not consume a wallet nonce.
- Return actual repayment, burned shares, payout amounts, funding metadata, and delivery status without treating delivery failure as repayment rollback.
- Retain unresolved acceptance without refreshing authorization, and update the SDK's docs, examples, and integration skill alongside its public interfaces.

The canonical message fixtures live in `core/src/types/tests/supply_contract.rs`.
