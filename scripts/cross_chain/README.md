# Cross-chain liquidation replay

Run the saved cases from the integration checkout. Only regeneration needs a second repo.

```sh
cargo test --locked -p liquidium-pipeline --lib liquidation_stress::cross_chain -- --nocapture
cargo test --locked -p liquidium-pipeline --lib liquidation_stress::cross_chain::stress_2k -- --ignored --nocapture
cargo test --locked -p liquidium-pipeline --lib liquidation_stress::cross_chain::stress_10k -- --ignored --nocapture
```

To run the same cases with the simulator feature flags, the planning and contention
tests, the existing synthetic 2K load and the share watcher backlog, use

```sh
RUST_LOG=liquidium_pipeline=error cargo test --locked -p liquidium-pipeline --lib --features simulator,plain-logs liquidation_stress -- --include-ignored --skip soak_100k --skip volume::stress_10k --test-threads=2 --nocapture
```

## How to reproduce the input

```sh
python3 -B scripts/cross_chain/generate.py --check
```

The default source is the sibling `liquidium-cross-chain-local` checkout. Use
`--repo /path/to/liquidium-cross-chain-local` to override it. Omit `--check`
to replace `replay.json` deliberately. Review the diff before using a new baseline.

The generator runs the cross-chain Python model against its bundled
`fast-sim/data/refresh25/inputs.json` snapshot of 454 borrowers and three bots.
The saved file records input and model hashes, parameters, market outcomes and
raw repayment and collateral amounts. The source checkout was `f3229c3d`.
The model stops at its shortfall threshold if it trips before the target.
The drops below apply to BTC, ETH and ICP.

| Case | Target drop | Ramp | Seed | Purpose |
| --- | ---: | ---: | ---: | --- |
| Quiet | 2% | 900 s | 117 | Require zero simulated liquidation attempts |
| Normal | 15% | 900 s | 117 | Execute five fills across all four routes, four at a time |
| Burst | 25% | 180 s | 117 | Submit 100 overlapping requests together |
| Disrupted | 45% | 180 s | 281 | Mix rejected calls, lost replies and failed token delivery in batches of 12 |
| 2K and 10K | Disrupted input | Repeated | 281 | Use batches of 100 and a fresh journal every 200 requests |

## What the tests establish

The simulator supplies repayment sizes and collateral amounts. A repayment counts
even if a subsequent exchange quote fails. The Rust test assigns a unique synthetic
borrower to each copy and exercises wallet and supply funding with both token and
share payouts. Each 200-request window starts with enough funds for all offers.
The fixture uses synthetic ledgers, a fixed fee of ten raw units, a unit lending
index and a test signer. The share credit adds back the simulated token transfer
fee. The market model uses floating-point arithmetic.

The pipeline signs the calls, reserves funds, persists receipts to SQLite and
recovers lost replies after the test reopens the journal. The test checks raw
balances, free shares, exact row counts and a second reconciliation with no new
payments. A pending share credit can temporarily block supply in the same position.
The harness checks the typed reason, waits for reconciliation and resubmits that
opportunity once. A second deferral or a deferral in an unrelated pool fails the test.

A failed token delivery leaves the repayment recorded and the row waiting for
collateral. These counts measure repayments through journal intake. They exclude
venue completion, realized profit, native throughput and long-lived database growth.
The local pool checkout at `85d6b51e` lacks `liquidate_from_supply`. No live
PocketIC workbench, external ledger, production key or real exchange is used.

## Local run on 18 December 2026

Integration merge `5991f64` starts at `origin/main` (`fca91f5`) and contains
the 12 open PR heads from #93, #95, #96, #113, #115, #116, #117, #118, #119,
#121, #122 and #120. The four market profiles reproduced byte for byte with
`generate.py --check`.

| Replay | Requests | Repaid | Injected refusals | Lost replies recovered | Deliveries waiting | Deferred once |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Normal | 20 | 20 | 0 | 0 | 0 | 0 |
| Burst | 100 | 100 | 0 | 0 | 0 | 0 |
| Disrupted | 48 | 43 | 5 | 12 | 3 | 2 |
| 2K | 2,000 | 1,800 | 200 | 400 | 100 | 78 |
| 10K | 10,000 | 9,000 | 1,000 | 2,000 | 500 | 399 |

Recovered replies and waiting deliveries are subsets of repaid requests.
Deferrals count initial admission delays, including requests that later received
a simulated refusal. Every deferred request reached the mock Lending endpoint on
the second pass. With a permanent unresolved credit, that position could remain
unavailable longer. This run gives no bound on that delay.
