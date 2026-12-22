# Liquidator Bot Framework for ICP

A modular, event-driven off-chain liquidation bot framework for [Internet Computer (ICP)](https://internetcomputer.org/) protocols.
Inspired by Artemis/MEV patterns and designed for permissionless, community-driven liquidations.

## Table of Contents

- [Features](#features)
- [At a Glance](#at-a-glance)
- [Bot architecture](#bot-architecture)
- [Use supply-funded liquidations](#use-supply-funded-liquidations)
- [Supply-Funded Liquidation Implementation](#supply-funded-liquidation-implementation)
- [Quick Install](#quick-install)
- [Configuration](#configuration)
- [Identity Management](#identity-management)
- [CLI Commands](#cli-commands)
- [Operations Runbook](#operations-runbook)
- [Developer Setup](#developer-setup)
- [Kraken Venue](#kraken-venue)
- [Rift Venue](#rift-venue)
- [Native Simulator](#native-simulator)
- [Security](#security)
- [Troubleshooting](#troubleshooting)
- [License](#license)

---

## Features

- **Pipeline Architecture** — Composable async stages for discovery, strategy filtering, execution, multi-venue swap finalization, and CSV export.
- **Multi-Venue Swaps** — Configurable ordered venues across ICPSwap, MEXC, Rift, and Kraken (`ENABLED_SWAP_VENUES`).
- **Multi-Chain Bridges** — Built-in ckETH/ckERC20, ckBTC, and ckSOL bridge settlement backends.
- **Multi-Account Isolation** — Separate liquidator, Resupply, trader, recovery, per-liquidation ICPSwap child, and bridge identities derived from one mnemonic.
- **Persistent SQLite WAL** — Resumable, crash-safe execution with operator reconciliation for ambiguous custody.
- **CLI & Attachable TUI** — Manage daemon pause/resume, balances, withdrawals, reconciliation, and identities.

## At a Glance

- **Default venues:** `ENABLED_SWAP_VENUES=icpswap,mexc`; disable `mexc` when credentials are unset. Add `rift` for a bridge-and-swap fallback on ckUSDC, ckUSDT, ckETH, and ckBTC (see [Rift Venue](#rift-venue)). Add `kraken` for ICP, ckUSDC, and ckETH on Kraken (see [Kraken Venue](#kraken-venue)). `SWAPPER` is obsolete and ignored.
- **Config precedence:** shell env vars > local `.env` > `~/.liquidium-pipeline/config.env`.
- **Required env vars (minimum):** `MNEMONIC_FILE`, `IC_URL`, `EVM_RPC_URL`, `LENDING_CANISTER`, `DEBT_ASSETS`, `COLLATERAL_ASSETS`.
- **Primary operations:** `liquidator run`, `liquidator tui`, `liquidator balance`, `liquidator withdraw`, `liquidator reconcile`, `liquidator account show`.
- **Persistence:** Single SQLite WAL (`DB_PATH`) shared by discovery, execution, and TUI. The older two-database layout (`LIQUIDATIONS_DB_PATH` / `intake_import_state`) is rejected at startup rather than auto-migrated; reconcile those files before upgrading.

---

## Bot architecture

The liquidation loop discovers borrowers, prices collateral and sizes each offer against a single funding source. The executor reserves the offer before sending it. Repayment can finish while collateral delivery, trading and replenishment are still in progress.

```mermaid
flowchart LR
    L[Live balances and positions] --> A[Accounting]
    J[(SQLite journal)] --> A
    A --> S[Strategy and manual operations]
    S --> C[Validate and reserve]
    C --> J
    C --> E[Send signed request]
    E --> J
    J --> W[Independent recovery and settlement workers]
    W --> J
```

| Responsibility | Entry point | Decision |
|---|---|---|
| Discovery and pricing | [Liquidation loop](pipeline/src/commands/liquidation_loop.rs) and [strategy](pipeline/src/stages/simple_strategy.rs) | Choose the largest feasible offer, breaking ties in configured order. |
| Accounting | [Accounting](pipeline/src/accounting.rs) and [journal](pipeline/src/persistance/liquidation_intake.rs) | Calculate capacity by wallet and ledger or by profile and pool. Recheck competing claims at admission. |
| Execution | [Executor](pipeline/src/stages/executor) | Protect the borrower and debt pool across both funding modes. Save the exact request and claim before submission. |
| Recovery | [Execution worker](pipeline/src/commands/execution_worker.rs) | Check uncertain requests independently of the next discovery cycle. Keep their claims until evidence settles them. |
| Settlement | [Share watcher](pipeline/src/stages/share_withdraw) and [finalizer](pipeline/src/stages/finalize.rs) | Track collateral, swaps and refills separately from accepted repayments. |

### How to read available funds

At startup and on each cycle, live reads supply the balances for the resources being used. The journal supplies outstanding obligations. A cycle refresh never clears an open claim. For example, 100 live shares with 30 reserved leave 70 available for another borrower. If the balance drops to 70 while the outcome is still uncertain, only 40 are available until the debit is confirmed.

A quote can become stale. Before sending, the bot checks the relevant journal state again inside a short SQLite transaction. A competing claim can reduce the offer or require a fresh read. Network calls happen outside the transaction. An unavailable source can be skipped while other funding sources continue.

The journal records the bot's own actions. An external withdrawal and an incoming credit can offset each other between two balance reads. A balance change alone cannot identify a liquidation, prove a swap completed or authorize replaying an uncertain withdrawal. Keep the original request IDs and settlement evidence for recovery.

## Use supply-funded liquidations

Lending can burn the bot's supply shares to repay a borrower's debt.
The bot does not need to withdraw the tokens first.
For example, to repay ckUSDC debt against ICP collateral, supply **ckUSDC**.

### 1. Select the funding source

The bot uses the Lending profile linked to its Main ICP principal.
The profile must have no debt. It must differ from the borrower's profile.

To use supply first and Main as a fallback, set one value in the [bot configuration](#configuration).

```dotenv
LIQUIDATION_PREFERENCE=supply,wallet
```

Leave `LIQUIDATION_FUNDING_PROFILE` unset for normal use.
Set it only to check the linked profile ID. If the IDs differ, the bot cannot use supply.

| Preference | How the bot selects funds |
|---|---|
| `wallet,supply` (default) | Prefer Main when both sources cover the target. |
| `supply,wallet` | Prefer supply when both sources cover the target. |
| `supply` | Use only the supply position. |
| `wallet` | Use only Main. |

The bot uses one source per liquidation. It never adds the two balances together.
If only one enabled source covers the target, the bot uses that source.
Otherwise, the bot compares the available offers. It selects the larger offer.
If the offers are equal, it uses the first source in the list.
It checks the profit again before submission.

### 2. Fund the debt pool

1. Open `liquidator tui`. Leave the daemon stopped if it is offline.
2. If the daemon is running, check its status. Press `r` only if you need to pause it.
3. Press `w` to open the transfer form.
4. Select `main` as the source.
5. Select the debt asset and the `supplied` destination for its pool.
6. Enter the amount in tokens. Leave enough in Main for the transfer fee.
7. Check the pool ID and amount before you select **Submit**.
8. Wait for Lending to credit the deposit. Check the supplied balance in **Balances**.

Only free shares can fund a repayment. The bot excludes held collateral and pending debits.

### 3. Check the offer

Use the same network, configuration and `DB_PATH` as the daemon.
Set the three shell variables below to the borrower profile and the two pool principals.
This read-only example requests 10 ckUSDC. The ckUSDC ledger uses six decimal places.

```bash
liquidator liquidation-dry-run \
  --borrower "${BORROWER:?Set the borrower profile}" \
  --debt-pool "${DEBT_POOL:?Set the ckUSDC pool}" \
  --collateral-pool "${COLLATERAL_POOL:?Set the ICP pool}" \
  --repayment-native 10000000
```

Look for `Funding Supply` and `partial false`.
Suppose supply has 6 ckUSDC available and Main has 12 ckUSDC.
With `supply,wallet`, the bot offers all 10 ckUSDC from Main.
If the borrower is healthy, the command stops after the funding check.
See [Quote a Liquidation](#quote-a-liquidation) for caller options.

Check the funding source and amount before you start or restart the daemon.
Start it only when you are ready for live liquidations. A restart clears the pause.

### 4. Check the result

Open **Executions**. Find the liquidation ID. Read **Funding → Payout**.

- **Supply → Tokens** means Lending burned supply shares and paid collateral in tokens.
- **Supply → Shares** means Lending burned supply shares and credited collateral shares.

`SHARE_PAYOUT_ENABLED` controls the collateral payout. It does not select the repayment source.
If the bot must swap the collateral, check the return to **Resupply**.
The worker deposits available tokens from that account when the pool has capacity.
Check the Lending credit separately. A completed swap does not confirm the refill.
If Lending pays shares in the same funding position, the shares stay supplied.

If a request times out, do not submit a second request.
Follow the [Operations Runbook](#operations-runbook) to check the original request.

## Supply-Funded Liquidation Implementation

The diagram follows a liquidation from funding selection through settlement and supply replenishment.

```mermaid
flowchart TD
    A[Discover liquidation candidate] --> B[Build native-unit quote]
    B --> C[Compare available wallet and supply funds]
    C --> E[Select largest feasible offer from one source]
    E --> G{Funding source}
    G -->|Wallet| H[Existing authorization and funding flow]
    G -->|Supply| I[Check linked profile, no debt and supplied balance]
    I --> J[Authorize supply request with caller and expiry]
    H --> K{SHARE_PAYOUT_ENABLED}
    J --> K
    K -->|False| L[Require collateral liquidity]
    K -->|True| N[Select tokens or shares from liquidity and margin]
    N -->|Tokens| L
    N -->|Shares| M[Credit authorized profile]
    L --> O[Persist exact submission intent, then submit]
    M --> O
    O --> P{Submission outcome}
    P -->|Accepted| Q[Persist liquidation ID and funding metadata]
    P -->|Ambiguous| R[Reconcile original submission and canister records]
    R -->|Acceptance established| Q
    R -->|Unresolved| S[Keep reservation and block replacement]
    Q --> T[Track repayment and collateral delivery separately]
    T --> U{Collateral received}
    U -->|Tokens| V[Existing token settlement]
    U -->|Shares| W[Record holding and withdraw when liquidity returns]
    W --> V
    V --> X{Original funding source}
    X -->|Wallet| Y[Return debt tokens to Main]
    X -->|Supply| Z[Receive debt tokens in Resupply]
    Z --> Refill[Supply the available wallet balance as capacity opens]
    Refill --> AA[Confirm deposit credit without duplicate transfers]
```

---

## Quick Install

```bash
curl -fsSL https://raw.githubusercontent.com/Liquidium-Inc/liquidium-pipeline/main/install.sh | bash
```

Install a specific tag or branch:

```bash
curl -fsSL https://raw.githubusercontent.com/Liquidium-Inc/liquidium-pipeline/main/install.sh | bash -s -- --tag v1.2.3
curl -fsSL https://raw.githubusercontent.com/Liquidium-Inc/liquidium-pipeline/main/install.sh | bash -s -- --branch main
```

- User-only install (no sudo) under `~/.liquidium-pipeline`, symlinked to `~/.local/bin/liquidator`.
- Re-running updates the repo and binary without overwriting `~/.liquidium-pipeline/config.env`.
- Customize via env/args: `TAG`, `BRANCH`, `BIN_NAME`, `INSTALL_DIR`, `SKIP_RUST=true`.

### Upgrade and Rollback Notes

- **Drain before major cutovers or rollbacks:** pause the running binary, let all `Enqueued`, `InFlight`, `FailedRetryable`, and `held_shares` rows finish, and reconcile or manually recover every `OperatorRequired` and `Unresumable` row before upgrading from a pre-multi-venue binary or rolling back to an older binary. Older binaries cannot resume `meta_v2`, isolated ICPSwap legs, or `held_shares` rows.
- **ICPSwap multi-hop upgrade:** set `MULTI_VENUE_MAX_ORACLE_DISCOUNT_BPS=500` in `config.env` before restarting; startup stops if it is at or below `ICPSWAP_MAX_ROUTE_COST_BPS` (default `300`).
- **Default venues on upgrade:** `ENABLED_SWAP_VENUES` defaults to `icpswap,mexc`. Set `ENABLED_SWAP_VENUES=mexc` explicitly for a CEX-only deployment.
- **Legacy env alias:** `CEX_BUY_INVERSE_OVESPEND_BPS` remains accepted; `CEX_BUY_INVERSE_OVERSPEND_BPS` is canonical.

---

## Configuration

The bot loads configuration in order of precedence:

1. Shell environment variables (always win)
2. `.env` in the current working directory
3. `~/.liquidium-pipeline/config.env` (created by `install.sh`)

See [`config.env`](config.env) for the complete, annotated list of configuration keys and defaults (and `pipeline/src/config.rs` for validation rules). Key operational settings:

- **Monitoring:** `WATCHDOG_WEBHOOK` sends JSON POST alerts; `SLACK_WEBHOOK_URL` enables Slack alerts for low balances (`LOW_BALANCE_THRESHOLDS`, `BALANCE_CHECK_EXCLUDE`), lifecycle changes, and finalized liquidations (tagged with `BOT_NAME`).
- **Bad debt:** `BUY_BAD_DEBT=true` also repays unprofitable and zero-collateral debt (a zero-collateral repayment can lose the full repaid amount); `MULTI_VENUE_BAD_DEBT_MIN_NET_EDGE_BPS` (default `-500`) only governs swap planning afterwards. Normal settlement uses `MULTI_VENUE_SETTLEMENT_MIN_NET_EDGE_BPS` (default `-150`).
- **Share payout:** `SHARE_PAYOUT_ENABLED` (default `true`) takes collateral as pool supply shares when free liquidity is below seized collateral plus `SHARE_PAYOUT_LIQUIDITY_MARGIN_BPS` (default `500`), then withdraws when liquidity returns unless the shares stay in the funding position.
  - **No cap & price risk:** nothing caps total held shares; watch `share_holding_total`, `share_holding_total_usd`, and low-balance alerts. Turning `SHARE_PAYOUT_ENABLED=false` stops new share liquidations while still withdrawing existing held rows.

- **Funding order.** Set `LIQUIDATION_PREFERENCE=wallet,supply`, `supply,wallet`, or a single source. The bot uses the largest feasible repayment from one source, breaking ties in configured order. It recalculates collateral and profit for smaller offers. An unresolved repayment excludes only another attempt on the same borrower and debt pool and the funds claimed by that request.
- **Supply account.** The bot uses the ICP caller's registered lending profile. Set `LIQUIDATION_FUNDING_PROFILE` to pin it. The profile must have no outstanding debt, differ from the borrower, and cover the full offer in the debt asset. Frozen pools can still qualify for supply-funded liquidations.
- **Supply authorization.** `SUPPLY_COLLATERAL_SLIPPAGE_BPS` defaults to `500` and applies to gross collateral after share rounding. `SUPPLY_LIQUIDATION_EXPIRY_SECS` defaults to `120` and accepts `1` to `300` seconds. Emergency-pause permissions apply to the caller principal.
- **Replenishment.** Supply-funded liquidations return debt tokens to Resupply. Same-asset share collateral stays supplied. The worker supplies the available balance, including external transfers, late payouts and returned funds. It retries on subsequent ticks, even after a restart or without another liquidation. A full or frozen pool leaves the funds in Resupply and the pool available for other operations. The next position read includes newly credited shares.

### Parked Rows & Operator Reconciliation

`OperatorRequired` and `FailedPermanent` rows leave the automatic retry queue so ambiguous custody is never double-spent. Every park raises an `OperatorRequired` alert.

Inspect and release parked rows against the running daemon:

```bash
liquidator reconcile <liq_id>
liquidator reconcile <liq_id> --release
liquidator reconcile <liq_id> --landed <receipt_or_provider_id>
liquidator reconcile <liq_id> --absent
```

Pass `--leg <leg_id>` when more than one leg of the row is parked. Releasing resets attempt/failure counters, the route-search deadline, and recovery-preparation counters. `FailedPermanent` rows cannot be released.

Common share-payout park cases:

| Case | What to check | Action |
|---|---|---|
| Withdraw outcome unknown | Check the signed request status and matching Lending outflow. | `--landed <withdraw_id>` if it ran, or `--absent` if it did not. Plain `--release` is refused to prevent double-withdraw. |
| Trader shortfall for 30 minutes | Check the payout or withdrawal IDs, current Trader balance and competing debits. | After funding, use `--release` to queue only the swap. |
| Pool checks failed after 30 minutes | Check the outflow ID, pool subaccount and destination ledger. | Investigate delivery with the pool operator. Do not repeat the withdrawal. |
| Position empty, row still expects tokens | Lending profile position and withdraw history | `--absent` if empty (uses the accepted swap budget if available), or `--release` to re-check. |
| Credited profile mismatch | Lending position and liquidation result | Reconcile position and transfers before releasing. |

An uncertain share debit keeps its reservation. Check the original request and Lending outflow before using `--landed <withdraw_id>` or `--absent`. Acceptance ends the debit reservation. A late or combined payout never triggers another withdrawal.

**Interrupted liquidation calls** carry an intent UUID in the `liquidation-call-unanswered` alert. Use that ID to inspect the request. The `liquidator reconcile` command needs a liquidation row, which may not exist yet.

The worker checks the signed wallet request and searches the debt ledger for the offer transfer. It checks up to eight independent groups concurrently and waits ten seconds between passes. Offers with the same debt pool and amount compete for the same transfer. A slow or incomplete search keeps ambiguous matches open.

For a signed wallet request whose certified status is unknown or done after expiry, the bot checks Lending events and the synced debt ledger. It releases the claim only if both histories cover the request and neither shows a possible repayment. A missing recent transfer alone leaves the claim open. Review unresolved entries older than seven days manually.

---

## Identity Management

All operational (liquidator, trader, Resupply, recovery subaccount, per-liquidation ICPSwap children) and bridge (EVM, ICP, BTC, Solana) keys are deterministically derived from `MNEMONIC_FILE` (see `connectors/src/crypto/derivation.rs`).

Main, Trader and Resupply use the ICP derivation helper with paths `m/44'/60'/0'/0/0`, `m/44'/60'/0'/0/1` and `m/44'/60'/0'/0/2` respectively. Main remains the Lending caller. Only automatic refills spend Resupply. If your exchange restricts withdrawal destinations, allow the Resupply address for the assets you use before enabling supply funding.

```bash
# Generate a new BIP39 mnemonic
liquidator account new

# Display derived principals, addresses, and statuses
liquidator account show
```

---

## CLI Commands

Run `liquidator --help` (or `liquidator <subcommand> --help`) for the full list of commands and flags, including diagnostic tools (`mexc-order-check`, `mexc-withdraw-check`, `bridge-sol-*`).

### Run the Liquidation Daemon

```bash
liquidator run
liquidator run --sock-path /run/liquidator/ctl.sock
liquidator run --log-file              # writes to <temp>/liquidator/liquidator.log
liquidator run --log-file ./bot.log    # custom log path (--no-log-file disables)
```

Default control socket: `/run/liquidator/ctl.sock` on Linux, `<temp>/liquidator/ctl.sock` elsewhere. For non-systemd Linux runs without a writable `/run/liquidator`, pass `--sock-path /tmp/liquidator/ctl.sock`.

### Quote a Liquidation

Use the dev Lending canister with a borrower and pool IDs from the dev market. `--repayment-native` is the maximum offer in the debt ledger's smallest unit. Pass the bot's ICP principal with `--caller`, or let the command derive that principal locally from `MNEMONIC_FILE`.

```bash
IC_URL=https://icp0.io LENDING_CANISTER=nja4y-2yaaa-aaaae-qddxa-cai \
LIQUIDATION_PREFERENCE=supply,wallet liquidator liquidation-dry-run \
  --caller <bot-icp-principal> --borrower <borrower-profile> \
  --debt-pool <debt-pool> --collateral-pool <collateral-pool> \
  --repayment-native 1000000
```

The command uses read-only canister calls and opens `DB_PATH` read-only if it exists. It reports the funding selection, caller and profile, payout mode, native amounts, and supply authorization lifetime. Quotes use the current on-chain price and position views. The daemon checks the reservation again before it submits.

Supply quotes budget the transfer and sweep fees. Each liquidation reports its own profit before refill expenses. The worker appends separate `ResupplyFee` entries to `executions.csv` using `resupply:<operation-id>:transfer` and `resupply:<operation-id>:sweep`. A confirmed transfer incurs the first fee. A detected sweep, confirmed deposit or confirmed pool refund accounts for the second. The TUI sums realized profit including those expenses per asset and excludes fee rows from trade counts. A transfer into Resupply alone does not count as profit.

### Reconcile a missing wallet offer

Stop the daemon and check the full call window in Lending for the borrower and debt pool. Check the synced Main ledger through its latest block for the offer debit. If either history is incomplete or a match is possible, keep the intent open.

Record both evidence references only after verifying that the call cannot execute and no debit landed. The command records your verification in the existing journal. It refuses intents updated within 15 minutes, supply-funded intents and saved acceptances.

```bash
liquidator wallet-intent-absent <intent-id> --db-path <journal> \
  --lending-evidence "<checked event range>" --ledger-evidence "<checked block range>"
```

### Attachable TUI

```bash
liquidator tui
liquidator tui --sock-path /run/liquidator/ctl.sock --unit-name liquidator.service --log-file /path/to/log
```

On Linux without `--log-file`, the TUI tails `journalctl -u <unit-name>` and falls back to `<temp>/liquidator/liquidator.log` if the unit is inactive.

**Key bindings:** `r` pause/resume · `b` refresh balances · `p` refresh profits · `w` withdraw · `d` deposit info · `tab` switch views · `q` quit.

### Balances & Withdrawals

```bash
# Show main, trader, and recovery balances
liquidator balance

# Interactive withdrawal wizard
liquidator withdraw

# Non-interactive withdrawal
liquidator withdraw \
  --source <main|trader|recovery|bridge> \
  --destination <main|resupply|trader|recovery|bridge|ACCOUNT> \
  --asset <ASSET_SYMBOL|all> \
  --amount <DECIMAL|all>
```

---

## Operations Runbook

For a timed-out supply submission, reconcile the original ingress request ID. Keep the reservation until a certified reply establishes acceptance or a pre-debit refusal. Once accepted, track the liquidation ID with `get_supply_funded_liquidation` or `get_liquidation`. Pending or failed collateral delivery leaves the repayment and share burn in effect. The saved funding metadata provides the exact burn.

Supply-funded liquidations and manual withdrawals use the live position less held collateral and pending debits. An outside deposit or withdrawal changes the next quote. A pending debit stays reserved until its outcome is known, even if the balance has already fallen. The bot checks the journal again before sending and skips a stale read if a debit settled in the meantime.

When Lending confirms a share payout, the bot reserves up to one share per native base unit in the receipt. For example, a position of 130 shares with a receipt for 30 leaves 100 available. If the matching `LiquidationSharesCredited` event reports 25 shares, the reservation drops to 25 and 105 become available. The watcher waits for that event before withdrawing collateral. It saves the signed withdrawal and its share claim together, then checks the saved row before writing a recovery result. Shares worth at most ten transfer fees stay supplied when there is no open withdrawal. Closing the holding releases the remaining shares for the next position read.

A manual withdrawal of `all` uses only free shares. The journal saves the signed request before submission. `Accepted` means Lending confirmed the share debit and assigned an outflow ID. Check Main for actual delivery. Submitting the unchanged TUI form again reuses its request ID. Reopen the form to make a new withdrawal.

For an unknown manual debit use `liquidator supply-reconcile <id> landed <outflow_id>` after verifying the Lending outflow. Use `absent` only if the request has expired and you have established that it never ran. For a deposit, `landed` still takes a funding ledger block.

Main funding starts with a fresh ledger balance. The bot subtracts pending wallet repayments, Main sends, manual deposits from Main and their fees. For example, a balance of 70 with a pending 30 leaves 40 available until the outcome is confirmed. A top-up is available on the next fresh read. The existing `liquidation_intents` journal also records Main sends and approval fees under separate statuses so the liquidation worker skips them.

Wallet-funded liquidations return debt tokens to Main. Supply-funded liquidations return debt tokens to Resupply. For same-asset share collateral, the wallet-funded path withdraws to Main. The supply-funded path verifies the share credit and releases it for reuse in the funding position without withdrawing or paying transfer fees. Same-asset token payouts still go to the corresponding wallet. Cross-asset collateral goes to Trader for a swap.

The worker records each accepted slice and its destination. It budgets one fee for a direct ICP payout and two for a payout via a pool subaccount. Combined sweeps can leave extra funds in the receiving wallet. For subaccount payouts, the worker calls `check_subaccount` after 1, 5, 15 and 30 minutes until the first success. A successful check stops retries without confirming delivery.

For share collateral without a swap, the profit estimate uses the retained value or accepted amounts less budgeted fees, actual debt repaid and applicable funding costs. The CSV records `Estimated` with the estimate in `expected_profit` and an empty `realized_profit`. The TUI shows estimates separately and excludes them from realized profit and its comparison with expected profit. Spending still requires a fresh balance or position read.

Token payouts and accepted share withdrawals use one swap queue for both funding sources. Trader can spend its fresh ledger balance less outstanding debits for committed routes, recovery transfers and manual deposits. A pending payout or a quote in progress leaves the balance available. For example, with 20 ICP available, a swap waiting for 30 ICP leaves a 10 ICP swap free to proceed.

The finalizer requests quotes sequentially. Once a route is ready, it reads Trader’s balance again and checks the journal in the same transaction that saves the route and commits the debit. If the balance falls short, the worker discards the quote and leaves the swap queued without charging a retry. The venue can move funds only after the transaction succeeds.

An intermediate ICPSwap payment belongs to the committed route once the worker records the credit. Before the next hop, the worker checks that Trader can cover that debit alongside any competing deposits.

If a transfer to Recovery fails, the worker alerts the operator and parks the row. A confirmed rejection frees the funds. A lost reply or interrupted submission keeps the amount and fee reserved. The worker never resends that transfer automatically. Manual sends from Trader require an idle wallet. The CLI and TUI refuse both exact amounts and `all` while any swap, Trader deposit or earlier Trader send is pending, even on another ledger. Trader is an ICP account. Choose Main for EVM and Solana sends.

Each cycle checks the first 100 rows and rotates through additional pages of queued and retryable work. Within that window, each ledger offers its largest affordable swap first, breaking ties by age. Already committed venue legs can resume independently of the current balance. After 30 minutes of insufficient funds the worker parks that swap and alerts the operator.

For pool subaccounts the recovery worker calls `check_subaccount` one minute after acceptance. It retries errors at 5, 15 and 30 minutes from acceptance, even after the swap finishes. The first success ends those checks. An empty subaccount can return success before funding, so the response never confirms delivery or clears a shortfall.

Every supported token in Resupply is intended for automatic deposit. The worker reads Main's existing Lending profile and the registered pools, then reads each eligible ledger balance and subtracts pending Resupply transfers. It skips frozen or full pools and amounts too small to pay both fees and mint shares. It reads the current ledger fee before sizing each new refill. Near the cap it leaves 1% of available room for interest and checks eligibility again before each send, including retries.

When several pools share a ledger, set `RESUPPLY_POOLS=<ledger-principal>=<pool-principal>` with comma-separated pairs. Without a choice, the worker skips that ledger even if only one of its pools is unfrozen. The configured pool must be registered for that ledger. A single registered pool is selected automatically unless a different one is configured. The worker respects `LIQUIDATION_FUNDING_PROFILE` and leaves other ledgers independent.

The journal stores the exact transfer before sending. After an hour the worker discards a refill only if it never attempted the transfer. Recovery keeps the original transfer identity and reservation for uncertain sends. If the pool becomes ineligible, the worker checks the original receipt without resending. After a confirmed send, a Lending confirmation or rejection matching the pool, profile and sweep releases the pool, even when the refill is already awaiting review. A refund or late payout becomes available only once the tokens reach Resupply. If a refund is held by the pool, it must first be released to Resupply. A delayed refill leaves Main available for liquidations.

To set aside tokens for automatic supply, choose Resupply in the TUI or use `liquidator withdraw --source main --destination resupply --asset ICP --amount 1`. The named destination checks for an existing profile and a unique registered pool, including frozen pools. This extra transfer costs one ledger fee. A direct pool deposit remains available. Resupply is an ICP destination only and cannot be selected as a manual withdrawal source.

Use `liquidator account show` to check the addresses, and `liquidator balance` or the TUI Balances view to check both balances. A saved refill with a different recipient requires review. The worker never switches its source wallet.

The SDK needs current Candid bindings and the canonical wallet-signing message with the current nonce for wallet-signed supply requests. This daemon submits supply requests with its ICP caller identity.

In standalone mode the TUI checks for pending Main or Trader sends every 30 seconds, even when no supply operation is active. Recovering a wallet send alone leaves automatic refills idle.

A pending Main or Trader withdrawal keeps its original transfer and pre-send balance in the intent journal. The worker retries the same transfer for up to one hour, then checks the ledger for the exact payment. After 24 hours plus two minutes, an unchanged balance can also rule out a debit if the index is current, there were no intervening transfers and the journal stayed stable during the read. If proof is incomplete, use the operation ID and ledger in the worker log to reconcile the send. Swaps can use the verified remainder of Trader funds. A second manual Trader send waits until the first is settled.

1. Verify account wiring and balances:
   ```bash
   liquidator account show
   liquidator balance
   ```
2. Start the daemon (or systemd service):
   ```bash
   ENABLED_SWAP_VENUES=icpswap,mexc liquidator run
   ```
3. Configure `WATCHDOG_WEBHOOK` / `SLACK_WEBHOOK_URL` and monitor `EXPORT_PATH` and `DB_PATH`.
4. Handle `OperatorRequired` alerts: use `liquidator reconcile <liq_id>` for parked WAL rows, check automatic recovery / on-chain ledgers for `liquidation-call-unanswered` intent alerts, and sweep funds with `liquidator withdraw`.

---

## Developer Setup

```bash
git clone https://github.com/Liquidium-Inc/liquidium-pipeline.git
cd liquidium-pipeline
cargo build --release
cargo test --workspace --locked
```

### Liquidation stress tests

The [cross-chain replay](scripts/cross_chain/README.md) runs saved normal, burst
and disrupted market scenarios through the signed executor. It includes optional
2,000- and 10,000-request runs with deterministic simulated failures.

Run the local suite with a temporary SQLite journal and simulated Lending and ledger calls.
It exercises wallet and supply funding with both token and share payouts. It uses a test
signer, a fixed lending index and synthetic balances. No live funds or swap venues are involved.

```bash
cargo test --locked -p liquidium-pipeline --lib liquidation_stress
```

The default suite includes 200 mixed requests, simultaneous claims on the last available
funds, duplicate borrowers, circular share credits, manual transfers, delayed payouts and
recovery after cancellation. A separate strategy case plans and executes all four routes.

CI runs the default suite on pull requests targeting `main` and on pushes to `main`.
Only pull requests targeting `main` run the parallel job that checks a backlog of 2,000
deferred holdings and runs 2,000 mixed requests with seed 117, 500 per route.
The 10,000-request test is available to run locally on demand.
The 100,000-request soak runs only on demand. In GitHub Actions, select **Liquidation soak**
and choose **Run workflow**. To replay a previous run, enter the seed from its log.

Run the larger workloads individually. Set `LIQ_STRESS_SEED` to replay the same requests,
reply order and simulated failures. The local default is 117.

```bash
RUST_LOG=liquidium_pipeline=error LIQ_STRESS_SEED=117 cargo test --locked -p liquidium-pipeline --lib liquidation_stress::volume::stress_2k -- --ignored --nocapture
RUST_LOG=liquidium_pipeline=error LIQ_STRESS_SEED=117 cargo test --locked -p liquidium-pipeline --lib liquidation_stress::volume::stress_10k -- --ignored --nocapture
RUST_LOG=liquidium_pipeline=error cargo test --locked --release -p liquidium-pipeline --lib liquidation_stress::volume::soak_100k -- --ignored --nocapture
cargo test --locked -p liquidium-pipeline --lib liquidation_stress::workers::two_thousand -- --ignored
```

The 2,000- and 10,000-request tests hold 100 signed calls in flight per batch.
The 100,000-request soak holds 250. Each pair of batches starts with a fresh journal. The second batch borrows
against pools that received collateral in the first. After each batch the test reopens the
journal, recovers lost replies and compares spendable balances with an independent tally.
The report includes repayment totals, refusals, recoveries and local batch timings.
The watcher test puts a ready withdrawal behind 2,000 deferred holdings in one journal.

### Logging & Plain-Logs Build

Use `RUST_LOG=debug` for verbose output. For Grafana/Loki stacks (no ASCII tables, spinners, or banners), build with `--features plain-logs`:

```bash
cargo build --release -p liquidium-pipeline --features plain-logs
RUST_LOG=info ./target/release/liquidator run
```

In `plain-logs` builds, interactive `withdraw` prompts are disabled; pass flags explicitly.

### Linux Daemon + systemd

Install or update `/etc/systemd/system/liquidator.service` (see [`dev/liquidator.service`](dev/liquidator.service)):

```bash
./dev/install-daemon.sh
```

- Requires sudo/root to write `/etc/systemd/system/liquidator.service`, create the `liquidator` user/group if missing, reload systemd, and enable/restart the unit.
- Uses `--bin-path` if given, otherwise resolves `command -v liquidator` (systemd does not expand `~`). Does not copy binaries into `/usr/local/bin`.
- Tail daemon logs with `journalctl -u liquidator.service -f -o short` or attach with `liquidator tui`.

---

## Kraken Venue

Kraken is opt-in (`kraken` in `ENABLED_SWAP_VENUES`). Before enabling it:

1. Create an API key with balance/funding reads, order create/query, and withdrawal access only, restricted by an IP allowlist.
2. Save and verify every withdrawal address in Kraken: the bridge source wallet on each return chain (EVM, Solana) and the final ICP account for direct ICP withdrawals. The bot never adds or modifies addresses. For Solana deposits, create a permanent deposit address in Kraken first.
3. Set `CEX_KRAKEN_API_KEY`, `CEX_KRAKEN_API_SECRET`, and a non-empty `CEX_KRAKEN_AVAILABLE_PAIRS` (empty list stops startup).

Operational notes:
- Checked 2026-11-11: ICP, USDC, and ETH deposit and withdraw; Kraken offers no USDT deposit method, so `ckUSDT` cannot deposit to Kraken (USDT can still withdraw).
- ICP deposits requiring a memo are refused at quote time.
- Kraken does not support caller-supplied withdrawal IDs, so a withdrawal with a lost reply parks as `OperatorRequired`: verify Kraken's withdrawal history before releasing.

## Rift Venue

[Rift](https://www.rift.trade) is an accountless cross-chain swap fallback for `ckUSDC`, `ckUSDT`, `ckETH`, and `ckBTC` (no ICP) when MEXC's book is thin. Enable by adding `rift` to `ENABLED_SWAP_VENUES` (planner order: MEXC, Rift, Kraken).

Operational notes:
- `RIFT_API_URL` must use `https` (plain `http` is accepted for loopback only). Optional `RIFT_API_KEY` raises the default 1 req/s rate limit.
- `RIFT_MAX_ORDER_USD` (default `25000`) bounds single-order exposure. `RIFT_VENUE_BLOCKLIST=rift_otc` is shipped by default because OTC Bitcoin settlement took ~120 min vs. ~16 min for `near_intents` (measured 2026-11-10).
- Rift orders execute at market price when the bridged deposit arrives (no on-chain minimum output); `CEX_DELAY_BUFFER_BPS` budgets price-move risk, and deliveries below the floor log a warning.
- Bridge EVM wallet must hold ETH for return-leg gas; quotes are refused at preview if gas is short. Underfunded, frozen, expired, or refunded orders park as `OperatorRequired`.

## Native Simulator

The [`liquidium-cross-chain-local`](https://github.com/Liquidium-Inc/liquidium-cross-chain-local) workbench builds this binary with `--features simulator,plain-logs` and supervises `liquidator run` against local PocketIC. Use the workbench's enable/pause/resume/stop commands instead of installing a separate service.

Simulator builds differ from default builds:
- Require loopback `IC_URL` (`http://127.0.0.1:<port>`) and trust the PocketIC root key in `SIM_IC_ROOT_KEY`.
- Ignore `.env` files (workbench supplies all env vars) and write public principals/addresses to `SIM_IDENTITY_FILE` on `account show`.
- Discover venues via `SIM_ICPSWAP_FACTORY`, `SIM_MEXC_URL`, `SIM_MEXC_BRIDGE`, and `SIM_BRIDGE_USDC_ADDRESS` instead of `ENABLED_SWAP_VENUES`. With no venue enabled, settled rows park as `OperatorRequired` holding collateral in the trader account.

Default builds ignore all `SIM_*` variables.

---

## Security

- Treat `MNEMONIC_FILE`, `CEX_*_API_KEY`, `CEX_*_API_SECRET`, `RIFT_API_KEY`, and `BRIDGE_IC_PROXY_CANISTER` as secrets; never commit them.
- Restrict CEX API keys to minimum permissions with IP allowlists and rotate periodically.
- Keep mnemonic backups offline and run production bots under a dedicated unprivileged user.

## Troubleshooting

- `LENDING_CANISTER not configured` / `EVM_RPC_URL not configured`: verify `.env` or `~/.liquidium-pipeline/config.env`.
- `Invalid source account` during `withdraw`: use `main|trader|recovery|bridge` aliases or a valid account/principal string.
- MEXC or Kraken init failure: verify `CEX_*_API_KEY`/`SECRET` (and non-empty `CEX_KRAKEN_AVAILABLE_PAIRS` for Kraken), or remove the venue from `ENABLED_SWAP_VENUES`.
- Kraken quotes always unavailable: check logs for the refusal reason (pair allowlist, deposit method, or unverified withdrawal address).
- Noisy logs in containers: build with `--features plain-logs`; for deeper diagnostics run with `RUST_LOG=debug`.
- Socket permission error under systemd: verify `RuntimeDirectory=liquidator` and `RuntimeDirectoryMode=0770`, then run `systemctl daemon-reload` and restart `liquidator.service`.
- `liquidator run` exits saying the systemd unit is already active: intentional duplicate-daemon guard; stop the unit or attach with `liquidator tui`.

---

## License

GPL-3.0 (see [`LICENSE`](LICENSE)).
