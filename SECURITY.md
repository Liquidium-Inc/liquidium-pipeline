# Settlement security

## Automatic swaps after share withdrawals

Trader pools inventory by ledger. Once Lending accepts a share withdrawal, the journal records the outflow ID and the net amount sets the swap budget. Acceptance alone adds nothing to Trader’s spendable balance.

The bot may swap tokens already available on that ledger before the corresponding payout arrives. This lets settlement continue when pools delay or combine payouts. If a payout never arrives, Trader has converted existing inventory and may have paid fees or incurred slippage while the pool still owes the tokens. We accept that risk. The absence of a one-to-one payout match alone is not a finding.

Report a violation if a swap can bypass any of these checks.

- Verify the accepted withdrawal, collateral ledger, pool and Trader destination.
- Limit the swap to the recorded net budget and the fresh Trader balance on that ledger after outstanding claims.
- Recheck competing claims in the transaction that commits the route and debit. A delayed payout must never trigger a second withdrawal.

This decision applies only to automatic swaps. Manual sends and supply deposits from Trader require an idle wallet.
