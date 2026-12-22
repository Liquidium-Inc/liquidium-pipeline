# Agent Notes

- Verify changes with `cargo check --workspace --locked`, `cargo test --workspace --locked`, and `python3 scripts/check_repo_policy.py`.
- Do not use `cargo fmt --all`; format only lines you touched.
- Prefer `ChainTokenAmount` for token conversions and formatting (enforced in CI for new ad-hoc `10.pow` scaling); keep strict submit-path conversion and validation utilities explicit and documented.
- Carry control-flow decisions in typed error enums, not message text (enforced in CI against new error-string matching); rewording a message must never change behaviour.
- When an error decides whether money may have moved, encode that in the variant—see `TransferFailure::{Rejected, Ambiguous}`—and classify as `Ambiguous` whenever unsure.
- Before creating, renaming, or moving files, match the surrounding module's conventions: group multi-concern modules in lifecycle folders declared with `#[path]` in the core file (as `swappers/icpswap` and `finalizers/cex` do), place tests in `tests/` with shared builders in `tests/mod.rs`, put test helpers above the first test (enforced in CI), and land pure file moves in a separate commit before refactors.
- Comments and docstrings: two sentences at most in plain words, starting with the action ("Returns…", "True when…", "Stops if…"); add a short example when abstract, and state what the code does rather than a principle.

## Reviewing Trader swaps

Treat free Trader tokens on the same ledger as interchangeable for automatic swaps after Lending accepts a share withdrawal. Check the [settlement policy](SECURITY.md#automatic-swaps-after-share-withdrawals) for the accepted timing risk and the safeguards that still require review.
