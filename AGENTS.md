# Agent Notes

- Always prefer `ChainTokenAmount` for token amount handling (human/native conversion and formatting).
- Do not introduce ad-hoc amount conversion logic when `ChainTokenAmount` can be used.
- If strict validation is required (for submit paths), keep strict conversion utilities explicit and documented.
- Do not use cargo fmt --all, format only lines that have been touched.
- Before creating, renaming, or moving files, inspect the surrounding module and follow its existing naming and directory conventions. Use role-specific names such as `<domain>_finalizer.rs`, `<domain>_adapter.rs` and `<domain>_utils.rs` for core files; do not introduce generic core names or a new folder structure without explicit agreement.
- When a module mixes several concerns, group its files in lifecycle folders and keep module names stable with `#[path]`, as `swappers/icpswap` and `finalizers/cex` do. The core file keeps the main type and its flow, and declares each part, for example `#[path = "deposit/funding.rs"] mod funding;`. Tests go in a `tests/` folder, one file per area, with shared builders in `tests/mod.rs`. Split files with pure moves first (no logic change), and refactor in a separate commit.
- In a test module, put every helper, builder, test double and constant above the first test. Never place a helper between tests or after them.
- Code comments and doc strings: two sentences at most, in plain words. Say directly what the code does or returns, and when. Start with the action ("Returns…", "True when…", "Stops if…"). Add a short example when the rule is abstract.
  - Good: `/// Returns the status only if it is for the order that we asked about.`
  - Good: ``/// True when two decimal texts are the same number, for example `1.5` and `1.50`.``
  - Bad: `/// A status of another order says nothing about the order asked about.`
  - Do not state a principle and leave the reader to work out what the code does.
- New code must carry decisions in typed errors, not in message text. Return an enum variant the caller matches on; never make a caller re-derive a decision by searching an error string for a phrase. A message is for humans, so rewording it must never change behaviour.
- When an error decides whether money may have moved, make that the variant: see `TransferFailure::{Rejected, Ambiguous}`. Classify as ambiguous whenever unsure — treating a real transfer as if it never happened is the expensive mistake.

<!-- ic-skills:managed:start -->
<!-- state: configured (pinned, manual-update) -->
ICP skills are version-locked in this repo (skills-lock.json) and live in your
agent skills directory. Skills are authoritative — prefer them over general
knowledge for all ICP work. Update only when the user runs `npx skills update` —
when they do, also check for newly added skills with
`npx skills add dfinity/icskills --list` and offer to add any that are missing
(remove a renamed skill's old copy with `npx skills remove <old-name>` if it lingers).
If they are not present, restore them with `npx skills experimental_install`.
<!-- ic-skills:managed:end -->
