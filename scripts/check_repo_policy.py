#!/usr/bin/env python3
"""Enforces repo-level engineering and doc invariants in CI."""

from __future__ import annotations

import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUST_CRATES = ("core", "connectors", "pipeline", "commons")

# Frozen counts for pre-existing post-test helpers so no new ones can land.
LEGACY_TEST_HELPER_LIMITS: dict[str, int] = {
    "commons/src/env.rs": 1,
    "connectors/src/backend/bridge_backend/ckbtc_bridge_tests.rs": 14,
    "connectors/src/backend/bridge_backend/mint_events.rs": 6,
    "connectors/src/backend/bridge_backend/solana_bridge.rs": 2,
    "connectors/src/pipeline_agent.rs": 1,
    "pipeline/src/control_plane.rs": 4,
    "pipeline/src/finalizers/cex/multi_venue_adapter_tests.rs": 7,
    "pipeline/src/finalizers/cex/tests/bridged_deposit.rs": 1,
    "pipeline/src/finalizers/cex/tests/cksol_return.rs": 1,
    "pipeline/src/finalizers/cex/tests/planning.rs": 1,
    "pipeline/src/finalizers/cex/tests/price_limited_orders.rs": 1,
    "pipeline/src/finalizers/cex/tests/route_costs.rs": 1,
    "pipeline/src/finalizers/cex/tests/routing.rs": 3,
    "pipeline/src/finalizers/cex/tests/uncertain_side_effects.rs": 2,
    "pipeline/src/finalizers/icpswap/tests.rs": 3,
    "pipeline/src/finalizers/multi_venue/tests/icpswap_first_planner.rs": 9,
    "pipeline/src/finalizers/multi_venue/tests/multi_venue_finalizer.rs": 2,
    "pipeline/src/finalizers/profit_calculator.rs": 1,
    "pipeline/src/finalizers/rift/tests/bridge_out.rs": 1,
    "pipeline/src/finalizers/rift/tests/flow.rs": 2,
    "pipeline/src/finalizers/rift/tests/mod.rs": 12,
    "pipeline/src/liquidation/share_position_adapter.rs": 1,
    "pipeline/src/persistance/finalizer_meta_v2/tests.rs": 4,
    "pipeline/src/persistance/sqlite/store.rs": 3,
    "pipeline/src/stages/finalize.rs": 1,
    "pipeline/src/stages/simple_strategy.rs": 3,
    "pipeline/src/swappers/icpswap/planning/venue_policy.rs": 1,
    "pipeline/src/swappers/icpswap/tests/manual.rs": 11,
    "pipeline/src/swappers/icpswap/tests/protocol.rs": 5,
    "pipeline/src/swappers/mexc/adapter/tests.rs": 5,
    "pipeline/src/swappers/model.rs": 3,
    "pipeline/src/tui/app.rs": 1,
    "pipeline/src/tui/input.rs": 2,
}

# Modules authorized to perform low-level decimal/RAY scaling directly.
POW10_ALLOWED_FILES = {
    "core/src/tokens/chain_token_amount.rs",
    "core/src/tokens/exact_amount.rs",
    "core/src/ray_math.rs",
    "connectors/src/backend/amount_utils.rs",
}

# Frozen counts for pre-existing production pow10 scaling outside token/math modules.
LEGACY_POW10_LIMITS: dict[str, int] = {
    "core/src/tokens/icrc/icrc_token_amount.rs": 3,
    "pipeline/src/commands/funds.rs": 3,
    "pipeline/src/commands/withdraw.rs": 3,
    "pipeline/src/constants.rs": 1,
    "pipeline/src/finalizers/liquidation_outcome.rs": 4,
    "pipeline/src/finalizers/multi_venue/planning/icpswap_first_planner/quotes/quote_checks.rs": 1,
    "pipeline/src/liquidation/collateral_service.rs": 2,
    "pipeline/src/liquidation/liquidation_math.rs": 1,
    "pipeline/src/stages/simple_strategy.rs": 3,
    "pipeline/src/tui/format.rs": 4,
    "pipeline/src/tui/views/executions.rs": 1,
    "pipeline/src/watchdog/balance_monitor.rs": 3,
}

# External wire-error parsers + one frozen legacy caller allowed to inspect error text.
LEGACY_ERR_STRING_LIMITS: dict[str, int] = {
    "connectors/src/backend/evm_backend.rs": 1,
    "pipeline/src/executors/basic/basic_executor.rs": 3,
    "pipeline/src/swappers/icpswap/protocol/client.rs": 2,
    "pipeline/src/swappers/mexc/adapter/errors.rs": 4,
}

ITEM_RE = re.compile(
    r"^(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?(?:unsafe\s+)?"
    r"(fn|struct|enum|const|static|type)\s+([A-Za-z_][A-Za-z0-9_]*)"
)
POW10_RE = re.compile(r"\b10(?:_?(?:u128|u64|u32|i32|f64)|\.0(?:_?f64)?)?\.pow[if]?\(")
ERR_STRING_RE = re.compile(
    r"\b(?:err|error|msg|message)(?:\s*\.\s*(?:to_string|to_(?:ascii_)?lowercase)\(\))*\s*\.\s*(?:contains|starts_with)\("
)


def strip_rust_comments_and_strings(lines: list[str]) -> list[str]:
    """Removes Rust comments, char literals, and string bodies while preserving line count."""
    stripped: list[str] = []
    block_depth = 0
    in_str = False
    raw_hashes: int | None = None

    for line in lines:
        out: list[str] = []
        i = 0
        n = len(line)
        while i < n:
            if block_depth > 0:
                if line[i : i + 2] == "/*":
                    block_depth += 1
                    i += 2
                elif line[i : i + 2] == "*/":
                    block_depth -= 1
                    i += 2
                else:
                    i += 1
                continue

            if raw_hashes is not None:
                if line[i] == '"' and line[i + 1 : i + 1 + raw_hashes] == "#" * raw_hashes:
                    i += 1 + raw_hashes
                    raw_hashes = None
                else:
                    i += 1
                continue

            if in_str:
                if line[i] == "\\" and i + 1 < n:
                    i += 2
                    continue
                if line[i] == '"':
                    in_str = False
                i += 1
                continue

            if line[i : i + 2] == "//":
                break
            if line[i : i + 2] == "/*":
                block_depth = 1
                i += 2
                continue
            if line[i] == "r" and (i == 0 or not (line[i - 1].isalnum() or line[i - 1] == "_")):
                j = i + 1
                while j < n and line[j] == "#":
                    j += 1
                if j < n and line[j] == '"':
                    raw_hashes = j - (i + 1)
                    i = j + 1
                    continue
            if line[i] == '"':
                in_str = True
                i += 1
                continue
            if line[i] == "'":
                # Skip simple char literals like '{' or '\n' without eating lifetimes like 'a.
                if i + 2 < n and line[i + 1] != "\\" and line[i + 2] == "'":
                    i += 3
                    continue
                if i + 3 < n and line[i + 1] == "\\" and line[i + 3] == "'":
                    i += 4
                    continue

            out.append(line[i])
            i += 1
        stripped.append("".join(out))
    return stripped


def iter_rust_files(root: Path = ROOT) -> list[tuple[str, list[str]]]:
    """Returns sorted (repo-relative path, lines) pairs for all workspace Rust files."""
    files: list[tuple[str, list[str]]] = []
    for crate in RUST_CRATES:
        src_dir = root / crate / "src"
        if not src_dir.exists():
            continue
        for dirpath, _, filenames in os.walk(src_dir):
            for name in sorted(filenames):
                if not name.endswith(".rs"):
                    continue
                path = Path(dirpath) / name
                rel = path.relative_to(root).as_posix()
                files.append((rel, path.read_text(encoding="utf-8").splitlines()))
    files.sort(key=lambda item: item[0])
    return files


def is_test_file(rel: str) -> bool:
    """True when the path is a dedicated test file."""
    return "/tests/" in rel or rel.endswith("_tests.rs") or rel.endswith("/tests.rs")


def find_cfg_test_spans(code_lines: list[str]) -> list[tuple[int, int, bool]]:
    """Returns (start_idx, end_idx, is_block) spans of #[cfg(test)] items."""
    spans: list[tuple[int, int, bool]] = []
    i = 0
    n = len(code_lines)
    while i < n:
        if re.match(r"^\s*#\[cfg\(test\)\]", code_lines[i]):
            j = i + 1
            while j < n and "{" not in code_lines[j] and ";" not in code_lines[j]:
                j += 1
            if j < n and "{" in code_lines[j]:
                depth = 0
                k = j
                while k < n:
                    depth += code_lines[k].count("{") - code_lines[k].count("}")
                    if depth == 0:
                        spans.append((j + 1, k, True))
                        break
                    k += 1
                i = k + 1
                continue
            spans.append((i, min(j + 1, n), False))
            i = j + 1
            continue
        i += 1
    return spans


def find_post_test_helpers(rel: str, lines: list[str]) -> list[tuple[int, str]]:
    """Returns (1-based line_no, item) pairs for helpers placed after the first test."""
    code_lines = strip_rust_comments_and_strings(lines)
    regions: list[tuple[int, int, int]] = []
    if is_test_file(rel):
        regions.append((0, len(code_lines), 0))
    else:
        for start, end, is_block in find_cfg_test_spans(code_lines):
            if is_block:
                regions.append((start, end, 1))

    hits: list[tuple[int, str]] = []
    for start, end, target_depth in regions:
        depth = target_depth
        first_test_seen = False
        pending_test_attr = False
        in_attr = False
        for idx in range(start, end):
            code = code_lines[idx]
            s = code.strip()
            if depth == target_depth:
                if in_attr:
                    if "test" in s:
                        pending_test_attr = True
                    if "]" in s:
                        in_attr = False
                elif s.startswith("#["):
                    if "test" in s:
                        pending_test_attr = True
                    if "]" not in s:
                        in_attr = True
                elif s:
                    m = ITEM_RE.match(s)
                    if m:
                        if pending_test_attr:
                            first_test_seen = True
                        elif first_test_seen:
                            hits.append((idx + 1, f"{m.group(1)} {m.group(2)}"))
                        pending_test_attr = False
                    elif not s.startswith(("use ", "mod ")):
                        pending_test_attr = False
            depth += code.count("{") - code.count("}")
    return hits


def check_test_helper_order(
    rust_files: list[tuple[str, list[str]]],
    limits: dict[str, int] = LEGACY_TEST_HELPER_LIMITS,
) -> list[str]:
    """Fails when a test module adds helpers/constants after its first #[test]."""
    errors: list[str] = []
    for rel, lines in rust_files:
        hits = find_post_test_helpers(rel, lines)
        limit = limits.get(rel, 0)
        if len(hits) > limit:
            sample = ", ".join(f"L{ln}:{name}" for ln, name in hits[:5])
            errors.append(
                f"[test-helper-order] {rel}: found {len(hits)} item(s) after first #[test] "
                f"(allowed legacy max {limit}): {sample}. Move helpers above the first test."
            )
    return errors


def prod_code_lines(rel: str, lines: list[str]) -> list[tuple[int, str]]:
    """Returns (1-based line_no, stripped_code) for non-test production lines."""
    if is_test_file(rel):
        return []
    code_lines = strip_rust_comments_and_strings(lines)
    excluded = [False] * len(code_lines)
    for start, end, is_block in find_cfg_test_spans(code_lines):
        lo = max(0, start - (1 if is_block else 0))
        hi = min(len(code_lines), end + (1 if is_block else 0))
        for idx in range(lo, hi):
            excluded[idx] = True
    return [(i + 1, code) for i, code in enumerate(code_lines) if not excluded[i]]


def check_prod_patterns(
    rust_files: list[tuple[str, list[str]]],
    pow10_limits: dict[str, int] = LEGACY_POW10_LIMITS,
    err_limits: dict[str, int] = LEGACY_ERR_STRING_LIMITS,
) -> list[str]:
    """Fails on new ad-hoc pow10 amount scaling or error-string matching in production code."""
    errors: list[str] = []
    for rel, lines in rust_files:
        plines = prod_code_lines(rel, lines)
        if not plines:
            continue

        if rel not in POW10_ALLOWED_FILES:
            pow_hits = [ln for ln, code in plines if POW10_RE.search(code)]
            limit = pow10_limits.get(rel, 0)
            if len(pow_hits) > limit:
                sample = ", ".join(f"L{ln}" for ln in pow_hits[:5])
                errors.append(
                    f"[use-chain-token-amount] {rel}: found {len(pow_hits)} ad-hoc 10.pow() call(s) "
                    f"(allowed legacy max {limit}) at {sample}. Use ChainTokenAmount instead."
                )

        err_hits = [ln for ln, code in plines if ERR_STRING_RE.search(code)]
        err_limit = err_limits.get(rel, 0)
        if len(err_hits) > err_limit:
            sample = ", ".join(f"L{ln}" for ln in err_hits[:5])
            errors.append(
                f"[typed-errors] {rel}: found {len(err_hits)} error-string match(es) "
                f"(allowed legacy max {err_limit}) at {sample}. Carry decisions in typed error enums."
            )
    return errors


def check_config_env_keys(root: Path = ROOT) -> list[str]:
    """Fails when an active key in config.env has no reference in code or runtime scripts."""
    config_path = root / "config.env"
    if not config_path.exists():
        return []

    active_keys: list[tuple[int, str]] = []
    for idx, line in enumerate(config_path.read_text(encoding="utf-8").splitlines(), 1):
        m = re.match(r"^([A-Z][A-Z0-9_]{2,})=", line)
        if m:
            active_keys.append((idx, m.group(1)))

    corpus_parts: list[str] = []
    for crate in RUST_CRATES:
        src_dir = root / crate / "src"
        if not src_dir.exists():
            continue
        for dirpath, _, filenames in os.walk(src_dir):
            for name in filenames:
                if name.endswith(".rs"):
                    corpus_parts.append((Path(dirpath) / name).read_text(encoding="utf-8"))
    for extra in ("Dockerfile", "docker-compose.yml", "install.sh", "dev/install-daemon.sh", "dev/liquidator.service"):
        p = root / extra
        if p.exists():
            corpus_parts.append(p.read_text(encoding="utf-8"))
    corpus = "\n".join(corpus_parts)

    errors: list[str] = []
    for line_no, key in active_keys:
        if not re.search(rf"\b{re.escape(key)}\b", corpus):
            errors.append(
                f"[config-env-drift] config.env:{line_no}: active key `{key}` is never referenced in code."
            )
    return errors


def extract_cli_subcommands(main_rs: str) -> set[str] | None:
    """Extracts kebab-case CLI subcommand names from `enum Commands` in main.rs."""
    enum_match = re.search(r"enum Commands\s*\{(.*?)\n\}", main_rs, re.DOTALL)
    if not enum_match:
        return None
    variants = re.findall(r"^    ([A-Z][A-Za-z0-9]*)\b", enum_match.group(1), re.MULTILINE)
    return {re.sub(r"(?<!^)(?=[A-Z])", "-", v).lower() for v in variants} | {"help"}


def check_readme_cli_commands(root: Path = ROOT) -> list[str]:
    """Fails when readme.md documents a `liquidator <subcommand>` absent from main.rs."""
    main_rs = (root / "pipeline/src/main.rs").read_text(encoding="utf-8")
    valid_cmds = extract_cli_subcommands(main_rs)
    if valid_cmds is None:
        return ["[readme-cli-drift] Could not locate `enum Commands` in pipeline/src/main.rs."]

    readme = (root / "readme.md").read_text(encoding="utf-8")
    errors: list[str] = []
    in_fence = False
    for line_no, line in enumerate(readme.splitlines(), 1):
        stripped = line.strip()
        if stripped.startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence and stripped.startswith("#"):
            continue
        snippets = [line] if in_fence else re.findall(r"`([^`]+)`", line)
        for snippet in snippets:
            for m in re.finditer(r"(?:^|\s|/)liquidator\s+([a-z][a-z0-9-]*)\b", snippet):
                cmd = m.group(1)
                if cmd not in valid_cmds:
                    errors.append(
                        f"[readme-cli-drift] readme.md:{line_no}: `liquidator {cmd}` is not a CLI subcommand "
                        f"(valid: {', '.join(sorted(valid_cmds))})."
                    )
    return errors


def main() -> int:
    rust_files = iter_rust_files()
    errors: list[str] = []
    errors.extend(check_test_helper_order(rust_files))
    errors.extend(check_prod_patterns(rust_files))
    errors.extend(check_config_env_keys())
    errors.extend(check_readme_cli_commands())

    if errors:
        print("Repo policy check failed:\n", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print(f"Repo policy checks passed ({len(rust_files)} Rust files checked).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
