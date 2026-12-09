"""Regression tests for scripts/check_repo_policy.py."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_repo_policy as policy


class RepoPolicyTests(unittest.TestCase):
    def test_flags_helper_after_first_test_and_allows_helpers_above(self) -> None:
        good = [
            "fn helper() {}",
            "#[test]",
            "fn works() { helper(); }",
        ]
        bad = [
            "#[tokio::test]",
            "async fn works() {}",
            "fn late_helper() {}",
        ]
        self.assertEqual(policy.find_post_test_helpers("pipeline/src/foo/tests/a.rs", good), [])
        self.assertEqual(
            policy.find_post_test_helpers("pipeline/src/foo/tests/a.rs", bad),
            [(3, "fn late_helper")],
        )

    def test_ignores_braces_in_comments_and_raw_strings(self) -> None:
        lines = [
            "#[cfg(test)]",
            "mod tests {",
            '    const J: &str = r#"{ not a block"#;',
            "    /* { also not a block */",
            "    #[test]",
            "    fn one() {}",
            "    fn after_test() {}",
            "}",
        ]
        self.assertEqual(
            policy.find_post_test_helpers("pipeline/src/foo.rs", lines),
            [(7, "fn after_test")],
        )

    def test_flags_new_prod_pow10_and_error_string_matching(self) -> None:
        lines = [
            "fn convert(raw: u128) -> u128 { raw / 10u128.pow(8) }",
            'fn classify(err: &str) -> bool { err.contains("timeout") }',
            'fn classify_owned(err: impl std::fmt::Display) -> bool { err.to_string().to_lowercase().contains("timeout") }',
            "fn typed_ok(error: &RetryError, retryable: &[RetryError]) -> bool {",
            "    matches!(error, RetryError::Temporary) && retryable.contains(error)",
            "}",
            "#[cfg(test)]",
            "mod tests {",
            '    fn ok() { let _ = 10u128.pow(8); let err = ""; let _ = err.contains("x"); }',
            "}",
        ]
        errors = policy.check_prod_patterns([("pipeline/src/new_mod.rs", lines)], {}, {})
        self.assertEqual(len(errors), 2)
        self.assertIn("[use-chain-token-amount]", errors[0])
        self.assertIn("[typed-errors]", errors[1])
        self.assertIn("2 error-string match(es)", errors[1])

    def test_flags_dead_config_env_key(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "pipeline/src").mkdir(parents=True)
            (root / "pipeline/src/config.rs").write_text('env::var("REAL_KEY_FULL")', encoding="utf-8")
            (root / "config.env").write_text(
                "REAL_KEY_FULL=1\nREAL_KEY=2\nDEAD_KEY=3\n# COMMENTED_DEAD=4\n",
                encoding="utf-8",
            )
            errors = policy.check_config_env_keys(root)
            self.assertEqual(len(errors), 2)
            self.assertIn("REAL_KEY", errors[0])
            self.assertIn("DEAD_KEY", errors[1])

    def test_flags_removed_cli_subcommand_in_code_but_ignores_prose(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "pipeline/src").mkdir(parents=True)
            (root / "pipeline/src/main.rs").write_text(
                "enum Commands {\n    Run,\n    Reconcile,\n}\n",
                encoding="utf-8",
            )
            (root / "readme.md").write_text(
                "Check the liquidator profile in prose.\n"
                "```bash\n# liquidator changed here\nliquidator run\n```\n"
                "Run `liquidator run` and `./target/release/liquidator ghost-cmd`.\n",
                encoding="utf-8",
            )
            errors = policy.check_readme_cli_commands(root)
            self.assertEqual(len(errors), 1)
            self.assertIn("ghost-cmd", errors[0])


if __name__ == "__main__":
    unittest.main()
