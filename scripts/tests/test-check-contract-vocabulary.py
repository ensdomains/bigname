#!/usr/bin/env python3
"""Check that a renamed API name and a broken script fail the vocabulary check."""

import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CONTRACT = "apps/api/openapi.json"
SCRIPT = "tools/benchmark-gate/node-scale-http.py"


class ContractVocabulary(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        (self.root / "apps/api").mkdir(parents=True)
        shutil.copy(ROOT / CONTRACT, self.root / CONTRACT)
        for name in ["site", "tools"]:
            shutil.copytree(ROOT / name, self.root / name)
        for name in ["apps/api/src", "crates"]:
            (self.root / name).symlink_to(ROOT / name)

    def errors(self):
        check = [ROOT / "scripts/check-contract-vocabulary", self.root]
        result = subprocess.run(check, capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode, 1 if result.stderr else 0, result.stderr)
        return result.stderr

    def rename(self, old, new):
        contract = self.root / CONTRACT
        contract.write_text(contract.read_text().replace(f'"{old}"', f'"{new}"'))

    def test_the_repository_passes(self):
        self.assertEqual(self.errors(), "")

    def test_a_renamed_field_fails_in_the_site_and_the_tools(self):
        self.rename("read_status", "answer_status")
        errors = self.errors()
        for file in ["site/index.html", "site/docs/index.html", "tools/benchmark-gate/"]:
            self.assertRegex(errors, rf"{file}\S*:\d+: the API contract has no read_status")

    def test_a_renamed_field_of_one_word_fails_in_the_reference(self):
        self.rename("manager", "controller")
        self.assertRegex(self.errors(), r"site/docs/\S+:\d+: the API contract has no manager")

    def test_a_renamed_value_fails(self):
        self.rename("invalid_normalized_name", "not_normalizable")
        self.assertIn("the API contract has no invalid_normalized_name", self.errors())

    def test_a_renamed_parameter_fails_where_a_client_sends_it(self):
        workload = "tools/benchmark-gate/src/api_load/workload.rs"
        for name, client in [("expires_after", SCRIPT), ("coin_type", workload)]:
            self.rename(name, "another_name")
            self.assertRegex(self.errors(), rf"{client}:\d+: the API contract has no {name}")

    def test_a_script_that_does_not_compile_fails(self):
        with (self.root / SCRIPT).open("a") as script:
            script.write("\ndef broken(:\n")
        self.assertRegex(self.errors(), rf"{SCRIPT}:\d+: ")


if __name__ == "__main__":
    unittest.main()
