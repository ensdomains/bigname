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
WORKLOAD = "tools/benchmark-gate/src/api_load/workload.rs"
REFERENCE = "site/docs/index.html"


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

    def replace(self, file, old, new):
        text = (self.root / file).read_text()
        self.assertIn(old, text)
        (self.root / file).write_text(text.replace(old, new))

    def rename(self, old, new, file=CONTRACT):
        self.replace(file, f'"{old}"', f'"{new}"')

    def test_the_repository_passes(self):
        self.assertEqual(self.errors(), "")

    def test_valid_text_passes(self):
        self.replace(REFERENCE, "'The name the row belongs to.'", "'ENSIP-15 normalized.'")
        self.replace(REFERENCE, "<code>/v1</code>", r"<code>\/v1</code>")
        self.replace(SCRIPT, '"expires_after"', r'b"expires_after\nexpires_before"')
        self.replace(SCRIPT, '"expires_before"', r'r"expires\read_status.json"')
        self.replace(WORKLOAD, '"coin_type"', r'"coin_type\ncoin_type"')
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
        for name, client in [("expires_after", SCRIPT), ("coin_type", WORKLOAD)]:
            self.rename(name, "another_name")
            self.assertRegex(self.errors(), rf"{client}:\d+: the API contract has no {name}")

    def test_a_stale_name_fails_however_it_is_written(self):
        stale = {
            "expires_aftr": (SCRIPT, '"expires_after"', "'expires_aftr'"),
            "expires_befor": (SCRIPT, '"expires_before"', r'b"expires_befor\xc2\xa0"'),
            "page_siz": (WORKLOAD, '"page_size"', r'"\x70age_siz"'),
            "contract_adres": (REFERENCE, "events?contract_address", r"events\u003fcontract_adres"),
            "include_in": (SCRIPT, '"text:url", "include"', '"text:url","include_in"'),
            "token_holder": (WORKLOAD, '("coin_type", coin_type)', '("relation", "token_holder")'),
            "former_registrant": (REFERENCE, "relation=owner", "relation=former_registrant"),
            "evnts": (REFERENCE, "counts.roles, counts.events", "counts.roles,counts.evnts"),
            "stael": (REFERENCE, "'409', 'stale'", "'409', 'stael'"),
            "recrds": (REFERENCE, "'records.{key}'", "'recrds.{key}'"),
            "detials": (REFERENCE, "values: ['feed', 'detail']", "values: ['feed', 'detials']"),
            "token_lineage": (REFERENCE, "token_lineage_id", "token_lineage"),
        }
        for change in stale.values():
            self.replace(*change)
        errors = self.errors()
        for name, (file, _, new) in stale.items():
            with self.subTest(new):
                self.assertRegex(errors, rf"{file}:\d+: the API contract has no {name}\n")

    def test_every_kind_of_label_in_the_reference_is_read(self):
        labels = {
            "node": "a shared field list",
            "grants": "a list of objects",
            "conflict": "a status",
        }
        for name in labels:
            self.rename(name, "another_name")
        errors = self.errors()
        for name, label in labels.items():
            with self.subTest(label):
                self.assertRegex(errors, rf"{REFERENCE}:\d+: the API contract has no {name}\n")

    def test_a_comment_or_a_test_is_no_evidence_for_a_served_value(self):
        source = "crates/storage/src/families/name/resolution_path.rs"
        missing = "no_live_ens_v2_entry is listed in this script but not in the source"
        (self.root / "crates").unlink()
        (self.root / source).parent.mkdir(parents=True)
        shutil.copy(ROOT / source, self.root / source)
        self.assertNotIn(missing, self.errors())
        self.rename("no_live_ens_v2_entry", "another_name", source)
        with (self.root / source).open("a") as text:
            text.write('\n// "no_live_ens_v2_entry"\n#[cfg(test)]\nmod tests {\n')
            text.write('    const OLD: &str = "no_live_ens_v2_entry";\n}\n')
        self.assertIn(missing, self.errors())

    def test_a_script_that_does_not_compile_fails(self):
        with (self.root / SCRIPT).open("a") as script:
            script.write("\ndef broken(:\n")
        self.assertRegex(self.errors(), rf"\A\S+ ERROR: {SCRIPT}:\d+: [^\n]+\n\Z")

    def test_an_exception_that_nothing_uses_fails(self):
        self.replace(REFERENCE, "<code>former_registrant</code> is now", "It is now")
        self.replace(SCRIPT, "warm_budget_pass", "status")
        (self.root / WORKLOAD).unlink()
        errors = self.errors()
        self.assertIn(f"warm_budget_pass is listed in this script but not in {SCRIPT}", errors)
        for file in [REFERENCE, WORKLOAD]:
            with self.subTest(file):
                self.assertIn(f"{file} does not have the text that this script lists", errors)


if __name__ == "__main__":
    unittest.main()
