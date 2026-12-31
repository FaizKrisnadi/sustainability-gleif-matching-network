"""Hold the README and the generated reports to the committed sample artifacts.

The counts in the README and in docs/network_sanity.md and docs/matching_eval.md
come from runs whose inputs are not committed. The sample files in data/samples
are the only record of those runs in the repository, so each quoted figure is
checked against them.
"""
from __future__ import annotations

import json
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
README = (ROOT / "README.md").read_text(encoding="utf-8")


def load_json(name: str) -> dict:
    return json.loads((ROOT / "data" / "samples" / name).read_text(encoding="utf-8"))


def table_rows(text: str, first_cell: str) -> list[list[str]]:
    rows = []
    for line in text.splitlines():
        if not line.startswith("|"):
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if cells[0] == first_cell:
            rows.append(cells)
    return rows


def table_under_header(text: str, header_cell: str) -> list[list[str]]:
    lines = text.splitlines()
    for index, line in enumerate(lines):
        if line.startswith("|") and line.split("|")[1].strip() == header_cell:
            rows = []
            for row in lines[index + 2 :]:
                if not row.startswith("|"):
                    break
                rows.append([cell.strip() for cell in row.strip().strip("|").split("|")])
            return rows
    return []


class TestReadmeRunEvidence(unittest.TestCase):
    def test_level_row_counts_match_the_run_manifest(self) -> None:
        manifest = load_json("run_manifest_sample.json")
        for level in ("level1", "level2"):
            rows = manifest[level]
            quoted = f"{rows['rows_read']:,} / {rows['rows_written']:,}"
            label = "Level 1" if level == "level1" else "Level 2"
            self.assertIn(f"{label} rows read/written: `{quoted}`", README)
        self.assertEqual(manifest["level1"]["skipped_rows"], 0)
        self.assertEqual(manifest["level2"]["skipped_rows"], 0)

    def test_outputs_section_matches_the_repository(self) -> None:
        block = README.split("## Outputs", 1)[1].split("\n## ", 1)[0]
        entries = re.findall(r"^- `([^`]+)` \((not )?committed", block, re.M)
        self.assertGreaterEqual(len(entries), 8)
        for path, not_committed in entries:
            exists = (ROOT / path).exists()
            if not_committed:
                self.assertFalse(exists, f"{path} is listed as not committed")
            else:
                self.assertTrue(exists, f"{path} is listed as committed")

    def test_key_files_exist(self) -> None:
        block = README.split("## Key Files", 1)[1].split("\n## ", 1)[0]
        for path in re.findall(r"^- `([^`]+)`", block, re.M):
            self.assertTrue((ROOT / path).is_file(), path)

    def test_tools_named_in_the_readme_exist(self) -> None:
        for path in re.findall(r"`(tools/[^`]+\.py)`", README):
            self.assertTrue((ROOT / path).is_file(), path)

    def test_relative_links_resolve(self) -> None:
        for target in re.findall(r"\]\(([^)#]+)\)", README):
            if "://" in target or target.startswith("mailto:"):
                continue
            self.assertTrue((ROOT / target).exists(), target)


class TestMakefileAndCli(unittest.TestCase):
    def test_every_make_target_calls_a_cli_subcommand(self) -> None:
        makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
        cli = (ROOT / "src" / "cli.py").read_text(encoding="utf-8")
        commands = re.findall(r"-m src\.cli ([a-z0-9-]+)", makefile)
        self.assertGreaterEqual(len(commands), 10)
        for command in set(commands):
            self.assertIn(f'"{command}"', cli, command)

    def test_readme_quickstart_targets_exist(self) -> None:
        makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
        targets = set(re.findall(r"^([a-z0-9-]+):", makefile, re.M))
        block = README.split("## Quickstart", 1)[1].split("```", 2)[1]
        quickstart = re.findall(r"^make ([a-z0-9-]+)$", block, re.M)
        self.assertGreaterEqual(len(quickstart), 7)
        for target in quickstart:
            self.assertIn(target, targets)


class TestNetworkSanityReport(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.stats = load_json("network_stats.json")
        cls.doc = (ROOT / "docs" / "network_sanity.md").read_text(encoding="utf-8")

    def test_summary_metrics_match_the_stats_file(self) -> None:
        self.assertIn(f"Generated at (UTC): `{self.stats['generated_at_utc']}`", self.doc)
        for key in (
            "n_edges",
            "n_nodes_total",
            "n_nodes_in_network",
            "n_self_loops",
            "missing_node_info_count",
        ):
            self.assertIn(f"- {key} ", self.doc, key)
            quoted = re.search(rf"- {key} \(.*?\): `([\d,]+)`", self.doc)
            self.assertIsNotNone(quoted, key)
            self.assertEqual(int(quoted.group(1).replace(",", "")), self.stats[key], key)

    def test_degree_summary_and_flag_match_the_stats_file(self) -> None:
        summary = self.stats["undirected_degree_summary"]
        self.assertIn(f"- min: `{summary['min']}`", self.doc)
        self.assertIn(f"- median: `{summary['median']}`", self.doc)
        self.assertIn(f"- max: `{summary['max']}`", self.doc)
        flag = str(self.stats["nodes_in_network_file_created"]).lower()
        self.assertIn(f"nodes_in_network_file_created (this run): `{flag}`", self.doc)

    def test_top_twenty_tables_match_the_stats_file(self) -> None:
        out_rows = table_under_header(self.doc, "parent_lei")
        in_rows = table_under_header(self.doc, "child_lei")
        self.assertEqual(len(out_rows), 20)
        self.assertEqual(len(in_rows), 20)
        self.assertEqual(
            [(row[0], int(row[1])) for row in out_rows],
            [(entry["parent_lei"], entry["out_degree"]) for entry in self.stats["top_20_out_degree"]],
        )
        self.assertEqual(
            [(row[0], int(row[1])) for row in in_rows],
            [(entry["child_lei"], entry["in_degree"]) for entry in self.stats["top_20_in_degree"]],
        )


class TestMatchingEvalReport(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.metrics = load_json("matching_eval_metrics.json")
        cls.doc = (ROOT / "docs" / "matching_eval.md").read_text(encoding="utf-8")

    def test_status_and_metadata_match_the_metrics_file(self) -> None:
        self.assertTrue(self.metrics["pending_manual_labels"])
        self.assertIn("**Status:** PENDING MANUAL LABELS", self.doc)
        self.assertIn(f"Generated at (UTC): `{self.metrics['generated_at_utc']}`", self.doc)
        self.assertIn(f"seed=`{self.metrics['seed']}`", self.doc)
        self.assertIn(f"target size per group=`{self.metrics['target_sample_size_per_group']}`", self.doc)

    def test_label_counts_match_the_metrics_file(self) -> None:
        for group, counts in self.metrics["counts_by_group"].items():
            rows = table_rows(self.doc, group)
            self.assertEqual(len(rows), 1, group)
            self.assertEqual(
                [int(cell) for cell in rows[0][1:]],
                [
                    counts["rows_total"],
                    counts["correct"],
                    counts["incorrect"],
                    counts["uncertain"],
                    counts["blank"],
                ],
                group,
            )

    def test_precision_stays_pending_while_labels_are_blank(self) -> None:
        self.assertIsNone(self.metrics["auto_precision"])
        self.assertEqual(self.metrics["auto_precision_denominator"], 0)
        self.assertIn("Estimate: PENDING", self.doc)


if __name__ == "__main__":
    unittest.main()
