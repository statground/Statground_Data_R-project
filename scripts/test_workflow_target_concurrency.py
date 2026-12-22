from __future__ import annotations

import ast
import pathlib
import re
import unittest

import yaml


ROOT = pathlib.Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / ".github" / "workflows"
EDITORIAL_PUBLICATION_TAG = "refs/tags/webr-community-publish-bnlearn-user2027-20261213-once"
WORKSHOP_EDITION_TAG = "refs/tags/webr-community-publish-user2004-editions-c351105-canonical-checkout-20261222-once"
PUBLICATION_ADMISSION_CONDITION = (
    "always() && !cancelled() && github.run_attempt == '1' && "
    "((github.event_name == 'schedule' && github.ref == 'refs/heads/main') || "
    "(github.event_name == 'push' && github.actor == 'statground' &&"
    " (startsWith(github.ref, 'refs/tags/webr-community-publish-fallback-') || "
    f"github.ref == '{EDITORIAL_PUBLICATION_TAG}' || "
    f"github.ref == '{WORKSHOP_EDITION_TAG}' || "
    "github.ref == 'refs/tags/webr-community-publish-notebook-20261213-cdn-recovery-once') && inputs.scope == 'publication')) && "
    "((inputs.scope == 'publication' && needs.collect.result == 'skipped' && needs.cdn-export.result == 'skipped') || "
    "((inputs.scope == 'all' || inputs.scope == 'cdn') && needs.collect.result == 'success' && needs.cdn-export.result == 'success'))"
)
def evaluate(expression: str, scope: str, run_id: int, **values):
    """Evaluate the small expression subset used by actual queue/needs rules."""
    context = {
        "inputs.scope": scope,
        "inputs.r_package_job": "all",
        "inputs.r_package_reverse_shard_index": "0",
        "github.run_id": run_id,
        "github.event_name": "schedule",
        "github.ref": "refs/heads/main",
        "github.run_attempt": "1",
        "github.actor": "statground",
        **values,
    }
    source = expression.strip()
    if source.startswith("${{"):
        source = source[3:-2].strip()
    source = re.sub(
        r"\b(?:inputs\.[a-z_]+|github\.(?:run_id|event_name|ref|run_attempt|actor)|needs\.[a-z-]+\.result)\b",
        lambda match: repr(context[match.group()]),
        source,
    )
    source = source.replace("&&", " and ").replace("||", " or ").replace("!cancelled()", "not cancelled()")

    def read(node):
        if isinstance(node, ast.Constant):
            return node.value
        if isinstance(node, ast.Name) and node.id in ("true", "false"):
            return node.id == "true"
        if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
            return not read(node.operand)
        if isinstance(node, ast.BoolOp):
            result = None
            for child in node.values:
                result = read(child)
                if isinstance(node.op, ast.And) and not result:
                    break
                if isinstance(node.op, ast.Or) and result:
                    break
            return result
        if isinstance(node, ast.Compare) and len(node.ops) == 1:
            left, right = read(node.left), read(node.comparators[0])
            if isinstance(node.ops[0], ast.Eq):
                return left == right
            if isinstance(node.ops[0], ast.NotEq):
                return left != right
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            if node.func.id == "always" and not node.args and not node.keywords:
                return True
            if node.func.id == "cancelled" and not node.args and not node.keywords:
                return values.get("cancelled", False)
            if node.func.id == "startsWith" and len(node.args) == 2 and not node.keywords:
                text, prefix = (read(arg) for arg in node.args)
                return text.lower().startswith(prefix.lower())
            if node.func.id == "format" and not node.keywords:
                pattern, *args = [read(arg) for arg in node.args]
                return pattern.format(*args)
        raise AssertionError(f"Unsupported workflow expression: {ast.dump(node)}")

    return read(ast.parse(source, mode="eval").body)


class WorkflowExpressionTest(unittest.TestCase):
    def test_github_boolean_literals_and_expression_wrapper(self):
        for expression, expected in (
            ("true", True), ("false", False),
            ("${{ true }}", True), ("${{ false }}", False),
            ("true && false", False), ("false || true", True),
            ("false && unsupported()", False), ("true || unsupported()", True),
        ):
            with self.subTest(expression=expression):
                self.assertIs(evaluate(expression, "publication", 1), expected)

    def test_boolean_text_inside_a_string_stays_a_string(self):
        self.assertEqual(evaluate("format('{0}/{1}', 'false', 'true')", "publication", 1),
                         "false/true")

    def test_unreviewed_names_and_calls_still_fail(self):
        for expression in ("FALSE", "true_value", "unreviewed_flag", "true()", "false()"):
            with self.subTest(expression=expression):
                with self.assertRaisesRegex(AssertionError, "Unsupported workflow expression"):
                    evaluate(expression, "publication", 1)


class WorkflowTargetConcurrencyTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.workflow = yaml.safe_load((WORKFLOWS / "r-project-all.yml").read_text())
        cls.jobs = cls.workflow["jobs"]

    def group(self, job: str | None, scope: str, run_id: int, **values) -> str:
        owner = self.workflow if job is None else self.jobs[job]
        group = owner["concurrency"]["group"]
        return evaluate(group, scope, run_id, **values) if "${{" in group else group

    def test_waiting_publisher_does_not_hold_next_daily_cdn_export(self):
        # The previous export finished; its downstream dedicated runner is
        # still unassigned. Keep that workflow and publication owner held.
        held = {
            self.group(None, "cdn", 100),
            self.group("community-publication", "cdn", 100),
        }
        for scope, run_id in (("cdn", 101), ("all", 102)):
            with self.subTest(scope=scope):
                outer = self.group(None, scope, run_id)
                self.assertNotIn(outer, held)
                held.add(outer)
                collect = self.group("collect", scope, run_id)
                self.assertNotIn(collect, held)
                held.add(collect)
                held.remove(collect)  # Intake can complete independently.
                export = self.group("cdn-export", scope, run_id)
                self.assertNotIn(export, held)
                held.add(export)
                held.remove(export)  # Next export is admitted after completion.
                held.remove(outer)
        self.assertIn(self.group("community-publication", "cdn", 100), held)

    def test_all_and_cdn_exports_have_one_owner_without_parent_self_deadlock(self):
        export = self.group("cdn-export", "all", 100)
        self.assertEqual(export, self.group("cdn-export", "cdn", 101))
        publication = self.group("community-publication", "all", 100)
        self.assertNotEqual(export, publication)
        for scope in ("all", "cdn", "publication"):
            self.assertEqual(publication, self.group("community-publication", scope, 101))
            self.assertNotIn(self.group(None, scope, 101), (export, publication))
        siblings = [WORKFLOWS / "r-project-community-bootstrap.yml"]
        notice_workflow = WORKFLOWS / "web-r-notice-cdn.yml"
        if notice_workflow.exists():
            siblings.append(notice_workflow)
        for path in siblings:
            sibling = yaml.safe_load(path.read_text())
            self.assertEqual(sibling["concurrency"]["group"], publication)

    def test_youtube_writers_remain_serial_across_all_social_and_availability(self):
        groups = {self.group("collect", scope, 100 + index) for index, scope in
                  enumerate(("all", "social", "youtube-availability"))}
        self.assertEqual(groups, {"r-project-youtube-ingest"})
        self.assertFalse(self.jobs["collect"]["concurrency"]["cancel-in-progress"])

    def test_failed_intake_or_cdn_export_cannot_publish(self):
        publisher = self.jobs["community-publication"]
        self.assertEqual(publisher["needs"], ["collect", "cdn-export"])
        admission = publisher["if"]
        self.assertEqual(admission, PUBLICATION_ADMISSION_CONDITION)
        cases = (
            ("publication", "skipped", "skipped", True),
            ("publication", "success", "skipped", False),
            ("publication", "failure", "skipped", False),
            ("publication", "skipped", "success", False),
            ("cdn", "success", "success", True),
            ("all", "success", "success", True),
            ("cdn", "success", "failure", False),
            ("all", "success", "cancelled", False),
            ("all", "failure", "skipped", False),
            ("community", "success", "skipped", False),
        )
        for scope, intake, export, allowed in cases:
            with self.subTest(scope=scope, intake=intake, export=export):
                result = evaluate(admission, scope, 100, **{
                    "needs.collect.result": intake, "needs.cdn-export.result": export,
                })
                self.assertEqual(result, allowed)
        self.assertEqual(self.jobs["cdn-export"]["needs"], "collect")
        for scope, export in (("publication", "skipped"), ("all", "success"), ("cdn", "success")):
            with self.subTest(scope=scope, cancelled=True):
                self.assertFalse(evaluate(admission, scope, 100, **{
                    "needs.collect.result": "skipped" if scope == "publication" else "success",
                    "needs.cdn-export.result": export,
                    "cancelled": True,
                }))

    def test_publication_requires_first_scheduled_run_on_main(self):
        condition = self.jobs["community-publication"]["if"]
        contexts = (
            {"github.event_name": "workflow_dispatch"},
            {"github.event_name": "push", "github.ref": "refs/tags/webr-community-publish-test"},
            {"github.ref": "refs/heads/feature"},
            {"github.run_attempt": "2"},
        )
        for scope in ("publication", "cdn", "all"):
            for overrides in contexts:
                with self.subTest(scope=scope, overrides=overrides):
                    self.assertFalse(evaluate(condition, scope, 100, **{
                        "needs.collect.result": "skipped" if scope == "publication" else "success",
                        "needs.cdn-export.result": "skipped" if scope == "publication" else "success", **overrides,
                    }))

    def test_supplemental_publication_admission_and_write_guards(self):
        job = self.jobs["community-publication"]
        admission = job["if"]
        context = {
            "github.event_name": "push", "github.actor": "statground",
            "github.ref": "refs/tags/webr-community-publish-fallback-2026-12-13",
            "needs.collect.result": "skipped", "needs.cdn-export.result": "skipped",
        }
        self.assertTrue(evaluate(admission, "publication", 100, **context))
        self.assertFalse(evaluate(admission, "cdn", 100, **context))
        recovery = {**context, "github.ref": "refs/tags/webr-community-publish-notebook-20261213-cdn-recovery-once"}
        self.assertTrue(evaluate(admission, "publication", 100, **recovery))
        self.assertFalse(evaluate(admission, "publication", 100, **{**recovery, "github.run_attempt": "2"}))
        self.assertFalse(evaluate(admission, "publication", 100, **{**recovery, "github.actor": "other"}))
        editorial = {**context, "github.ref": EDITORIAL_PUBLICATION_TAG}
        self.assertTrue(evaluate(admission, "publication", 100, **editorial))
        for override in (
            {"github.actor": "other"}, {"github.run_attempt": "2"}, {"cancelled": True},
            {"github.ref": EDITORIAL_PUBLICATION_TAG + "-other"}, {"needs.collect.result": "failure"},
        ):
            self.assertFalse(evaluate(admission, "publication", 100, **{**editorial, **override}))
        self.assertFalse(evaluate(admission, "cdn", 100, **editorial))
        workshop = {**context, "github.ref": WORKSHOP_EDITION_TAG}
        self.assertTrue(evaluate(admission, "publication", 100, **workshop))
        self.assertFalse(evaluate(admission, "publication", 100, **{**workshop, "github.run_attempt": "2"}))
        self.assertFalse(evaluate(admission, "cdn", 100, **workshop))
        self.assertFalse(evaluate(admission, "publication", 100, **{
            **workshop, "github.ref": "refs/tags/webr-community-publish-user2004-editions-20261222-once",
        }))
        for override in (
            {"github.actor": "other"}, {"github.run_attempt": "2"}, {"cancelled": True},
            {"github.ref": "refs/tags/webr-community-publish-signed-prepare-20261212-once"},
            {"needs.collect.result": "failure"},
        ):
            self.assertFalse(evaluate(admission, "publication", 100, **{**context, **override}))
        steps = job["steps"]
        gate = next(i for i, step in enumerate(steps) if step.get("id") == "publication_admission")
        self.assertIn("webr_community_publication_fallback.py qualify", steps[gate]["run"])
        self.assertEqual(steps[-1]["if"], "always()")
        registration = "Register the approved bnlearn article and useR! 2027 Workshop"
        for step in steps[gate + 1:-1]:
            expected = "steps.publication_admission.outputs.publish == 'true'"
            if step["name"] == registration:
                expected += f" && github.ref == '{EDITORIAL_PUBLICATION_TAG}'"
                self.assertIn("clickhouse_pressure_gate.py", step["run"])
                self.assertIn("publish_webr_community_editorial.py --apply", step["run"])
            elif step["name"] == "Verify the published useR! 2004 editions":
                expected += f" && github.ref == '{WORKSHOP_EDITION_TAG}'"
                self.assertIn("verify_community_editorial_release.py released", step["run"])
            elif step["name"] == "Prepare the signed Workshop publication journal":
                expected += f" && github.ref == '{WORKSHOP_EDITION_TAG}'"
                self.assertIn("verify_community_editorial_release.py native-preflight", step["run"])
            elif step["name"] == "Checkout the certified Workshop-only snapshot loader":
                expected += f" && github.ref == '{WORKSHOP_EDITION_TAG}'"
                self.assertEqual(step["with"]["persist-credentials"], False)
            self.assertEqual(step.get("if"), expected, step["name"])

    def test_export_job_regates_its_exact_write_target_before_mutation(self):
        steps = self.jobs["cdn-export"]["steps"]
        gate_index = next(index for index, step in enumerate(steps)
                          if step.get("name") == "Gate CDN release writes on storage pressure")
        gate = steps[gate_index]
        self.assertEqual(gate["run"], "python3 scripts/clickhouse_pressure_gate.py")
        self.assertEqual(gate["env"]["CLICKHOUSE_PRESSURE_GATE_TARGETS"],
                         "replica:Data_R_Community_Service.web_r_cdn_release_log_local")
        self.assertEqual(self.workflow["env"]["CLICKHOUSE_PRESSURE_GATE_MAX_IOWAIT_NORMALIZED"], "0.50")
        for index, step in enumerate(steps):
            if any(verb in step.get("name", "") for verb in
                   ("Ensure Web-R", "Commit and push", "Record Web-R")):
                self.assertGreater(index, gate_index)
        publisher = self.jobs["community-publication"]
        self.assertEqual(publisher["runs-on"], ["self-hosted", "linux", "x64", "webr-community-publisher"])
        self.assertEqual(publisher["environment"], "web-r-community-publication")

    def test_moved_export_steps_keep_all_job_local_dependencies(self):
        for job_name, job in self.jobs.items():
            ids = {step["id"] for step in job["steps"] if "id" in step}
            references = set(re.findall(r"steps\.([a-zA-Z0-9_-]+)\.", yaml.safe_dump(job)))
            self.assertTrue(references <= ids, (job_name, references - ids))
        collect_names = {step.get("name") for step in self.jobs["collect"]["steps"]}
        self.assertNotIn("Export encrypted Web-R CDN2 content", collect_names)

    def test_reusable_package_shards_do_not_cancel_each_other(self):
        first = self.group(None, "package", 100, **{
            "inputs.r_package_job": "cran-reverse-dependencies",
            "inputs.r_package_reverse_shard_index": "0",
        })
        second = self.group(None, "package", 100, **{
            "inputs.r_package_job": "cran-reverse-dependencies",
            "inputs.r_package_reverse_shard_index": "1",
        })
        self.assertNotEqual(first, second)


if __name__ == "__main__":
    unittest.main()
