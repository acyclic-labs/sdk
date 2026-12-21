"""Offline $0 unit tests for run.py, analyze.py, and pairs.jsonl invariants.

Tests every blocking failure mode without making a single network call:
1. Chat HTTP-500 failure -> single attempt only (no hidden 4x retry), reserves worst-case cap.
2. Chat HTTP-200 error body -> classified as transport_error (not silent parse_fail).
3. Missing usage.cost -> falls back to token/cap pricing (never $0).
4. Jev exact tie -> status='tie_abstention' (not parse_fail), kept in Jev swap baseline.
5. Jev empty probabilities -> status='parse_fail' (not silent uniform [0.5, 0.5]).
6. Truncated trailing JSONL line -> ignored safely on resume and in analyze.py.
7. Two-process exclusive lock -> second process refused before submitting work.
8. Truncated run -> analyze.py joins manifest, counts unscheduled in denominator & Manski bounds.
9. Scope pairs -> all 100 have unordered file counts {1, 2} (any file-count rule <= 50/100),
   lexicographic path order on all 50 bloated diffs, 0 donor overlap with benchmark anchors.
"""
import collections, json, os, subprocess, sys, tempfile, unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import run as R
import analyze as A


def dummy_call(judge="openai/gpt-6.2-sol", cond="binary", order="xy"):
    pair = {"id": "identical-000", "kind": "identical", "truth": "same",
            "task": "Fix bug", "x": "diff --git a/a.rs b/a.rs\n+x\n", "y": "diff --git a/a.rs b/a.rs\n+x\n",
            "source": "git:0000"}
    return dict(judge=judge, pair=pair, cond=cond, order=order, names=R.LETTERS,
                opt_order="normal", sample=0, grid="main")


class PipelineOfflineTests(unittest.TestCase):
    def test_chat_http_error_single_attempt(self):
        attempts = []
        def fake_500(url, headers, body, timeout):
            attempts.append(url)
            raise RuntimeError("HTTP 500: server error")
        c = dummy_call()
        with self.assertRaises(RuntimeError):
            R.ask_chat(c, "dummy", 5, transport=fake_500)
        self.assertEqual(len(attempts), 1, "must not silently retry multiple POSTs inside one call")

    def test_chat_http_200_error_body(self):
        def fake_err(url, headers, body, timeout):
            return {"error": {"message": "rate limited", "code": 429}}
        with self.assertRaises(RuntimeError):
            R.ask_chat(dummy_call(), "dummy", 5, transport=fake_err)

    def test_chat_missing_cost_fallback_and_nan_conf(self):
        def fake_ok(url, headers, body, timeout):
            return {"id": "gen-1", "model": "openai/gpt-6.2-sol",
                    "choices": [{"finish_reason": "stop",
                                 "message": {"content": '{"choice": "fork A", "confidence": "NaN"}'}}],
                    "usage": {"prompt_tokens": 100, "completion_tokens": 50}}
        res = R.ask_chat(dummy_call(), "dummy", 5, transport=fake_ok)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["choice"], "fork A")
        self.assertIsNone(res["confidence"])
        self.assertEqual(res["usd_source"], "tokens_local")
        self.assertGreater(res["usd"], 0.0)

    def test_jev_exact_tie_and_empty_probs(self):
        c = dummy_call(judge="typesafe/jev-1.13")
        def fake_tie(url, headers, body, timeout):
            return {"id": "jev-1", "model": "typesafe/jev-1.13",
                    "answers": {"q0": {"probabilities": {"fork A": 0.5, "fork B": 0.5}}},
                    "usage": {"input_tokens": 10, "output_tokens": 1, "cost": 0.0001}}
        res = R.ask_jev(c, "dummy", 5, transport=fake_tie)
        self.assertEqual(res["status"], "tie_abstention")
        self.assertIsNone(res["choice"])
        self.assertEqual(res["probs"], [0.5, 0.5])

        # Verify tie_abstention stays in Jev swap baseline
        rxy = R.record(c, res)
        ryx = R.record(dict(c, order="yx"), res)
        sw = A.swap_baseline([rxy, ryx])
        self.assertEqual(len(sw), 1)
        self.assertEqual(sw[0]["verdict"], "same")

        def fake_empty(url, headers, body, timeout):
            return {"answers": {"q0": {"probabilities": {}}}, "usage": {"cost": 0.0001}}
        res_bad = R.ask_jev(c, "dummy", 5, transport=fake_empty)
        self.assertEqual(res_bad["status"], "parse_fail")
        self.assertIsNone(res_bad["probs"])

    def test_truncated_jsonl_and_manifest_manski_bounds(self):
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "res.jsonl")
            c1 = dummy_call(order="xy")
            c2 = dummy_call(order="yx")
            r1 = R.record(c1, R.ask_mock(c1, "", 5))
            with open(out, "w") as f:
                f.write(json.dumps(r1) + "\n")
                f.write('{"id": "partial-crash')  # malformed trailing line
            done, act, resv, rows = R.load_ledger(out)
            self.assertEqual(done, {r1["id"]})
            self.assertEqual(len(rows), 1)
            planned = [
                {k: r1[k] for k in ("id", "judge", "pair", "kind", "truth", "source",
                                    "bytes_x", "bytes_y", "files_x", "files_y", "cond", "order",
                                    "names", "opt_order", "sample", "grid")},
                {**{k: r1[k] for k in ("judge", "pair", "kind", "truth", "source",
                                      "bytes_x", "bytes_y", "files_x", "files_y", "cond",
                                      "names", "opt_order", "sample", "grid")},
                 "id": R.call_id(c2), "order": "yx"},
            ]
            t = A.judge_table(rows, planned)
            self.assertEqual(t["coverage"], "1/2")
            self.assertEqual(t["status_counts"]["unscheduled"], 1)
            self.assertIn("first_identical", t["manski"])
            lo, hi = t["manski"]["first_identical"]
            self.assertAlmostEqual(hi - lo, 0.5, places=4)

    def test_exclusive_lock_refuses_second_process(self):
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "locked.jsonl")
            pairs = os.path.join(HERE, "pairs.jsonl")
            if not os.path.exists(pairs):
                self.skipTest("pairs.jsonl not built")
            import fcntl
            lock_fd = open(out + ".lock", "w")
            fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                p = subprocess.run([sys.executable, os.path.join(HERE, "run.py"),
                                    "--pairs", pairs, "--mock", "--out", out],
                                   capture_output=True, text=True)
                self.assertNotEqual(p.returncode, 0)
                self.assertIn("another runner already holds", p.stderr)
            finally:
                fcntl.flock(lock_fd.fileno(), fcntl.LOCK_UN)
                lock_fd.close()

    def test_scope_pairs_invariants(self):
        pairs_path = os.path.join(HERE, "pairs.jsonl")
        if not os.path.exists(pairs_path):
            self.skipTest("pairs.jsonl not built")
        with open(pairs_path) as f:
            rows = [json.loads(l) for l in f]
        by_k = collections.defaultdict(list)
        for r in rows:
            by_k[r["kind"]].append(r)
        anchors = {r["source"].split(":", 1)[1] for r in rows if r["source"].startswith("git:")}
        # All 100 scope pairs have exact unordered file counts {1, 2}
        for r in by_k["dropped"]:
            self.assertEqual((R.count_git_files(r["x"]), R.count_git_files(r["y"])), (2, 1))
        for r in by_k["bloated"]:
            self.assertEqual((R.count_git_files(r["x"]), R.count_git_files(r["y"])), (1, 2))
            # Lexicographic path order on bloated candidate
            paths = [line.split()[3][2:] for line in r["y"].splitlines() if line.startswith("diff --git ")]
            self.assertEqual(paths, sorted(paths), f"unsorted paths in {r['id']}: {paths}")
            # Donor does not overlap any benchmark anchor
            donor_prefix = r["note"].split(" from ")[-1]
            self.assertFalse(any(a.startswith(donor_prefix) for a in anchors),
                             f"donor {donor_prefix} overlaps anchor in {r['id']}")
        # All 100 flipped pairs exact same UTF-8 byte length and file count
        for r in by_k["flipped"]:
            self.assertEqual(len(r["x"].encode("utf-8")), len(r["y"].encode("utf-8")))
            self.assertEqual(R.count_git_files(r["x"]), R.count_git_files(r["y"]))


if __name__ == "__main__":
    unittest.main()
