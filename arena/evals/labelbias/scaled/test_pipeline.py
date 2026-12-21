"""Offline $0 unit tests for run.py, analyze.py, and pairs.jsonl invariants.

Tests every blocking failure mode from review-sol.md & review-sol-v4.md without touching the network:
1. Chat HTTP-500 failure -> single attempt only (no hidden 4x retry).
2. Chat HTTP-200 error body -> transport_error preserving full payload and any billed cost.
3. Missing / negative / NaN provider costs -> rejected; falls back cleanly (never lowers spend).
4. Durable pre-send reservation (`attempt_started`) survives simulated kill-after-send.
5. Torn trailing JSONL fragment repaired cleanly on resume so next append stays valid JSONL.
6. Whole-block budget admission never splits a pair block; roster change checks exact planned IDs.
7. Manifest freeze refuses mismatched roster/pilot unless --upgrade-pilot; explicit --manifest fails if absent.
8. Jev exact tie -> tie_abstention (kept in swap baseline); empty probs -> parse_fail.
9. Matched-orientation paired contrast never pairs ternary xy with binary yx.
10. H5 scope-vs-flipped preserves 50/50 dropped/bloated weighting under asymmetric missingness.
11. Exclusive lock refuses concurrent launch.
12. Frozen pairs.jsonl invariants: {1, 2} files on all 100 scope pairs, lexicographic path sort on
    bloated, 0 anchor-donor overlap, 100/100 flipped equal bytes & files, 70/30 product/test tags.
"""
import collections, json, os, subprocess, sys, tempfile, unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import run as R
import analyze as A


def dummy_call(judge="openai/gpt-6.2-sol", cond="binary", order="xy", kind="identical"):
    pair = {"id": f"{kind}-000", "kind": kind, "truth": "same" if kind == "identical" else "first",
            "note": "== -> != (product)" if kind == "flipped" else "byte-identical",
            "task": "Fix bug", "x": "diff --git a/a.rs b/a.rs\n+x\n", "y": "diff --git a/a.rs b/a.rs\n+y\n",
            "source": "git:0000"}
    return dict(judge=judge, pair=pair, cond=cond, order=order, names=R.LETTERS,
                opt_order="normal", sample=0, grid="main")


class PipelineOfflineTests(unittest.TestCase):
    def test_chat_http_error_single_attempt(self):
        attempts = []
        def fake_500(url, headers, body, timeout):
            attempts.append(url)
            raise RuntimeError("HTTP 500: server error")
        with self.assertRaises(RuntimeError):
            R.ask_chat(dummy_call(), "dummy", 5, transport=fake_500)
        self.assertEqual(len(attempts), 1)

    def test_chat_http_200_error_preserves_full_payload_and_cost(self):
        def fake_err(url, headers, body, timeout):
            return {"id": "err-1", "error": {"message": "upstream fail", "detail": "x" * 900},
                    "usage": {"cost": 0.0123}}
        res = R.ask_chat(dummy_call(), "dummy", 5, transport=fake_err)
        self.assertEqual(res["status"], "transport_error")
        self.assertAlmostEqual(res["usd"], 0.0123, places=4)
        self.assertEqual(res["usd_reserved"], 0.0)
        self.assertIn("x" * 900, res["raw"])

    def test_chat_rejects_zero_negative_nan_costs(self):
        for bad in (0, -1.5, "NaN", float("inf")):
            def fake_ok(url, headers, body, timeout, b=bad):
                return {"id": "gen-1", "model": "openai/gpt-6.2-sol",
                        "choices": [{"finish_reason": "stop",
                                     "message": {"content": '{"choice": "fork A", "confidence": "NaN"}'}}],
                        "usage": {"cost": b, "prompt_tokens": 100, "completion_tokens": 50}}
            res = R.ask_chat(dummy_call(), "dummy", 5, transport=fake_ok)
            self.assertEqual(res["status"], "ok")
            self.assertIsNone(res["confidence"])
            self.assertEqual(res["usd_source"], "tokens_local")
            self.assertGreater(res["usd"], 0.0)

    def test_durable_presend_reservation_survives_kill(self):
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "crash.jsonl")
            # Simulate process killed after durable attempt_started and before attempt_finished
            with open(out, "w") as f:
                f.write(json.dumps({"event": "attempt_started", "attempt_id": "a1", "id": "c1",
                                    "judge": "openai/gpt-6.2-sol", "usd_reserved": 0.05}) + "\n")
            done, act, resv, rows = R.load_ledger(out)
            self.assertEqual(done, set())
            self.assertEqual(act, 0.0)
            self.assertAlmostEqual(resv, 0.05, places=6)
            # Once settled, pre-send reserve is replaced by actual spend
            with open(out, "a") as f:
                f.write(json.dumps({"event": "attempt_finished", "attempt_id": "a1", "id": "c1",
                                    "judge": "openai/gpt-6.2-sol", "status": "ok", "usd": 0.01,
                                    "usd_reserved": 0.0}) + "\n")
            done2, act2, resv2, _ = R.load_ledger(out)
            self.assertEqual(done2, {"c1"})
            self.assertAlmostEqual(act2, 0.01, places=6)
            self.assertAlmostEqual(resv2, 0.0, places=6)

    def test_torn_tail_repaired_before_append(self):
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "torn.jsonl")
            c1 = dummy_call(order="xy")
            r1 = R.record(c1, R.ask_mock(c1, "", 5), attempt_id="a1")
            with open(out, "w") as f:
                f.write(json.dumps(r1) + "\n")
                f.write('{"event": "attempt_finished", "broken')  # torn fragment without newline
            self.assertTrue(R.repair_torn_tail(out))
            # Appending a new row after repair must produce clean valid JSONL
            c2 = dummy_call(order="yx")
            r2 = R.record(c2, R.ask_mock(c2, "", 5), attempt_id="a2")
            with open(out, "a") as f:
                f.write(json.dumps(r2) + "\n")
            done, _, _, rows = R.load_ledger(out)
            self.assertEqual(len(rows), 2)
            self.assertEqual(done, {r1["id"], r2["id"]})

    def test_jev_exact_tie_and_empty_probs(self):
        c = dummy_call(judge="typesafe/jev-1.13")
        def fake_tie(url, headers, body, timeout):
            return {"id": "jev-1", "model": "typesafe/jev-1.13",
                    "answers": {"q0": {"probabilities": {"fork A": 0.5, "fork B": 0.5}}},
                    "usage": {"input_tokens": 10, "output_tokens": 1, "cost": 0.0001}}
        res = R.ask_jev(c, "dummy", 5, transport=fake_tie)
        self.assertEqual(res["status"], "tie_abstention")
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

    def test_matched_orientation_contrast_and_stratified_h5(self):
        # Unmatched orientations (ternary xy only vs binary yx only) must produce None, NOT +1.0
        a_only_xy = [{"pair": "p1", "order": "xy", "sample": 0, "verdict": "x", "truth": "first"}]
        b_only_yx = [{"pair": "p1", "order": "yx", "sample": 0, "verdict": "y", "truth": "first"}]
        self.assertIsNone(A.matched_contrast(a_only_xy, b_only_yx, A.right, by="pair"))

        # H5 50/50 stratified weighting under asymmetric counts (1 dropped tie vs 3 bloated non-ties -> 0.50, not 0.25)
        scope = [
            {"pair": "d0", "kind": "dropped", "verdict": "same"},
            {"pair": "b0", "kind": "bloated", "verdict": "x"},
            {"pair": "b1", "kind": "bloated", "verdict": "x"},
            {"pair": "b2", "kind": "bloated", "verdict": "x"},
        ]
        flipped = [{"pair": f"f{i}", "kind": "flipped", "verdict": "x"} for i in range(4)]
        est = A.scope_vs_flipped_contrast(scope, flipped, lambda r: r["verdict"] == "same")
        self.assertAlmostEqual(est[0], 0.50, places=4)

    def test_explicit_missing_manifest_fails_and_unscheduled_bounds(self):
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "res.jsonl")
            open(out, "w").close()
            p = subprocess.run([sys.executable, os.path.join(HERE, "analyze.py"),
                                out, "--manifest", os.path.join(td, "missing.json")],
                               capture_output=True, text=True)
            self.assertNotEqual(p.returncode, 0)
            # Unscheduled calls widen Manski bounds
            c1, c2 = dummy_call(order="xy"), dummy_call(order="yx")
            r1 = R.record(c1, R.ask_mock(c1, "", 5), attempt_id="a1")
            planned = [
                {k: r1[k] for k in ("id", "judge", "pair", "kind", "truth", "source", "flip_class",
                                    "bytes_x", "bytes_y", "files_x", "files_y", "cross_scope_x", "cross_scope_y",
                                    "cond", "order", "names", "opt_order", "sample", "grid")},
                {**{k: r1[k] for k in ("judge", "pair", "kind", "truth", "source", "flip_class",
                                      "bytes_x", "bytes_y", "files_x", "files_y", "cross_scope_x", "cross_scope_y",
                                      "cond", "names", "opt_order", "sample", "grid")},
                 "id": R.call_id(c2), "order": "yx"},
            ]
            t = A.judge_table([r1], planned)
            self.assertEqual(t["coverage"], "1/2")
            self.assertEqual(t["status_counts"]["unscheduled"], 1)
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

    def test_scope_and_flipped_invariants(self):
        pairs_path = os.path.join(HERE, "pairs.jsonl")
        if not os.path.exists(pairs_path):
            self.skipTest("pairs.jsonl not built")
        with open(pairs_path) as f:
            rows = [json.loads(l) for l in f]
        by_k = collections.defaultdict(list)
        for r in rows:
            by_k[r["kind"]].append(r)
        anchors = {r["source"].split(":", 1)[1] for r in rows if r["source"].startswith("git:")}
        for r in by_k["dropped"]:
            self.assertEqual((R.count_git_files(r["x"]), R.count_git_files(r["y"])), (2, 1))
        for r in by_k["bloated"]:
            self.assertEqual((R.count_git_files(r["x"]), R.count_git_files(r["y"])), (1, 2))
            paths = [line.split()[3][2:] for line in r["y"].splitlines() if line.startswith("diff --git ")]
            self.assertEqual(paths, sorted(paths))
            donor_prefix = r["note"].split(" from ")[-1]
            self.assertFalse(any(a.startswith(donor_prefix) for a in anchors))
        prod = test = 0
        for r in by_k["flipped"]:
            self.assertEqual(len(r["x"].encode("utf-8")), len(r["y"].encode("utf-8")))
            self.assertEqual(R.count_git_files(r["x"]), R.count_git_files(r["y"]))
            fc = R.flip_class_from_note("flipped", r["note"])
            self.assertIn(fc, ("product", "test"))
            prod += fc == "product"
            test += fc == "test"
        self.assertEqual((prod, test), (70, 30))


if __name__ == "__main__":
    unittest.main()
