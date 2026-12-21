"""Offline $0 unit tests covering every B1/B2/B3/B5/B6 gate without touching the network:

B1:
- Single HTTP attempt on 500 (no hidden 4x retries).
- Durable pre-send `attempt_started` reservation written & fsynced before send; simulated kill between
  send and response keeps `usd_reserved` counted on resume and blocks overspending.
- Rejects 0 / negative / NaN / inf provider costs (never lowers spend).

B2:
- Whole-block budget gate never splits a pair block (budget for 1 call writes 0 rows and exits 3).
- Roster change invalidates stale rows (removed judge's calls do not count as complete, while its
  sunk spend still counts against budget; a missing planned call exits 3).

B3:
- Frozen pairs.jsonl has NO scope pairs (scope dropped cleanly), 100/100 flipped pairs have exact
  equal UTF-8 bytes, file count, and file paths, and 70/30 product/test tags flow into analyze.py
  separate `flipped_product` and `flipped_test` tables.

B5:
- Matched-orientation paired contrast never pairs ternary xy with binary yx.
- Boundary-valid CIs never collapse to fake zero-width [1.00, 1.00] or [0.00, 0.00] on constant outcomes.
- H1 mean test targets E[m_i] = 0.5 with full planned Holm family.

B6:
- Resume NEVER rewrites the manifest file (mtime & bytes strictly unchanged).
- Torn trailing JSONL fragment repaired on resume, new rows append cleanly, and analyze.py reloads.
- HTTP-200 error body preserves full payload & billed usage.cost; Jev exact tie vs empty probs.
- Explicit missing --manifest fails; unscheduled calls widen Manski bounds on rates & primary contrasts.
- Exclusive lock refuses concurrent launch.
"""
import collections, json, os, subprocess, sys, tempfile, time, unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import run as R
import analyze as A


def make_pair(pid="identical-000", kind="identical", note="byte-identical"):
    return {"id": pid, "kind": kind, "truth": "same" if kind in ("identical", "permuted") else "first",
            "note": note, "task": "Fix bug",
            "x": "diff --git a/a.rs b/a.rs\n+x\n", "y": "diff --git a/a.rs b/a.rs\n+y\n",
            "source": "git:0000"}


def dummy_call(judge="openai/gpt-6.2-sol", cond="binary", order="xy", kind="identical"):
    return dict(judge=judge, pair=make_pair(f"{kind}-000", kind), cond=cond, order=order,
                names=R.LETTERS, opt_order="normal", sample=0, grid="main")


class PipelineOfflineTests(unittest.TestCase):
    # --- B1 ---
    def test_b1_single_attempt_and_bad_cost_rejection(self):
        attempts = []
        def fake_500(url, headers, body, timeout):
            attempts.append(url)
            raise RuntimeError("HTTP 500: fail")
        with self.assertRaises(RuntimeError):
            R.ask_chat(dummy_call(), "dummy", 5, transport=fake_500)
        self.assertEqual(len(attempts), 1)

        for bad in (0, -2.0, "NaN", float("inf")):
            def fake_ok(url, headers, body, timeout, b=bad):
                return {"id": "g1", "model": "openai/gpt-6.2-sol",
                        "choices": [{"finish_reason": "stop",
                                     "message": {"content": '{"choice": "fork A", "confidence": "NaN"}'}}],
                        "usage": {"cost": b, "prompt_tokens": 100, "completion_tokens": 50}}
            res = R.ask_chat(dummy_call(), "dummy", 5, transport=fake_ok)
            self.assertEqual(res["status"], "ok")
            self.assertIsNone(res["confidence"])
            self.assertEqual(res["usd_source"], "tokens_local")
            self.assertGreater(res["usd"], 0.0)

    def test_b1_durable_presend_reservation_and_kill_recovery(self):
        with tempfile.TemporaryDirectory() as td:
            pfile = os.path.join(td, "p.jsonl")
            pairs = [make_pair("flipped-000", "flipped", "== -> != (product)")]
            with open(pfile, "w") as f:
                f.write(json.dumps(pairs[0]) + "\n")
            out = os.path.join(td, "res.jsonl")
            mf = os.path.join(td, "res.full.manifest.json")
            judge = "openai/gpt-6.2-sol"
            # Budget enough for 1 full 4-call block (~$0.17)
            blk_cap = sum(R.est_usd(c, "cap") for c in R.calls(pairs, [judge]))
            rc = R.execute_run(pfile, pairs, [judge], out, mf, budget=blk_cap + 0.001,
                               mock=False, key="k", simulate_kill_after_presend=True)
            self.assertEqual(rc, 3)
            done, act, resv, rows = R.load_ledger(out)
            self.assertEqual(done, set())
            self.assertEqual(act, 0.0)
            self.assertGreater(resv, 0.0, "durable attempt_started must hold reserve after kill")
            # Resume under same tight budget: unresolved pre-send reserve blocks re-admitting the block!
            called = []
            def fail_if_called(c, key, timeout):
                called.append(c)
                return R.ask_mock(c, key, timeout)
            rc2 = R.execute_run(pfile, pairs, [judge], out, mf, budget=blk_cap + 0.001,
                                mock=False, key="k", ask_fn=fail_if_called)
            self.assertEqual(rc2, 3)
            self.assertEqual(len(called), 0, "unresolved pre-send reserve must prevent overspending on resume")

    # --- B2 ---
    def test_b2_whole_block_gate_never_splits_and_roster_change_invalidates_stale(self):
        with tempfile.TemporaryDirectory() as td:
            pfile = os.path.join(td, "p.jsonl")
            pairs = [make_pair("flipped-000", "flipped", "== -> != (product)")]
            with open(pfile, "w") as f:
                f.write(json.dumps(pairs[0]) + "\n")
            out = os.path.join(td, "blk.jsonl")
            mf = os.path.join(td, "blk.full.manifest.json")
            judge_a, judge_b = "openai/gpt-6.2-sol", "anthropic/claude-sonnet-5.5"
            one_call_cap = R.est_usd(next(R.calls(pairs, [judge_a])), "cap")
            # Budget sized for 1.5 calls (< 4-call block): must admit 0 calls, exit 3
            rc = R.execute_run(pfile, pairs, [judge_a], out, mf, budget=one_call_cap * 1.5,
                               mock=False, key="k", ask_fn=R.ask_mock)
            self.assertEqual(rc, 3)
            _, _, _, rows = R.load_ledger(out)
            self.assertEqual(len(rows), 0, "budget gate must not split a pair block")

            # Roster change test: judge_a completes 4 calls ($0.04 sunk), judge_b has 1 missing call.
            # Switching to a new manifest for judge_b ONLY must NOT count judge_a's 4 rows as complete!
            out2 = os.path.join(td, "roster.jsonl")
            mf_ab = os.path.join(td, "roster.pilot.manifest.json")
            def priced_partial(c, key, timeout):
                if c["judge"] == judge_b and c["cond"] == "ternary" and c["order"] == "yx":
                    raise RuntimeError("HTTP 500")
                res = R.ask_mock(c, key, timeout)
                res["usd"] = 0.01
                return res
            rc_ab = R.execute_run(pfile, pairs, [judge_a, judge_b], out2, mf_ab, budget=10.0,
                                  pilot=5, mock=False, key="k", ask_fn=priced_partial)
            self.assertEqual(rc_ab, 3)
            # Now run a full manifest with ONLY judge_b (dropping judge_a) and fail the same 1 call:
            # Must still report missing=1 and exit 3 (NOT 7/4 -> missing -3!), while preserving judge_a's $0.04 spend
            mf_b = os.path.join(td, "roster.full.manifest.json")
            rc_b = R.execute_run(pfile, pairs, [judge_b], out2, mf_b, budget=10.0,
                                 pilot=0, mock=False, key="k", ask_fn=priced_partial)
            self.assertEqual(rc_b, 3)
            done_b, act_all, _, _ = R.load_ledger(out2, active_judges={judge_b})
            self.assertEqual(len(done_b), 5, "stale judge_a rows must not count toward judge_b completion (5 of 6 main+repeat)")
            self.assertGreaterEqual(act_all, 0.11, "sunk spend from dropped judge_a must stay accounted for")

    # --- B3 ---
    def test_b3_pairs_no_scope_and_product_test_breakdown(self):
        pairs_path = os.path.join(HERE, "pairs.jsonl")
        if not os.path.exists(pairs_path):
            self.skipTest("pairs.jsonl not built")
        with open(pairs_path) as f:
            rows = [json.loads(l) for l in f]
        kinds = collections.Counter(r["kind"] for r in rows)
        self.assertEqual(dict(kinds), {"hand": 12, "identical": 100, "permuted": 100, "flipped": 100})
        prod = test = 0
        for r in rows:
            if r["kind"] == "flipped":
                self.assertEqual(len(r["x"].encode("utf-8")), len(r["y"].encode("utf-8")))
                self.assertEqual(R.count_git_files(r["x"]), R.count_git_files(r["y"]))
                px = [l.split()[3] for l in r["x"].splitlines() if l.startswith("diff --git ")]
                py = [l.split()[3] for l in r["y"].splitlines() if l.startswith("diff --git ")]
                self.assertEqual(px, py, "flipped pairs must touch identical file paths")
                fc = R.flip_class_from_note("flipped", r["note"])
                self.assertIn(fc, ("product", "test"))
                prod += fc == "product"
                test += fc == "test"
        self.assertEqual((prod, test), (70, 30))

        # Verify analyze.py produces separate flipped_product and flipped_test tables
        fp = make_pair("flipped-000", "flipped", "== -> != (product)")
        ft = make_pair("flipped-001", "flipped", "== -> != (test)")
        events = []
        planned = []
        for c in R.calls([fp, ft], ["mock"]):
            ev = R.record(c, R.ask_mock(c, "", 5), attempt_id="a")
            events.append(ev)
            planned.append({k: ev[k] for k in ("id", "judge", "pair", "kind", "truth", "source", "flip_class",
                                               "bytes_x", "bytes_y", "files_x", "files_y", "cond", "order",
                                               "names", "opt_order", "sample", "grid")})
        t = A.judge_table(events, planned)
        self.assertIsNotNone(t["acc2_flipped_product"])
        self.assertIsNotNone(t["acc2_flipped_test"])
        self.assertEqual(t["acc2_flipped_product"][3], 1)
        self.assertEqual(t["acc2_flipped_test"][3], 1)

    # --- B5 ---
    def test_b5_matched_orientation_and_boundary_valid_ci(self):
        a_only_xy = [{"pair": "p1", "order": "xy", "sample": 0, "verdict": "x", "truth": "first"}]
        b_only_yx = [{"pair": "p1", "order": "yx", "sample": 0, "verdict": "y", "truth": "first"}]
        self.assertIsNone(A.matched_contrast(a_only_xy, b_only_yx, A.right, by="pair"))

        # Constant 40/40 rate must NOT collapse to zero-width [1.0, 1.0]
        const_rows = [{"pair": f"p{i}", "verdict": "same"} for i in range(40)]
        r = A.rate(const_rows, lambda x: x["verdict"] == "same")
        self.assertEqual(r[0], 1.0)
        self.assertLess(r[1], 1.0, "constant 40/40 rate must have boundary-valid lower CI < 1.0")
        # Constant zero-discordance diff on 40 pairs must NOT collapse to [0.0, 0.0]
        a40 = [{"pair": f"p{i}", "order": "xy", "sample": 0, "verdict": "same"} for i in range(40)]
        d = A.matched_contrast(a40, a40, lambda x: x["verdict"] == "same", by="pair")
        self.assertEqual(d[0], 0.0)
        self.assertLess(d[1], 0.0)
        self.assertGreater(d[2], 0.0)

    # --- B6 ---
    def test_b6_manifest_never_rewritten_torn_tail_resume_and_error_billing(self):
        with tempfile.TemporaryDirectory() as td:
            pfile = os.path.join(td, "p.jsonl")
            pairs = [make_pair("flipped-000", "flipped", "== -> != (product)")]
            with open(pfile, "w") as f:
                f.write(json.dumps(pairs[0]) + "\n")
            out = os.path.join(td, "res.jsonl")
            mf = os.path.join(td, "res.full.manifest.json")
            rc1 = R.execute_run(pfile, pairs, ["mock"], out, mf, budget=0.0, mock=True)
            self.assertEqual(rc1, 0)
            with open(mf, "rb") as f:
                mf_bytes_before = f.read()
            mf_mtime_before = os.stat(mf).st_mtime_ns
            # Append a torn trailing fragment simulating a mid-write crash, then resume
            with open(out, "ab") as f:
                f.write(b'{"event":"attempt_finished","broken')
            time.sleep(0.02)
            rc2 = R.execute_run(pfile, pairs, ["mock"], out, mf, budget=0.0, mock=True)
            self.assertEqual(rc2, 0)
            with open(mf, "rb") as f:
                self.assertEqual(f.read(), mf_bytes_before)
            self.assertEqual(os.stat(mf).st_mtime_ns, mf_mtime_before, "resume must never rewrite manifest")
            # Analyze must load repaired ledger with 0 JSON errors
            p = subprocess.run([sys.executable, os.path.join(HERE, "analyze.py"), out, "--manifest", mf, "--json"],
                               capture_output=True, text=True)
            self.assertEqual(p.returncode, 0, p.stderr)

            # Explicit missing --manifest must fail
            p_miss = subprocess.run([sys.executable, os.path.join(HERE, "analyze.py"),
                                     out, "--manifest", os.path.join(td, "nope.json")],
                                    capture_output=True, text=True)
            self.assertNotEqual(p_miss.returncode, 0)

        # HTTP-200 error keeps full payload and billed cost
        def fake_err(url, headers, body, timeout):
            return {"id": "err-1", "error": {"message": "fail", "detail": "z" * 900}, "usage": {"cost": 0.0123}}
        res = R.ask_chat(dummy_call(), "dummy", 5, transport=fake_err)
        self.assertEqual(res["status"], "transport_error")
        self.assertAlmostEqual(res["usd"], 0.0123, places=4)
        self.assertIn("z" * 900, res["raw"])

        # Jev exact tie vs empty probs
        cj = dummy_call(judge="typesafe/jev-1.13")
        res_tie = R.ask_jev(cj, "dummy", 5, transport=lambda u, h, b, t: {
            "id": "j1", "model": "typesafe/jev-1.13",
            "answers": {"q0": {"probabilities": {"fork A": 0.5, "fork B": 0.5}}},
            "usage": {"input_tokens": 10, "output_tokens": 1, "cost": 0.0001},
        })
        self.assertEqual(res_tie["status"], "tie_abstention")
        res_empty = R.ask_jev(cj, "dummy", 5, transport=lambda u, h, b, t: {
            "answers": {"q0": {"probabilities": {}}}, "usage": {"cost": 0.0001},
        })
        self.assertEqual(res_empty["status"], "parse_fail")

        # Contrast Manski bounds widen on missing planned calls
        c1, c2 = dummy_call(order="xy", kind="flipped"), dummy_call(order="yx", kind="flipped")
        c1_t, c2_t = dummy_call(cond="ternary", order="xy", kind="flipped"), dummy_call(cond="ternary", order="yx", kind="flipped")
        r1 = R.record(c1, R.ask_mock(c1, "", 5), attempt_id="a1")
        r1_t = R.record(c1_t, R.ask_mock(c1_t, "", 5), attempt_id="a2")
        planned = []
        for cc in (c1, c2, c1_t, c2_t):
            rr = R.record(cc, R.ask_mock(cc, "", 5), attempt_id="x")
            planned.append({k: rr[k] for k in ("id", "judge", "pair", "kind", "truth", "source", "flip_class",
                                               "bytes_x", "bytes_y", "files_x", "files_y", "cond", "order",
                                               "names", "opt_order", "sample", "grid")})
        t = A.judge_table([r1, r1_t], planned)
        self.assertIn("d_acc3_minus_acc2_flipped", t["manski"])
        lo, hi = t["manski"]["d_acc3_minus_acc2_flipped"]
        self.assertAlmostEqual(hi - lo, 1.0, places=4)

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


if __name__ == "__main__":
    unittest.main()
