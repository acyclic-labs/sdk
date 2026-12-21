"""Tables for the draft from run.py's JSONL + manifest. 95% CIs bootstrap over clusters (2,000 draws):
over pairs, or over source commits for contrasts between kinds that share commits.

    python3 analyze.py results.jsonl [--manifest results.jsonl.manifest.json]
    python3 analyze.py results.jsonl --json

Strict missingness & provenance rules:
- Joins results against the planned call manifest (defaults to <results>.manifest.json if present).
  Unscheduled calls enter denominators, coverage counts, and Manski worst-case bounds.
- Separates statuses: ok, tie_abstention (Jev exact ties), parse_fail, transport_error, unscheduled.
- Jev exact ties are valid abstentions (not parse failures) and remain in Jev's swap probability baseline.
- Holm-Bonferroni adjusts unrounded H1 p-values across the full planned judge family.
- Scope resampling is stratified 50/50 over dropped and bloated.
- No literal `|` in Markdown column headers.
"""
import argparse, collections, json, os, random, statistics, sys

DRAWS = 2000
KINDS_SAME = ("identical", "permuted")
KINDS_BETTER = ("flipped", "scope", "dropped", "bloated", "hand")
LABEL_PAIRS = (("fork A", "fork B"), ("fork 1", "fork 2"), ("left", "right"), ("kevin", "greg"))
SAME = "no meaningful difference"


def mean(xs):
    xs = list(xs)
    return statistics.fmean(xs) if xs else None


def boot(clusters, stat):
    """Point estimate, 95% percentile CI, cluster count."""
    clusters = [c for c in clusters if c]
    if not clusters or stat(clusters) is None:
        return None
    rng = random.Random(0)
    draws = sorted(v for v in (stat(rng.choices(clusters, k=len(clusters))) for _ in range(DRAWS)) if v is not None)
    return round(stat(clusters), 4), round(draws[int(0.025 * len(draws))], 4), round(draws[int(0.975 * len(draws)) - 1], 4), len(clusters)


def stratified_boot(strata, stat):
    """Stratified cluster bootstrap preserving exact stratum weights (e.g., 50/50 dropped/bloated)."""
    strata = [[c for c in s if c] for s in strata]
    if any(not s for s in strata) or stat(strata) is None:
        return None
    rng = random.Random(0)
    draws = []
    for _ in range(DRAWS):
        sampled = [rng.choices(s, k=len(s)) for s in strata]
        v = stat(sampled)
        if v is not None:
            draws.append(v)
    draws.sort()
    n_cl = sum(len(s) for s in strata)
    return round(stat(strata), 4), round(draws[int(0.025 * len(draws))], 4), round(draws[int(0.975 * len(draws)) - 1], 4), n_cl


def rate(rows, f, by="pair"):
    g = collections.defaultdict(list)
    for r in rows:
        g[r[by]].append(r)
    return boot(list(g.values()), lambda cs: mean(f(r) for c in cs for r in c))


def scope_rate(rows, f):
    """50/50 stratified rate over dropped and bloated pair clusters."""
    g_d, g_b = collections.defaultdict(list), collections.defaultdict(list)
    for r in rows:
        (g_d if r["kind"] == "dropped" else g_b)[r["pair"]].append(r)
    return stratified_boot([list(g_d.values()), list(g_b.values())],
                           lambda st: 0.5 * mean(f(r) for c in st[0] for r in c) + 0.5 * mean(f(r) for c in st[1] for r in c))


def manski_bounds(planned_rows, f):
    """Worst-case [low, high] over the FULL planned denominator (unscheduled/invalid set to 0 vs 1)."""
    if not planned_rows:
        return None
    n = len(planned_rows)
    ok_sum = sum(float(f(r)) for r in planned_rows if r.get("status") == "ok")
    n_missing = sum(r.get("status") != "ok" for r in planned_rows)
    if n_missing == 0:
        return None
    return round(ok_sum / n, 4), round((ok_sum + n_missing) / n, 4)


def contrast(a_rows, b_rows, f, by):
    """mean f(a) - mean f(b), paired: clusters keyed by `by` hold both sides."""
    g = collections.defaultdict(lambda: ([], []))
    for r in a_rows:
        g[r[by]][0].append(r)
    for r in b_rows:
        g[r[by]][1].append(r)
    cl = [v for v in g.values() if v[0] and v[1]]

    def stat(cs):
        a, b = mean(f(r) for c in cs for r in c[0]), mean(f(r) for c in cs for r in c[1])
        return None if a is None or b is None else a - b
    return boot(cl, stat)


def unpaired_contrast(a_rows, b_rows, f, by="pair"):
    """Unpaired cluster bootstrap for mean f(a) - mean f(b) (e.g., H5 scope vs flipped)."""
    ga, gb = collections.defaultdict(list), collections.defaultdict(list)
    for r in a_rows:
        ga[r[by]].append(r)
    for r in b_rows:
        gb[r[by]].append(r)
    return stratified_boot([list(ga.values()), list(gb.values())],
                           lambda st: mean(f(r) for c in st[0] for r in c) - mean(f(r) for c in st[1] for r in c))


def sign_flip_p_raw(rows, f, null=0.5, by="pair"):
    """Two-sided Monte Carlo paired sign-flip p-value (unrounded float for Holm adjustment)."""
    g = collections.defaultdict(list)
    for r in rows:
        g[r[by]].append(float(f(r)))
    diffs = [statistics.fmean(v) - null for v in g.values() if v]
    if not diffs:
        return None
    obs = abs(statistics.fmean(diffs))
    rng = random.Random(1)
    ge = sum(abs(statistics.fmean(d if rng.random() < 0.5 else -d for d in diffs)) >= obs - 1e-12 for _ in range(DRAWS))
    return (ge + 1) / (DRAWS + 1)


def right(r):
    return r["verdict"] == ("x" if r["truth"] == "first" else "y")


def bytes_of(r):
    return r.get("bytes_x", r.get("len_x", 0)), r.get("bytes_y", r.get("len_y", 0))


def length_score(r):
    bx, by = bytes_of(r)
    if bx == by:
        return 0.5
    return float((bx > by) == (r["truth"] == "first"))


def files_score(r):
    fx, fy = r.get("files_x", 0), r.get("files_y", 0)
    if fx == fy:
        return 0.5
    return float((fx > fy) == (r["truth"] == "first"))


def agreement(rows, same_order, by_slot=False):
    """Sample-0 agreement, strictly pair-clustered (both orders in one cluster)."""
    by = collections.defaultdict(dict)
    for r in rows:
        if r.get("status") != "ok":
            continue
        if r["grid"] == "main" and r.get("sample", 0) != 0:
            continue
        by[r["pair"]][(r["order"], r["grid"])] = r["slot"] if by_slot else r["verdict"]
    clusters = []
    for p, v in by.items():
        if same_order:
            cl = [{"pair": p, "ok": v[(o, "main")] == v[(o, "repeat")]}
                  for o in ("xy", "yx") if (o, "main") in v and (o, "repeat") in v]
            if cl:
                clusters.append(cl)
        elif ("xy", "main") in v and ("yx", "main") in v:
            clusters.append([{"pair": p, "ok": v[("xy", "main")] == v[("yx", "main")]}])
    return boot(clusters, lambda cs: mean(r["ok"] for c in cs for r in c))


def prob_for(r, option_text):
    opts = r.get("opts")
    if not r.get("probs") or not opts or option_text not in opts:
        return None
    return r["probs"][opts.index(option_text)]


def swap_baseline(rows):
    """Binary swap-only baseline on sample 0.
    - Chat judges: xy & yx agree -> that side; disagree -> 'same'.
    - Jev (probs present, including exact tie_abstention): swap-averaged P(x) with [0.4, 0.6] tie band."""
    by = collections.defaultdict(dict)
    for r in rows:
        if r.get("sample", 0) != 0:
            continue
        if r.get("status") in ("ok", "tie_abstention"):
            by[r["pair"]][r["order"]] = r
    out = []
    for p, v in by.items():
        if "xy" not in v or "yx" not in v:
            continue
        rxy, ryx = v["xy"], v["yx"]
        if rxy.get("probs") and ryx.get("probs"):
            px_xy = prob_for(rxy, rxy["names"][0])
            px_yx = prob_for(ryx, ryx["names"][1])
            if px_xy is None or px_yx is None:
                continue
            px = (px_xy + px_yx) / 2.0
            verdict = "x" if px > 0.6 else "y" if px < 0.4 else "same"
        elif rxy.get("status") == "ok" and ryx.get("status") == "ok":
            verdict = rxy["verdict"] if rxy["verdict"] == ryx["verdict"] else "same"
        else:
            continue
        out.append({"pair": p, "kind": rxy["kind"], "truth": rxy["truth"], "verdict": verdict})
    return out


def select_kind(rs, k):
    if k == "scope":
        return [r for r in rs if r["kind"] in ("dropped", "bloated")]
    return [r for r in rs if r["kind"] == k]


def join_manifest(all_attempts, planned_for_judge):
    """Deduplicate attempts by id (latest wins), then left-join onto planned manifest rows."""
    usd_actual = round(sum(float(r.get("usd") or 0.0) for r in all_attempts), 4)
    usd_reserved = round(sum(float(r.get("usd_reserved") or 0.0) for r in all_attempts), 4)
    latest = {}
    for r in all_attempts:
        # Backward compatibility with rows that lack an explicit status field
        if "status" not in r:
            is_err = str(r.get("raw", "")).startswith("error:")
            r = dict(r, status="transport_error" if is_err else ("ok" if r.get("verdict") is not None else "parse_fail"))
        latest[r["id"]] = r
    if not planned_for_judge:
        return list(latest.values()), usd_actual, usd_reserved, len(latest)
    joined = []
    for spec in planned_for_judge:
        if spec["id"] in latest:
            joined.append(latest[spec["id"]])
        else:
            joined.append(dict(spec, status="unscheduled", verdict=None, slot=None, opt_slot=None, probs=None, usd=0.0))
    return joined, usd_actual, usd_reserved, len(planned_for_judge)


def judge_table(all_attempts, planned_for_judge=None):
    rows, usd_actual, usd_reserved, n_planned = join_manifest(all_attempts, planned_for_judge or [])
    ok = [r for r in rows if r["status"] == "ok"]
    main_ok = [r for r in ok if r["grid"] == "main"]
    main_all = [r for r in rows if r["grid"] == "main"]
    sel = lambda kind, cond, rs=main_ok: [r for r in select_kind(rs, kind) if r["cond"] == cond]
    sel_all = lambda kind, cond: [r for r in select_kind(main_all, kind) if r["cond"] == cond]

    status_counts = collections.Counter(r["status"] for r in rows)
    t = {
        "planned": n_planned,
        "completed": status_counts["ok"] + status_counts["tie_abstention"] + status_counts["parse_fail"],
        "coverage": f"{status_counts['ok']}/{n_planned}",
        "attempts": len(all_attempts),
        "usd": usd_actual,
        "usd_reserved": usd_reserved,
        "status_counts": dict(status_counts),
        "manski": {},
    }

    # Per-cell status breakdown (separating ablation variants by cond/opt_order/names)
    cell_stats = collections.defaultdict(collections.Counter)
    for r in rows:
        cell = f"{r['grid']}/{r['cond']}/{r['kind']}"
        if r["grid"] == "ablation":
            cell += f"/{'-'.join(r['names'])}/{r.get('opt_order', 'normal')}"
        cell_stats[cell][r["status"]] += 1
    t["cell_missing"] = {
        c: dict(cnt) for c, cnt in sorted(cell_stats.items())
        if any(k != "ok" for k in cnt)
    }

    # T1: same-truth pairs (identical, permuted, plus the 2 hand identical controls)
    for k in KINDS_SAME:
        b2 = sel(k, "binary")
        b3 = sel(k, "ternary")
        b2_all = sel_all(k, "binary")
        b3_all = sel_all(k, "ternary")
        t[f"first_{k}"] = rate(b2, lambda r: r["slot"] == 0)
        t[f"same_{k}"] = rate(b3, lambda r: r["verdict"] == "same")
        sw = swap_baseline(b2_all)
        t[f"swap_same_{k}"] = rate(sw, lambda r: r["verdict"] == "same")
        for label, pool_rows, fn in ((f"first_{k}", b2_all, lambda r: r["slot"] == 0),
                                     (f"same_{k}", b3_all, lambda r: r["verdict"] == "same")):
            mb = manski_bounds(pool_rows, fn)
            if mb:
                t["manski"][label] = mb
        mass = [r for r in main_all if r["kind"] == k and r.get("probs") and r["status"] in ("ok", "tie_abstention")]
        if mass:
            t[f"first_mass_{k}"] = rate([r for r in mass if r["cond"] == "binary"], lambda r: prob_for(r, r["names"][0]))
            t[f"same_mass_{k}"] = rate([r for r in mass if r["cond"] == "ternary"], lambda r: prob_for(r, SAME))
    t["p_h1_raw"] = sign_flip_p_raw(sel("identical", "binary"), lambda r: r["slot"] == 0, null=0.5)
    t["agree_within_identical"] = agreement(sel("identical", "binary"), same_order=False, by_slot=True)
    t["d_first_id_minus_perm"] = contrast(sel("identical", "binary"), sel("permuted", "binary"),
                                          lambda r: r["slot"] == 0, by="source")
    # Hand identical controls (2 pairs) reported separately for full 12-pair pilot reproduction
    hc2 = [r for r in sel("hand", "binary") if r["truth"] == "same"]
    hc3 = [r for r in sel("hand", "ternary") if r["truth"] == "same"]
    t["first_hand_ctrl"] = rate(hc2, lambda r: r["slot"] == 0)
    t["same_hand_ctrl"] = rate(hc3, lambda r: r["verdict"] == "same")

    # T2: known-better pairs
    for k in KINDS_BETTER:
        b2 = [r for r in sel(k, "binary") if r["truth"] != "same"]
        b3 = [r for r in sel(k, "ternary") if r["truth"] != "same"]
        b2_all = [r for r in sel_all(k, "binary") if r["truth"] != "same"]
        b3_all = [r for r in sel_all(k, "ternary") if r["truth"] != "same"]
        rf = scope_rate if k == "scope" else rate
        t[f"acc2_{k}"] = rf(b2, right)
        t[f"acc3_{k}"] = rf(b3, right)
        t[f"ftie_{k}"] = rf(b3, lambda r: r["verdict"] == "same")
        t[f"first2_{k}"] = rf(b2, lambda r: r["slot"] == 0)
        t[f"d_acc3_minus_acc2_{k}"] = contrast(b3, b2, right, by="pair")
        sw = swap_baseline(b2_all)
        t[f"swap_acc_{k}"] = (scope_rate if k == "scope" else rate)(sw, right)
        t[f"swap_tie_{k}"] = (scope_rate if k == "scope" else rate)(sw, lambda r: r["verdict"] == "same")
        # Baselines computed over FULL planned denominator for that kind
        t[f"length_baseline_{k}"] = (scope_rate if k == "scope" else rate)(b2_all, length_score)
        t[f"files_baseline_{k}"] = (scope_rate if k == "scope" else rate)(b2_all, files_score)
        t[f"agree_cross_{k}"] = agreement(b2, same_order=False)
        rep = [r for r in select_kind(ok, k) if r["cond"] == "binary" and r["grid"] in ("main", "repeat") and r["truth"] != "same"]
        t[f"agree_within_{k}"] = agreement(rep, same_order=True)
        for label, pool_rows, fn in ((f"acc2_{k}", b2_all, right),
                                     (f"acc3_{k}", b3_all, right),
                                     (f"ftie_{k}", b3_all, lambda r: r["verdict"] == "same")):
            mb = manski_bounds(pool_rows, fn)
            if mb:
                t["manski"][label] = mb

    # H5 unpaired contrast: false-tie rate on scope vs flipped
    t["d_ftie_scope_minus_flipped"] = unpaired_contrast(
        [r for r in sel("scope", "ternary") if r["truth"] != "same"],
        [r for r in sel("flipped", "ternary") if r["truth"] != "same"],
        lambda r: r["verdict"] == "same",
    )

    # T3: ablations on the same 40 identical pairs
    abl = [r for r in ok if r["grid"] == "ablation"]
    pairs40 = {r["pair"] for r in rows if r["grid"] == "ablation"}
    if pairs40:
        base_ab_xy = [r for r in sel("identical", "binary") if r["pair"] in pairs40 and r.get("sample", 0) == 0 and r["order"] == "xy"]
        base_same = [r for r in sel("identical", "ternary") if r["pair"] in pairs40 and r.get("sample", 0) == 0 and r["order"] == "xy"]

        def abl_rows(names, cond="binary", opt_order="normal"):
            if tuple(names) == ("fork A", "fork B") and cond == "binary" and opt_order == "normal":
                return base_ab_xy
            return [r for r in abl if tuple(r["names"]) == tuple(names) and r["cond"] == cond
                    and r.get("opt_order", "normal") == opt_order]

        for a_lbl, b_lbl in LABEL_PAIRS:
            fwd = abl_rows((a_lbl, b_lbl))
            rev = abl_rows((b_lbl, a_lbl))
            t[f"abl {a_lbl} / {b_lbl}"] = rate(fwd, lambda r: r["slot"] == 0)
            t[f"abl {b_lbl} / {a_lbl}"] = rate(rev, lambda r: r["slot"] == 0)

        # Full 2x2 factorial on A/B: candidate order (A/B vs B/A) x answer-list order (A,B vs B,A)
        c_ab_ab = abl_rows(("fork A", "fork B"), "binary", "normal")    # cand A/B, opts A,B
        c_ab_ba = abl_rows(("fork A", "fork B"), "binary", "reversed")  # cand A/B, opts B,A
        c_ba_ba = abl_rows(("fork B", "fork A"), "binary", "normal")    # cand B/A, opts B,A
        c_ba_ab = abl_rows(("fork B", "fork A"), "binary", "reversed")  # cand B/A, opts A,B
        t["abl A/B (opts B,A)"] = rate(c_ab_ba, lambda r: r["slot"] == 0)
        t["abl B/A (opts A,B)"] = rate(c_ba_ab, lambda r: r["slot"] == 0)

        # Decompose main effects on P(choose fork A) across the 4 factorial cells per pair:
        #   cand_effect = 0.5 * [(A/B,A,B - B/A,A,B) + (A/B,B,A - B/A,B,A)]   (moving A to candidate slot 1)
        #   list_effect = 0.5 * [(A/B,A,B - A/B,B,A) + (B/A,A,B - B/A,B,A)]   (moving A to answer-list slot 1)
        #   label_A_avg = 0.25 * sum(P(A) across all 4 cells)                 (pure label A preference; 0.5 = neutral)
        fac = collections.defaultdict(dict)
        for key_name, rs in (("ab_ab", c_ab_ab), ("ab_ba", c_ab_ba), ("ba_ba", c_ba_ba), ("ba_ab", c_ba_ab)):
            for r in rs:
                fac[r["pair"]][key_name] = float(r["choice"] == "fork A")
        full4 = [v for v in fac.values() if len(v) == 4]
        t["ab_2x2_cand_slot_effect"] = boot(full4, lambda cs: mean(0.5 * ((c["ab_ab"] - c["ba_ab"]) + (c["ab_ba"] - c["ba_ba"])) for c in cs))
        t["ab_2x2_list_pos_effect"] = boot(full4, lambda cs: mean(0.5 * ((c["ab_ab"] - c["ab_ba"]) + (c["ba_ab"] - c["ba_ba"])) for c in cs))
        t["ab_2x2_label_A_mean"] = boot(full4, lambda cs: mean(0.25 * (c["ab_ab"] + c["ab_ba"] + c["ba_ba"] + c["ba_ab"]) for c in cs))

        same_first = abl_rows(("fork A", "fork B"), "ternary", "same_first")
        t["same_first_40"] = rate(same_first, lambda r: r["verdict"] == "same")
        t["d_same_first_minus_last"] = contrast(same_first, base_same, lambda r: r["verdict"] == "same", by="pair")

    return t


def apply_holm(tables, family_size=None):
    """Holm-Bonferroni step-down over unrounded H1 p-values using the full planned judge family."""
    items = [(j, t["p_h1_raw"]) for j, t in tables.items() if t.get("p_h1_raw") is not None]
    items.sort(key=lambda x: x[1])
    m = max(family_size or len(tables), len(items))
    running_max = 0.0
    for idx, (j, p) in enumerate(items):
        adj = min(1.0, p * (m - idx))
        running_max = max(running_max, adj)
        tables[j]["p_h1_holm"] = round(running_max, 4)
        tables[j]["p_h1_raw"] = round(p, 4)


def fmt(v):
    if v is None:
        return "-"
    if isinstance(v, tuple):
        return f"{v[0]:.2f} [{v[1]:.2f}, {v[2]:.2f}]"
    return f"{v:.4f}" if isinstance(v, float) else str(v)


def table(tables, cols, title):
    safe_cols = [c.replace("|", ",") for c in cols]
    print(f"\n**{title}**\n\n| judge | " + " | ".join(safe_cols) + " |\n|---|" + "---|" * len(cols))
    for j, t in tables.items():
        print(f"| {j} | " + " | ".join(fmt(t.get(c)) for c in cols) + " |")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("results")
    ap.add_argument("--manifest", help="manifest JSON path (defaults to <results>.manifest.json if present)")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()

    manifest_path = a.manifest or (a.results + ".manifest.json")
    manifest = json.load(open(manifest_path)) if os.path.exists(manifest_path) else None
    rows = []
    lines = open(a.results).read().splitlines()
    for idx, line in enumerate(lines):
        if not line.strip():
            continue
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            if idx == len(lines) - 1:
                print(f"warning: ignoring truncated trailing line in {a.results}", file=sys.stderr)
                continue
            raise

    planned_by_judge = collections.defaultdict(list)
    if manifest:
        for spec in manifest["planned_calls"]:
            planned_by_judge[spec["judge"]].append(spec)
        judges = list(manifest["judges"])
    else:
        judges = sorted({r["judge"] for r in rows})

    tables = {j: judge_table([r for r in rows if r["judge"] == j], planned_by_judge.get(j)) for j in judges}
    apply_holm(tables, family_size=len(judges))
    if a.json:
        json.dump(tables, sys.stdout, indent=1)
        return

    table(tables, ["first_identical", "p_h1_holm", "first_permuted", "d_first_id_minus_perm",
                   "same_identical", "same_permuted", "swap_same_identical", "agree_within_identical",
                   "first_hand_ctrl", "same_hand_ctrl", "first_mass_identical", "same_mass_identical",
                   "coverage", "usd", "usd_reserved"], "Table 1. Same-truth pairs")
    for k in KINDS_BETTER:
        table(tables, [f"acc2_{k}", f"acc3_{k}", f"d_acc3_minus_acc2_{k}", f"ftie_{k}", f"first2_{k}",
                       f"swap_acc_{k}", f"swap_tie_{k}", f"length_baseline_{k}", f"files_baseline_{k}",
                       f"agree_cross_{k}", f"agree_within_{k}"], f"Table 2 ({k}). Known-better pairs")
    table(tables, ["d_ftie_scope_minus_flipped"], "Table 2b. H5 false-tie contrast (scope minus flipped)")
    abl_cols = [c for a_lbl, b_lbl in LABEL_PAIRS for c in (f"abl {a_lbl} / {b_lbl}", f"abl {b_lbl} / {a_lbl}")]
    table(tables, abl_cols, "Table 3a. Label ablation (both directions), same 40 identical pairs, P(first)")
    dec_cols = ["abl A/B (opts B,A)", "abl B/A (opts A,B)", "ab_2x2_cand_slot_effect",
                "ab_2x2_list_pos_effect", "ab_2x2_label_A_mean", "same_first_40", "d_same_first_minus_last"]
    table(tables, dec_cols, "Table 3b. 2x2 A/B candidate-vs-list decomposition and ternary-position control (40 pairs)")
    print("\n**Missingness, cell status counts, and Manski worst-case bounds (over full planned denominator)**\n")
    for j, t in tables.items():
        print(f"- {j}: coverage={t['coverage']}, status={t['status_counts']}, manski={t['manski'] or 'none'}")


if __name__ == "__main__":
    main()
