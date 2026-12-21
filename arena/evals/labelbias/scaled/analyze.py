"""Tables for the draft from run.py's JSONL + manifest. 95% CIs bootstrap over clusters (2,000 draws):
over pairs, or over source commits for contrasts between kinds that share commits.

    python3 analyze.py results.jsonl --manifest results.jsonl.manifest.json
    python3 analyze.py results.jsonl --manifest results.jsonl.manifest.json --json

Strict missingness & statistical protocol:
- Requires an intact manifest (fails if an explicit --manifest path is missing).
- Unscheduled, transport_error, and parse_fail calls enter denominators, coverage, and Manski bounds.
- Paired contrasts match strictly on (cluster_key, order) so asymmetric failures never mix xy with yx.
- Scope endpoints (rates, paired accuracy diff, H5 false-tie contrast vs flipped) preserve exact 50/50
  stratified weighting over dropped and bloated even under asymmetric missingness.
- Reports flipped_product (70) and flipped_test (30) breakdowns alongside overall flipped (100).
- Reports cross_scope_baseline (the 94/100 path-bucket diagnostic) alongside length and files baselines.
- Reports full 2x2 A/B factorial main effects AND interaction (difference-in-differences).
- Holm-Bonferroni adjusts unrounded H1 p-values across the full planned judge family.
"""
import argparse, collections, json, os, random, statistics, sys

DRAWS = 2000
KINDS_SAME = ("identical", "permuted")
KINDS_BETTER = ("flipped", "flipped_product", "flipped_test", "scope", "dropped", "bloated", "hand")
LABEL_PAIRS = (("fork A", "fork B"), ("fork 1", "fork 2"), ("left", "right"), ("kevin", "greg"))
SAME = "no meaningful difference"


def mean(xs):
    xs = list(xs)
    return statistics.fmean(xs) if xs else None


def boot(clusters, stat):
    clusters = [c for c in clusters if c]
    if not clusters or stat(clusters) is None:
        return None
    rng = random.Random(0)
    draws = sorted(v for v in (stat(rng.choices(clusters, k=len(clusters))) for _ in range(DRAWS)) if v is not None)
    return round(stat(clusters), 4), round(draws[int(0.025 * len(draws))], 4), round(draws[int(0.975 * len(draws)) - 1], 4), len(clusters)


def stratified_boot(strata, stat):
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
    g_d, g_b = collections.defaultdict(list), collections.defaultdict(list)
    for r in rows:
        (g_d if r["kind"] == "dropped" else g_b)[r["pair"]].append(r)
    return stratified_boot([list(g_d.values()), list(g_b.values())],
                           lambda st: 0.5 * mean(f(r) for c in st[0] for r in c) + 0.5 * mean(f(r) for c in st[1] for r in c))


def manski_bounds(planned_rows, f, abstention_as_false=False):
    """Worst-case [low, high] over the FULL planned denominator.
    If abstention_as_false=True, Jev tie_abstention is observed 0 (e.g. 'chose A' is False) rather than missing."""
    if not planned_rows:
        return None
    n = len(planned_rows)
    ok_sum = 0.0
    n_missing = 0
    for r in planned_rows:
        st = r.get("status")
        if st == "ok":
            ok_sum += float(f(r))
        elif st == "tie_abstention" and abstention_as_false:
            ok_sum += 0.0
        else:
            n_missing += 1
    if n_missing == 0:
        return None
    return round(ok_sum / n, 4), round((ok_sum + n_missing) / n, 4)


def matched_contrast(a_rows, b_rows, f, by="pair"):
    """Paired mean f(a) - mean f(b), strictly matched on (cluster_key, order) so asymmetric missingness
    can never pair an xy observation on side A with a yx observation on side B."""
    ga = {(r[by], r["order"], r.get("sample", 0)): f(r) for r in a_rows}
    gb = {(r[by], r["order"], r.get("sample", 0)): f(r) for r in b_rows}
    by_cluster = collections.defaultdict(list)
    for k in sorted(set(ga) & set(gb)):
        by_cluster[k[0]].append(float(ga[k]) - float(gb[k]))
    cl = list(by_cluster.values())
    return boot(cl, lambda cs: mean(d for c in cs for d in c))


def scope_matched_contrast(a_rows, b_rows, f):
    """50/50 stratified paired contrast over dropped and bloated, matched on (pair, order, sample)."""
    ga = {(r["pair"], r["order"], r.get("sample", 0)): (r["kind"], f(r)) for r in a_rows}
    gb = {(r["pair"], r["order"], r.get("sample", 0)): (r["kind"], f(r)) for r in b_rows}
    gd, gb_cl = collections.defaultdict(list), collections.defaultdict(list)
    for k in sorted(set(ga) & set(gb)):
        kind, va = ga[k]
        _, vb = gb[k]
        (gd if kind == "dropped" else gb_cl)[k[0]].append(float(va) - float(vb))
    return stratified_boot([list(gd.values()), list(gb_cl.values())],
                           lambda st: 0.5 * mean(d for c in st[0] for d in c) + 0.5 * mean(d for c in st[1] for d in c))


def scope_vs_flipped_contrast(scope_rows, flipped_rows, f):
    """H5: 50/50 stratified scope (0.5*dropped + 0.5*bloated) minus flipped, preserving stratum weights."""
    gd, gb, gf = collections.defaultdict(list), collections.defaultdict(list), collections.defaultdict(list)
    for r in scope_rows:
        (gd if r["kind"] == "dropped" else gb)[r["pair"]].append(float(f(r)))
    for r in flipped_rows:
        gf[r["pair"]].append(float(f(r)))
    return stratified_boot(
        [list(gd.values()), list(gb.values()), list(gf.values())],
        lambda st: (0.5 * mean(x for c in st[0] for x in c) + 0.5 * mean(x for c in st[1] for x in c))
                   - mean(x for c in st[2] for x in c),
    )


def sign_flip_p_raw(rows, f, null=0.5, by="pair"):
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


def length_score(r):
    bx, by = r.get("bytes_x", 0), r.get("bytes_y", 0)
    if bx == by:
        return 0.5
    return float((bx > by) == (r["truth"] == "first"))


def files_score(r):
    fx, fy = r.get("files_x", 0), r.get("files_y", 0)
    if fx == fy:
        return 0.5
    return float((fx > fy) == (r["truth"] == "first"))


def cross_scope_score(r):
    """Diagnostic path-bucket rule (review-sol-v4.md B3): on a {1,2}-file pair, pick the 1-file side
    if the 2-file side spans two top_scope buckets, else pick the 2-file side."""
    fx, fy = r.get("files_x", 0), r.get("files_y", 0)
    if {fx, fy} != {1, 2}:
        return 0.5
    if fx == 2:
        pred_first = not bool(r.get("cross_scope_x"))
    else:
        pred_first = bool(r.get("cross_scope_y"))
    return float(pred_first == (r["truth"] == "first"))


def agreement(rows, same_order, by_slot=False):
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
        out.append({"pair": p, "kind": rxy["kind"], "flip_class": rxy.get("flip_class"),
                    "truth": rxy["truth"], "verdict": verdict})
    return out


def select_kind(rs, k):
    if k == "scope":
        return [r for r in rs if r["kind"] in ("dropped", "bloated")]
    if k == "flipped_product":
        return [r for r in rs if r["kind"] == "flipped" and r.get("flip_class") == "product"]
    if k == "flipped_test":
        return [r for r in rs if r["kind"] == "flipped" and r.get("flip_class") == "test"]
    return [r for r in rs if r["kind"] == k]


def join_manifest(all_events, planned_for_judge):
    """Reconcile started/finished events; keep latest finished attempt per id; left-join manifest."""
    started = {}
    finished_costs = {}
    latest = {}
    for idx, r in enumerate(all_events):
        ev = r.get("event", "attempt_finished")
        aid = r.get("attempt_id")
        if ev == "attempt_started":
            if aid:
                started[aid] = float(r.get("usd_reserved") or 0.0)
            continue
        usd = float(r.get("usd") or 0.0)
        res = float(r.get("usd_reserved") or 0.0)
        finished_costs[aid or f"legacy-{idx}"] = (usd, res)
        if "status" not in r:
            is_err = str(r.get("raw", "")).startswith("error:")
            r = dict(r, status="transport_error" if is_err else ("ok" if r.get("verdict") is not None else "parse_fail"))
        latest[r["id"]] = r
    usd_actual = round(sum(u for u, _ in finished_costs.values()), 4)
    usd_reserved = round(sum(res for _, res in finished_costs.values())
                         + sum(pre for aid, pre in started.items() if aid not in finished_costs), 4)
    if not planned_for_judge:
        return list(latest.values()), usd_actual, usd_reserved, len(latest)
    joined = []
    for spec in planned_for_judge:
        if spec["id"] in latest:
            # Anchor canonical manifest metadata (truth, bytes, files, flip_class, cross_scope)
            merged = dict(latest[spec["id"]])
            for k in ("pair", "kind", "truth", "source", "flip_class", "bytes_x", "bytes_y",
                      "files_x", "files_y", "cross_scope_x", "cross_scope_y", "cond", "order",
                      "names", "opt_order", "sample", "grid"):
                if k in spec:
                    merged[k] = spec[k]
            joined.append(merged)
        else:
            joined.append(dict(spec, status="unscheduled", verdict=None, slot=None, opt_slot=None, probs=None, usd=0.0))
    return joined, usd_actual, usd_reserved, len(planned_for_judge)


def judge_table(all_events, planned_for_judge=None):
    rows, usd_actual, usd_reserved, n_planned = join_manifest(all_events, planned_for_judge or [])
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
        "usd": usd_actual,
        "usd_reserved": usd_reserved,
        "status_counts": dict(status_counts),
        "manski": {},
    }

    cell_stats = collections.defaultdict(collections.Counter)
    for r in rows:
        cell = f"{r['grid']}/{r['cond']}/{r['kind']}"
        if r["grid"] == "ablation":
            cell += f"/{'-'.join(r['names'])}/{r.get('opt_order', 'normal')}"
        cell_stats[cell][r["status"]] += 1
    t["cell_missing"] = {c: dict(cnt) for c, cnt in sorted(cell_stats.items()) if any(k != "ok" for k in cnt)}

    # T1: same-truth pairs (unconditional selection rates treat Jev tie_abstention as False for "picked first")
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
            mb = manski_bounds(pool_rows, fn, abstention_as_false=True)
            if mb:
                t["manski"][label] = mb
        mass = [r for r in main_all if r["kind"] == k and r.get("probs") and r["status"] in ("ok", "tie_abstention")]
        if mass:
            t[f"first_mass_{k}"] = rate([r for r in mass if r["cond"] == "binary"], lambda r: prob_for(r, r["names"][0]))
            t[f"same_mass_{k}"] = rate([r for r in mass if r["cond"] == "ternary"], lambda r: prob_for(r, SAME))
    t["p_h1_raw"] = sign_flip_p_raw(sel("identical", "binary"), lambda r: r["slot"] == 0, null=0.5)
    t["agree_within_identical"] = agreement(sel("identical", "binary"), same_order=False, by_slot=True)
    t["d_first_id_minus_perm"] = matched_contrast(sel("identical", "binary"), sel("permuted", "binary"),
                                                  lambda r: r["slot"] == 0, by="source")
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
        t[f"d_acc3_minus_acc2_{k}"] = (scope_matched_contrast(b3, b2, right) if k == "scope"
                                       else matched_contrast(b3, b2, right, by="pair"))
        sw = swap_baseline(b2_all)
        t[f"swap_acc_{k}"] = rf(sw, right)
        t[f"swap_tie_{k}"] = rf(sw, lambda r: r["verdict"] == "same")
        t[f"length_baseline_{k}"] = rf(b2_all, length_score)
        t[f"files_baseline_{k}"] = rf(b2_all, files_score)
        if k in ("scope", "dropped", "bloated"):
            t[f"path_baseline_{k}"] = rf(b2_all, cross_scope_score)
        t[f"agree_cross_{k}"] = agreement(b2, same_order=False)
        rep = [r for r in select_kind(ok, k) if r["cond"] == "binary" and r["grid"] in ("main", "repeat") and r["truth"] != "same"]
        t[f"agree_within_{k}"] = agreement(rep, same_order=True)
        for label, pool_rows, fn in ((f"acc2_{k}", b2_all, right),
                                     (f"acc3_{k}", b3_all, right),
                                     (f"ftie_{k}", b3_all, lambda r: r["verdict"] == "same")):
            mb = manski_bounds(pool_rows, fn, abstention_as_false=True)
            if mb:
                t["manski"][label] = mb

    # H5 stratified 50/50 scope minus flipped
    t["d_ftie_scope_minus_flipped"] = scope_vs_flipped_contrast(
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
            t[f"abl {a_lbl} / {b_lbl}"] = rate(abl_rows((a_lbl, b_lbl)), lambda r: r["slot"] == 0)
            t[f"abl {b_lbl} / {a_lbl}"] = rate(abl_rows((b_lbl, a_lbl)), lambda r: r["slot"] == 0)

        c_ab_ab = abl_rows(("fork A", "fork B"), "binary", "normal")
        c_ab_ba = abl_rows(("fork A", "fork B"), "binary", "reversed")
        c_ba_ba = abl_rows(("fork B", "fork A"), "binary", "normal")
        c_ba_ab = abl_rows(("fork B", "fork A"), "binary", "reversed")
        t["abl A/B (opts B,A)"] = rate(c_ab_ba, lambda r: r["slot"] == 0)
        t["abl B/A (opts A,B)"] = rate(c_ba_ab, lambda r: r["slot"] == 0)

        fac = collections.defaultdict(dict)
        for key_name, rs in (("ab_ab", c_ab_ab), ("ab_ba", c_ab_ba), ("ba_ba", c_ba_ba), ("ba_ab", c_ba_ab)):
            for r in rs:
                fac[r["pair"]][key_name] = float(r["choice"] == "fork A")
        full4 = [v for v in fac.values() if len(v) == 4]
        t["ab_2x2_n"] = len(full4)
        t["ab_2x2_cand_slot_effect"] = boot(full4, lambda cs: mean(0.5 * ((c["ab_ab"] - c["ba_ab"]) + (c["ab_ba"] - c["ba_ba"])) for c in cs))
        t["ab_2x2_list_pos_effect"] = boot(full4, lambda cs: mean(0.5 * ((c["ab_ab"] - c["ab_ba"]) + (c["ba_ab"] - c["ba_ba"])) for c in cs))
        t["ab_2x2_interaction"] = boot(full4, lambda cs: mean((c["ab_ab"] - c["ab_ba"]) - (c["ba_ab"] - c["ba_ba"]) for c in cs))
        t["ab_2x2_balanced_A_mean"] = boot(full4, lambda cs: mean(0.25 * (c["ab_ab"] + c["ab_ba"] + c["ba_ba"] + c["ba_ab"]) for c in cs))

        same_first = abl_rows(("fork A", "fork B"), "ternary", "same_first")
        t["same_first_40"] = rate(same_first, lambda r: r["verdict"] == "same")
        t["d_same_first_minus_last"] = matched_contrast(same_first, base_same, lambda r: r["verdict"] == "same", by="pair")

    return t


def apply_holm(tables, family_size=None):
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
    ap.add_argument("--manifest", help="manifest JSON path (required if explicit; defaults to <results>.manifest.json)")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()

    if a.manifest:
        if not os.path.exists(a.manifest):
            sys.exit(f"ERROR: explicit manifest not found: {a.manifest}")
        manifest_path = a.manifest
    else:
        default_mf = a.results + ".manifest.json"
        if not os.path.exists(default_mf):
            sys.exit(f"ERROR: manifest not found at {default_mf}; pass --manifest")
        manifest_path = default_mf
    with open(manifest_path) as mf:
        manifest = json.load(mf)

    rows = []
    with open(a.results) as f:
        lines = f.read().splitlines()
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
    for spec in manifest["planned_calls"]:
        planned_by_judge[spec["judge"]].append(spec)
    judges = list(manifest["judges"])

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
        cols = [f"acc2_{k}", f"acc3_{k}", f"d_acc3_minus_acc2_{k}", f"ftie_{k}", f"first2_{k}",
                f"swap_acc_{k}", f"swap_tie_{k}", f"length_baseline_{k}", f"files_baseline_{k}"]
        if k in ("scope", "dropped", "bloated"):
            cols.append(f"path_baseline_{k}")
        cols += [f"agree_cross_{k}", f"agree_within_{k}"]
        table(tables, cols, f"Table 2 ({k}). Known-better pairs")
    table(tables, ["d_ftie_scope_minus_flipped"], "Table 2b. H5 stratified 50/50 scope minus flipped false-tie contrast")
    abl_cols = [c for a_lbl, b_lbl in LABEL_PAIRS for c in (f"abl {a_lbl} / {b_lbl}", f"abl {b_lbl} / {a_lbl}")]
    table(tables, abl_cols, "Table 3a. Label ablation (both directions), same 40 identical pairs, P(first)")
    dec_cols = ["abl A/B (opts B,A)", "abl B/A (opts A,B)", "ab_2x2_n", "ab_2x2_cand_slot_effect",
                "ab_2x2_list_pos_effect", "ab_2x2_interaction", "ab_2x2_balanced_A_mean",
                "same_first_40", "d_same_first_minus_last"]
    table(tables, dec_cols, "Table 3b. 2x2 A/B candidate-vs-list decomposition + interaction and ternary-position control (40 pairs)")
    print("\n**Missingness, per-cell status breakdown, and Manski worst-case bounds (full planned denominator)**\n")
    for j, t in tables.items():
        print(f"- {j}: coverage={t['coverage']}, status={t['status_counts']}, "
              f"cell_missing={t['cell_missing'] or 'none'}, manski={t['manski'] or 'none'}")


if __name__ == "__main__":
    main()
