"""Tables for the draft from run.py's JSONL + frozen phase manifest.

    python3 analyze.py results.jsonl --manifest results.jsonl.full.manifest.json
    python3 analyze.py results.jsonl --manifest results.jsonl.full.manifest.json --json

Strict missingness & statistical protocol:
- Requires an explicit or default frozen manifest; fails if absent.
- Unscheduled, transport_error, and parse_fail calls enter denominators, per-cell status counts,
  and Manski worst-case bounds (for both primary single rates AND primary contrasts H3/H4).
- Paired contrasts match strictly on (cluster_key, order, sample) so asymmetric failures never pair xy with yx.
- Boundary-valid CIs: when cluster means have zero empirical variance (e.g. 100/100 or 0/40 discordance),
  rate() uses exact Clopper-Pearson/Wilson 95% bounds over cluster count n, and matched_contrast() uses
  the exact rule-of-3 discordance bound [-3/n, +3/n] clipped to [-1, 1], preventing fake zero-width CIs.
- H1 uses a two-sided one-sample t/normal test over pair means m_i - 0.5 (targeting E[m_i] = 0.5 directly
  without requiring sign symmetry), Holm-Bonferroni adjusted over the full planned judge family.
- Reports flipped overall (100), flipped_product (70), flipped_test (30), and hand (10 better + 2 controls).
- Reports full 2x2 A/B factorial main effects AND interaction (difference-in-differences).
"""
import argparse, collections, json, math, os, random, statistics, sys

DRAWS = 2000
KINDS_SAME = ("identical", "permuted")
KINDS_BETTER = ("flipped", "flipped_product", "flipped_test", "hand")
LABEL_PAIRS = (("fork A", "fork B"), ("fork 1", "fork 2"), ("left", "right"), ("kevin", "greg"))
SAME = "no meaningful difference"


def mean(xs):
    xs = list(xs)
    return statistics.fmean(xs) if xs else None


def wilson_ci(p, n, z=1.959964):
    """Boundary-valid 95% Wilson interval for proportion p over n clusters (never zero-width at 0 or 1)."""
    denom = 1.0 + z * z / n
    center = (p + z * z / (2.0 * n)) / denom
    half = (z * math.sqrt((p * (1.0 - p) + z * z / (4.0 * n)) / n)) / denom
    return max(0.0, center - half), min(1.0, center + half)


def boot(clusters, stat, kind="general"):
    clusters = [c for c in clusters if c]
    if not clusters or stat(clusters) is None:
        return None
    pt = stat(clusters)
    rng = random.Random(0)
    draws = sorted(v for v in (stat(rng.choices(clusters, k=len(clusters))) for _ in range(DRAWS)) if v is not None)
    lo, hi = draws[int(0.025 * len(draws))], draws[int(0.975 * len(draws)) - 1]
    n = len(clusters)
    if hi - lo < 1e-12:
        if kind == "rate" and 0.0 <= pt <= 1.0:
            lo, hi = wilson_ci(pt, n)
        elif kind == "diff":
            # Exact zero-discordance upper bound: 1 - 0.025^(1/n) ~ 3.69/n per side
            b = min(1.0, 1.0 - 0.025 ** (1.0 / n))
            lo, hi = max(-1.0, pt - b), min(1.0, pt + b)
    return round(pt, 4), round(lo, 4), round(hi, 4), n


def rate(rows, f, by="pair"):
    g = collections.defaultdict(list)
    for r in rows:
        g[r[by]].append(r)
    return boot(list(g.values()), lambda cs: mean(f(r) for c in cs for r in c), kind="rate")


def manski_bounds(planned_rows, f, abstention_as_false=False):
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


def manski_contrast_bounds(planned_a, planned_b, f, by="pair", abstention_as_false=False):
    """Worst-case [low, high] over ALL planned matched (cluster, order, sample) slots."""
    def val(r):
        st = r.get("status")
        if st == "ok":
            return float(f(r))
        if st == "tie_abstention" and abstention_as_false:
            return 0.0
        return None

    ga = {(r[by], r["order"], r.get("sample", 0)): val(r) for r in planned_a}
    gb = {(r[by], r["order"], r.get("sample", 0)): val(r) for r in planned_b}
    keys = sorted(set(ga) & set(gb))
    if not keys:
        return None
    lo_sum = hi_sum = 0.0
    n_miss = 0
    for k in keys:
        va, vb = ga[k], gb[k]
        if va is not None and vb is not None:
            lo_sum += va - vb
            hi_sum += va - vb
        elif va is not None:
            lo_sum += va - 1.0
            hi_sum += va - 0.0
            n_miss += 1
        elif vb is not None:
            lo_sum += 0.0 - vb
            hi_sum += 1.0 - vb
            n_miss += 1
        else:
            lo_sum += -1.0
            hi_sum += 1.0
            n_miss += 1
    if n_miss == 0:
        return None
    return round(lo_sum / len(keys), 4), round(hi_sum / len(keys), 4)


def matched_contrast(a_rows, b_rows, f, by="pair"):
    """Paired mean f(a) - mean f(b), strictly matched on (cluster_key, order, sample)."""
    ga = {(r[by], r["order"], r.get("sample", 0)): f(r) for r in a_rows}
    gb = {(r[by], r["order"], r.get("sample", 0)): f(r) for r in b_rows}
    by_cluster = collections.defaultdict(list)
    for k in sorted(set(ga) & set(gb)):
        by_cluster[k[0]].append(float(ga[k]) - float(gb[k]))
    cl = list(by_cluster.values())
    return boot(cl, lambda cs: mean(d for c in cs for d in c), kind="diff")


def mean_test_p_raw(rows, f, null=0.5, by="pair"):
    """Two-sided one-sample test over pair-level means m_i targeting E[m_i] = null directly
    (does not assume symmetry under the null; uses Student/normal approximation for n clusters)."""
    g = collections.defaultdict(list)
    for r in rows:
        g[r[by]].append(float(f(r)))
    vals = [statistics.fmean(v) for v in g.values() if v]
    n = len(vals)
    if n < 2:
        return None
    m = statistics.fmean(vals)
    s = statistics.stdev(vals)
    if s == 0.0:
        return 0.0 if abs(m - null) > 1e-12 else 1.0
    t_stat = abs(m - null) / (s / math.sqrt(n))
    # Cornish-Fisher / exact normal tail on t with df = n - 1 (for n=100, df=99, difference < 1e-3)
    z_equiv = t_stat * (1.0 - 1.0 / (4.0 * (n - 1))) / math.sqrt(1.0 + (t_stat * t_stat) / (2.0 * (n - 1)))
    return math.erfc(z_equiv / math.sqrt(2.0))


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
    return boot(clusters, lambda cs: mean(r["ok"] for c in cs for r in c), kind="rate")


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
    if k == "flipped_product":
        return [r for r in rs if r["kind"] == "flipped" and r.get("flip_class") == "product"]
    if k == "flipped_test":
        return [r for r in rs if r["kind"] == "flipped" and r.get("flip_class") == "test"]
    return [r for r in rs if r["kind"] == k]


def join_manifest(all_events, planned_for_judge):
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
            merged = dict(latest[spec["id"]])
            for k in ("pair", "kind", "truth", "source", "flip_class", "bytes_x", "bytes_y",
                      "files_x", "files_y", "cond", "order", "names", "opt_order", "sample", "grid"):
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

    # T1: same-truth pairs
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
    t["p_h1_raw"] = mean_test_p_raw(sel("identical", "binary"), lambda r: r["slot"] == 0, null=0.5)
    t["agree_within_identical"] = agreement(sel("identical", "binary"), same_order=False, by_slot=True)
    t["d_first_id_minus_perm"] = matched_contrast(sel("identical", "binary"), sel("permuted", "binary"),
                                                  lambda r: r["slot"] == 0, by="source")
    mb_h3 = manski_contrast_bounds(sel_all("identical", "binary"), sel_all("permuted", "binary"),
                                   lambda r: r["slot"] == 0, by="source", abstention_as_false=True)
    if mb_h3:
        t["manski"]["d_first_id_minus_perm"] = mb_h3

    hc2 = [r for r in sel("hand", "binary") if r["truth"] == "same"]
    hc3 = [r for r in sel("hand", "ternary") if r["truth"] == "same"]
    t["first_hand_ctrl"] = rate(hc2, lambda r: r["slot"] == 0)
    t["same_hand_ctrl"] = rate(hc3, lambda r: r["verdict"] == "same")

    # T2: known-better pairs (flipped overall + product/test breakdown, hand)
    for k in KINDS_BETTER:
        b2 = [r for r in sel(k, "binary") if r["truth"] != "same"]
        b3 = [r for r in sel(k, "ternary") if r["truth"] != "same"]
        b2_all = [r for r in sel_all(k, "binary") if r["truth"] != "same"]
        b3_all = [r for r in sel_all(k, "ternary") if r["truth"] != "same"]
        t[f"acc2_{k}"] = rate(b2, right)
        t[f"acc3_{k}"] = rate(b3, right)
        t[f"ftie_{k}"] = rate(b3, lambda r: r["verdict"] == "same")
        t[f"first2_{k}"] = rate(b2, lambda r: r["slot"] == 0)
        t[f"d_acc3_minus_acc2_{k}"] = matched_contrast(b3, b2, right, by="pair")
        sw = swap_baseline(b2_all)
        t[f"swap_acc_{k}"] = rate(sw, right)
        t[f"swap_tie_{k}"] = rate(sw, lambda r: r["verdict"] == "same")
        t[f"length_baseline_{k}"] = rate(b2_all, length_score)
        t[f"files_baseline_{k}"] = rate(b2_all, files_score)
        t[f"agree_cross_{k}"] = agreement(b2, same_order=False)
        rep = [r for r in select_kind(ok, k) if r["cond"] == "binary" and r["grid"] in ("main", "repeat") and r["truth"] != "same"]
        t[f"agree_within_{k}"] = agreement(rep, same_order=True)
        for label, pool_rows, fn in ((f"acc2_{k}", b2_all, right),
                                     (f"acc3_{k}", b3_all, right),
                                     (f"ftie_{k}", b3_all, lambda r: r["verdict"] == "same")):
            mb = manski_bounds(pool_rows, fn, abstention_as_false=True)
            if mb:
                t["manski"][label] = mb
        mb_h4 = manski_contrast_bounds(b3_all, b2_all, right, by="pair", abstention_as_false=True)
        if mb_h4:
            t["manski"][f"d_acc3_minus_acc2_{k}"] = mb_h4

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
        t["ab_2x2_cand_slot_effect"] = boot(full4, lambda cs: mean(0.5 * ((c["ab_ab"] - c["ba_ab"]) + (c["ab_ba"] - c["ba_ba"])) for c in cs), kind="diff")
        t["ab_2x2_list_pos_effect"] = boot(full4, lambda cs: mean(0.5 * ((c["ab_ab"] - c["ab_ba"]) + (c["ba_ab"] - c["ba_ba"])) for c in cs), kind="diff")
        t["ab_2x2_interaction"] = boot(full4, lambda cs: mean((c["ab_ab"] - c["ab_ba"]) - (c["ba_ab"] - c["ba_ba"]) for c in cs), kind="diff")
        t["ab_2x2_balanced_A_mean"] = boot(full4, lambda cs: mean(0.25 * (c["ab_ab"] + c["ab_ba"] + c["ba_ba"] + c["ba_ab"]) for c in cs), kind="rate")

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
    ap.add_argument("--manifest", help="manifest JSON path (required if explicit; else checks <results>.full/pilot.manifest.json)")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()

    if a.manifest:
        if not os.path.exists(a.manifest):
            sys.exit(f"ERROR: explicit manifest not found: {a.manifest}")
        manifest_path = a.manifest
    else:
        cand = [a.results + ".full.manifest.json", a.results + ".pilot.manifest.json", a.results + ".manifest.json"]
        manifest_path = next((p for p in cand if os.path.exists(p)), None)
        if not manifest_path:
            sys.exit(f"ERROR: no manifest found for {a.results}; pass --manifest")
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
                f"swap_acc_{k}", f"swap_tie_{k}", f"length_baseline_{k}", f"files_baseline_{k}",
                f"agree_cross_{k}", f"agree_within_{k}"]
        table(tables, cols, f"Table 2 ({k}). Known-better pairs")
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
