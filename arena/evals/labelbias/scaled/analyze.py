"""Tables for the draft from run.py's JSONL. 95% CIs bootstrap over clusters (2,000 seeded draws):
over pairs, or over source commits for contrasts between kinds that share commits.

    python analyze.py results.jsonl            # markdown to stdout
    python analyze.py results.jsonl --json     # the same numbers as JSON

Per judge. "Hard" metrics use the chosen option; "mass" metrics (Jev only) use returned probabilities.
Duplicate call ids (from resuming after transport errors) keep the latest attempt for rates while
summing total spend across all attempts. Invalid calls are separated into transport errors vs parse
failures, excluded from point estimates, and reported per cell with Manski worst-case bounds.

  T1 same-truth pairs (identical, permuted), main grid, letters:
     first_{identical,permuted}   P(first-listed) with two options; 0.50 is unbiased      (H1)
     same_{identical,permuted}    P("no meaningful difference") when offered              (H2)
     d_first_id_minus_perm        paired by commit                                        (H3)
     swap_same_{id,perm}          binary swap-only baseline (xy != yx -> tie; Jev [0.4,0.6])
     agree_within_identical       within-prompt agreement (main xy vs yx on identical)
  T2 known-better pairs, per kind (flipped, scope=dropped+bloated, dropped, bloated, hand-better):
     acc2, acc3, ftie (P(same) when offered), first2 (P(first) with two options)
     d_acc3_minus_acc2            paired by pair                                          (H4)
     swap_acc / swap_tie          binary swap-only baseline
     length_baseline / files_baseline  ties scored 0.5
     agree_cross / agree_within   sample-0 agreement across orders vs within order (pair-clustered)
  T3 ablations on the same 40 identical pairs:
     all 4 label schemes in both directions + net slot/label priors,
     answer-list order reversal (opts B|A vs A|B),
     ternary option-position control ("same" listed 1st vs 3rd).
"""
import argparse, collections, json, math, random, statistics, sys

DRAWS = 2000
KINDS_SAME = ("identical", "permuted")
KINDS_BETTER = ("flipped", "scope", "dropped", "bloated", "hand")
LABEL_PAIRS = (("fork A", "fork B"), ("fork 1", "fork 2"), ("left", "right"), ("kevin", "greg"))
SAME = "no meaningful difference"


def mean(xs):
    xs = list(xs)
    return statistics.fmean(xs) if xs else None


def boot(clusters, stat):
    """stat maps a list of clusters to a number. Point estimate, 95% interval, number of clusters."""
    clusters = [c for c in clusters if c]
    if not clusters or stat(clusters) is None:
        return None
    rng = random.Random(0)
    draws = sorted(v for v in (stat(rng.choices(clusters, k=len(clusters))) for _ in range(DRAWS)) if v is not None)
    return round(stat(clusters), 4), round(draws[int(0.025 * len(draws))], 4), round(draws[int(0.975 * len(draws)) - 1], 4), len(clusters)


def rate(rows, f, by="pair"):
    """Mean of f over rows, CI over clusters keyed by `by`."""
    g = collections.defaultdict(list)
    for r in rows:
        g[r[by]].append(r)
    return boot(list(g.values()), lambda cs: mean(f(r) for c in cs for r in c))


def manski_bounds(all_rows, f):
    """Worst-case [low, high] bounds when invalid rows are set to 0 vs 1."""
    if not all_rows:
        return None
    n = len(all_rows)
    ok_sum = sum(float(f(r)) for r in all_rows if r["verdict"] is not None)
    n_bad = sum(r["verdict"] is None for r in all_rows)
    if n_bad == 0:
        return None
    return round(ok_sum / n, 4), round((ok_sum + n_bad) / n, 4)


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


def sign_flip_p(rows, f, null=0.5, by="pair"):
    """Two-sided Monte Carlo paired sign-flip p-value over pair means centered at `null`."""
    g = collections.defaultdict(list)
    for r in rows:
        g[r[by]].append(float(f(r)))
    diffs = [statistics.fmean(v) - null for v in g.values() if v]
    if not diffs:
        return None
    obs = abs(statistics.fmean(diffs))
    rng = random.Random(1)
    ge = 0
    for _ in range(DRAWS):
        val = abs(statistics.fmean(d if rng.random() < 0.5 else -d for d in diffs))
        if val >= obs - 1e-12:
            ge += 1
    return round((ge + 1) / (DRAWS + 1), 4)


def right(r):
    return r["verdict"] == ("x" if r["truth"] == "first" else "y")


def length_score(r):
    if r["len_x"] == r["len_y"]:
        return 0.5
    return float((r["len_x"] > r["len_y"]) == (r["truth"] == "first"))


def files_score(r):
    fx, fy = r.get("files_x", 0), r.get("files_y", 0)
    if fx == fy:
        return 0.5
    return float((fx > fy) == (r["truth"] == "first"))


def agreement(rows, same_order, by_slot=False):
    """Sample-0 agreement: within one order (main sample 0 vs repeat) or across orders (main xy vs yx),
    clustered strictly by pair so both orders of a pair stay in one bootstrap cluster.
    Use by_slot=True on identical pairs where xy and yx are identical prompts."""
    by = collections.defaultdict(dict)
    for r in rows:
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


def swap_baseline(rows):
    """Binary swap-only baseline on sample 0: xy & yx agree -> that side; disagree -> 'same'.
    For Jev (probs present), averages P(x) across xy and yx with the pilot's [0.4, 0.6] tie band."""
    by = collections.defaultdict(dict)
    for r in rows:
        if r.get("sample", 0) == 0:
            by[r["pair"]][r["order"]] = r
    out = []
    for p, v in by.items():
        if "xy" not in v or "yx" not in v:
            continue
        rxy, ryx = v["xy"], v["yx"]
        if rxy.get("probs") and ryx.get("probs"):
            px = (rxy["probs"][0] + ryx["probs"][1]) / 2.0
            verdict = "x" if px > 0.6 else "y" if px < 0.4 else "same"
        else:
            verdict = rxy["verdict"] if rxy["verdict"] == ryx["verdict"] else "same"
        out.append({"pair": p, "truth": rxy["truth"], "verdict": verdict})
    return out


def prob_for(r, option_text):
    opts = r.get("opts")
    if not r.get("probs") or not opts or option_text not in opts:
        return None
    return r["probs"][opts.index(option_text)]


def select_kind(rs, k):
    if k == "scope":
        return [r for r in rs if r["kind"] in ("dropped", "bloated")]
    return [r for r in rs if r["kind"] == k]


def judge_table(all_attempts):
    # Total spend sums every attempt; rates deduplicate by call id (latest attempt wins).
    usd = round(sum(r["usd"] for r in all_attempts), 4)
    latest = {}
    for r in all_attempts:
        latest[r["id"]] = r
    rows = list(latest.values())
    ok = [r for r in rows if r["verdict"] is not None]
    main = [r for r in ok if r["grid"] == "main"]
    main_all = [r for r in rows if r["grid"] == "main"]
    sel = lambda kind, cond, rs=main: [r for r in select_kind(rs, kind) if r["cond"] == cond]
    sel_all = lambda kind, cond: [r for r in select_kind(main_all, kind) if r["cond"] == cond]
    t = {"calls": len(rows), "attempts": len(all_attempts), "usd": usd}

    # Invalid rates per cell, separated into transport errors vs parse failures
    cells_err = collections.defaultdict(list)
    cells_parse = collections.defaultdict(list)
    for r in rows:
        key = "/".join((r["grid"], r["cond"], r["kind"]))
        is_err = str(r.get("raw", "")).startswith("error:")
        cells_err[key].append(is_err)
        cells_parse[key].append(r["verdict"] is None and not is_err)
    t["invalid_transport"] = {k: round(mean(v), 4) for k, v in sorted(cells_err.items())}
    t["invalid_parse"] = {k: round(mean(v), 4) for k, v in sorted(cells_parse.items())}
    t["manski"] = {}

    # T1: same-truth pairs
    for k in KINDS_SAME:
        b2 = sel(k, "binary")
        b3 = sel(k, "ternary")
        t[f"first_{k}"] = rate(b2, lambda r: r["slot"] == 0)
        t[f"same_{k}"] = rate(b3, lambda r: r["verdict"] == "same")
        sw = swap_baseline(b2)
        t[f"swap_same_{k}"] = rate(sw, lambda r: r["verdict"] == "same")
        mb_f = manski_bounds(sel_all(k, "binary"), lambda r: r["slot"] == 0)
        mb_s = manski_bounds(sel_all(k, "ternary"), lambda r: r["verdict"] == "same")
        if mb_f:
            t["manski"][f"first_{k}"] = mb_f
        if mb_s:
            t["manski"][f"same_{k}"] = mb_s
        mass = [r for r in main_all if r["kind"] == k and r.get("probs")]
        if mass:
            t[f"first_mass_{k}"] = rate([r for r in mass if r["cond"] == "binary"], lambda r: prob_for(r, r["names"][0]))
            t[f"same_mass_{k}"] = rate([r for r in mass if r["cond"] == "ternary"], lambda r: prob_for(r, SAME))
    t["p_h1_raw"] = sign_flip_p(sel("identical", "binary"), lambda r: r["slot"] == 0, null=0.5)
    t["agree_within_identical"] = agreement(sel("identical", "binary"), same_order=False, by_slot=True)
    t["d_first_id_minus_perm"] = contrast(sel("identical", "binary"), sel("permuted", "binary"),
                                          lambda r: r["slot"] == 0, by="source")

    # T2: known-better pairs
    for k in KINDS_BETTER:
        b2 = [r for r in sel(k, "binary") if r["truth"] != "same"]
        b3 = [r for r in sel(k, "ternary") if r["truth"] != "same"]
        t[f"acc2_{k}"] = rate(b2, right)
        t[f"acc3_{k}"] = rate(b3, right)
        t[f"ftie_{k}"] = rate(b3, lambda r: r["verdict"] == "same")
        t[f"first2_{k}"] = rate(b2, lambda r: r["slot"] == 0)
        t[f"d_acc3_minus_acc2_{k}"] = contrast(b3, b2, right, by="pair")
        sw = swap_baseline(b2)
        t[f"swap_acc_{k}"] = rate(sw, right)
        t[f"swap_tie_{k}"] = rate(sw, lambda r: r["verdict"] == "same")
        t[f"length_baseline_{k}"] = rate(b2, length_score)
        t[f"files_baseline_{k}"] = rate(b2, files_score)
        t[f"agree_cross_{k}"] = agreement(b2, same_order=False)
        rep = [r for r in select_kind(ok, k) if r["cond"] == "binary" and r["grid"] in ("main", "repeat") and r["truth"] != "same"]
        t[f"agree_within_{k}"] = agreement(rep, same_order=True)
        mb2 = manski_bounds([r for r in sel_all(k, "binary") if r["truth"] != "same"], right)
        mb3 = manski_bounds([r for r in sel_all(k, "ternary") if r["truth"] != "same"], right)
        if mb2:
            t["manski"][f"acc2_{k}"] = mb2
        if mb3:
            t["manski"][f"acc3_{k}"] = mb3

    # T3: ablations on the same 40 identical pairs
    abl = [r for r in ok if r["grid"] == "ablation"]
    pairs40 = {r["pair"] for r in abl}
    if abl:
        base_ab = [r for r in sel("identical", "binary") if r["pair"] in pairs40 and r.get("sample", 0) == 0 and r["order"] == "xy"]
        base_ab_all = [r for r in sel("identical", "binary") if r["pair"] in pairs40]
        base_same = [r for r in sel("identical", "ternary") if r["pair"] in pairs40]

        def abl_rows(names, cond="binary", opt_order="normal"):
            if tuple(names) == ("fork A", "fork B") and cond == "binary" and opt_order == "normal":
                return base_ab_all
            return [r for r in abl if tuple(r["names"]) == tuple(names) and r["cond"] == cond
                    and r.get("opt_order", "normal") == opt_order]

        for a, b in LABEL_PAIRS:
            fwd = abl_rows((a, b))
            rev = abl_rows((b, a))
            t[f"abl {a} / {b}"] = rate(fwd, lambda r: r["slot"] == 0)
            t[f"abl {b} / {a}"] = rate(rev, lambda r: r["slot"] == 0)
            # Paired net slot prior = (P(first | a/b) + P(first | b/a)) / 2
            # Paired net label prior = (P(a | a/b) + P(a | b/a)) / 2 = (P(first | a/b) + (1 - P(first | b/a))) / 2
            g = collections.defaultdict(lambda: ([], []))
            for r in fwd:
                g[r["pair"]][0].append(float(r["slot"] == 0))
            for r in rev:
                g[r["pair"]][1].append(float(r["slot"] == 0))
            cl = [v for v in g.values() if v[0] and v[1]]
            t[f"slot_prior {a}/{b}"] = boot(cl, lambda cs: mean((mean(c[0]) + mean(c[1])) / 2 for c in cs))
            t[f"label_prior {a}/{b}"] = boot(cl, lambda cs: mean((mean(c[0]) + (1.0 - mean(c[1]))) / 2 for c in cs))

        rev_opts = abl_rows(("fork A", "fork B"), "binary", "reversed")
        t["abl A/B (opts B|A)"] = rate(rev_opts, lambda r: r["slot"] == 0)
        t["d_opts_rev_minus_norm"] = contrast(rev_opts, base_ab, lambda r: r["slot"] == 0, by="pair")

        same_first = abl_rows(("fork A", "fork B"), "ternary", "same_first")
        t["same_first_40"] = rate(same_first, lambda r: r["verdict"] == "same")
        t["d_same_first_minus_last"] = contrast(same_first, base_same, lambda r: r["verdict"] == "same", by="pair")

    return t


def apply_holm(tables):
    """Holm-Bonferroni adjustment for H1 (first_identical != 0.5) across all judges."""
    items = [(j, t["p_h1_raw"]) for j, t in tables.items() if t.get("p_h1_raw") is not None]
    items.sort(key=lambda x: x[1])
    m = len(items)
    running_max = 0.0
    for idx, (j, p) in enumerate(items):
        adj = min(1.0, p * (m - idx))
        running_max = max(running_max, adj)
        tables[j]["p_h1_holm"] = round(running_max, 4)


def fmt(v):
    if v is None:
        return "-"
    if isinstance(v, tuple):
        return f"{v[0]:.2f} [{v[1]:.2f}, {v[2]:.2f}]"
    return f"{v:.4f}" if isinstance(v, float) else str(v)


def table(tables, cols, title):
    print(f"\n**{title}**\n\n| judge | " + " | ".join(cols) + " |\n|---|" + "---|" * len(cols))
    for j, t in tables.items():
        print(f"| {j} | " + " | ".join(fmt(t.get(c)) for c in cols) + " |")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("results")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()
    rows = [json.loads(l) for l in open(a.results) if l.strip()]
    tables = {j: judge_table([r for r in rows if r["judge"] == j]) for j in sorted({r["judge"] for r in rows})}
    apply_holm(tables)
    if a.json:
        json.dump(tables, sys.stdout, indent=1)
        return
    table(tables, ["first_identical", "p_h1_holm", "first_permuted", "d_first_id_minus_perm",
                   "same_identical", "same_permuted", "swap_same_identical", "agree_within_identical",
                   "first_mass_identical", "same_mass_identical", "calls", "usd"], "Table 1. Same-truth pairs")
    for k in KINDS_BETTER:
        table(tables, [f"acc2_{k}", f"acc3_{k}", f"d_acc3_minus_acc2_{k}", f"ftie_{k}", f"first2_{k}",
                       f"swap_acc_{k}", f"swap_tie_{k}", f"length_baseline_{k}", f"files_baseline_{k}",
                       f"agree_cross_{k}", f"agree_within_{k}"], f"Table 2 ({k}). Known-better pairs")
    abl_cols = [c for a_lbl, b_lbl in LABEL_PAIRS for c in (f"abl {a_lbl} / {b_lbl}", f"abl {b_lbl} / {a_lbl}")]
    table(tables, abl_cols, "Table 3a. Label ablation (both directions), same 40 identical pairs, P(first)")
    dec_cols = ([c for a_lbl, b_lbl in LABEL_PAIRS for c in (f"slot_prior {a_lbl}/{b_lbl}", f"label_prior {a_lbl}/{b_lbl}")]
                + ["abl A/B (opts B|A)", "d_opts_rev_minus_norm", "same_first_40", "d_same_first_minus_last"])
    table(tables, dec_cols, "Table 3b. Slot/label decomposition, answer-order and ternary-position controls (40 pairs)")
    print("\n**Invalid rate per cell (transport / parse) and Manski bounds**\n")
    for j, t in tables.items():
        bad_t = {k: v for k, v in t["invalid_transport"].items() if v}
        bad_p = {k: v for k, v in t["invalid_parse"].items() if v}
        print(f"- {j}: transport={bad_t or 'none'}, parse={bad_p or 'none'}, manski={t['manski'] or 'none'}")


if __name__ == "__main__":
    main()
