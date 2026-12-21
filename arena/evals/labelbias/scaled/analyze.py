"""Tables for the draft from run.py's JSONL. 95% CIs bootstrap over clusters (2,000 seeded draws):
over pairs, or over source commits for contrasts between kinds that share commits.

    python analyze.py results.jsonl            # markdown to stdout
    python analyze.py results.jsonl --json     # the same numbers as JSON

Per judge. "Hard" metrics use the chosen option; "mass" metrics (Jev only) use returned probabilities.
Invalid calls (no parseable choice, or an error) are excluded from rates and reported per cell.

  T1 same-truth pairs (identical, permuted), main grid, letters:
     first_{identical,permuted}   P(first-listed) with two options; 0.50 is unbiased      (H1)
     same_{identical,permuted}    P("no meaningful difference") when offered              (H2)
     d_first_id_minus_perm        paired by commit                                         (H3)
  T2 known-better pairs, per kind (flipped, dropped, hand-better):
     acc2, acc3, ftie (P(same) when offered), first2 (P(first) with two options)
     d_acc3_minus_acc2            paired by pair                                           (H4)
     length_baseline              accuracy of "pick the longer diff"
     agree_cross / agree_within   verdict agreement across orders vs within an order (repeat grid)
  T3 ablation on the same 40 identical pairs: P(first) for fork A/B (main grid) and each scheme.
"""
import argparse, collections, json, random, statistics, sys

DRAWS = 2000
KINDS_SAME = ("identical", "permuted")
KINDS_BETTER = ("flipped", "dropped", "hand")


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


def right(r):
    return r["verdict"] == ("x" if r["truth"] == "first" else "y")


def agreement(rows, same_order):
    """Share of pairs whose two sample-0/sample-k verdicts agree: within one order, or across the two orders."""
    by = collections.defaultdict(dict)
    for r in rows:
        by[r["pair"]][(r["order"], r["grid"])] = r["verdict"]
    out = []
    for p, v in by.items():
        if same_order:
            for o in ("xy", "yx"):
                if (o, "main") in v and (o, "repeat") in v:
                    out.append([{"pair": p, "ok": v[(o, "main")] == v[(o, "repeat")]}])
        elif ("xy", "main") in v and ("yx", "main") in v:
            out.append([{"pair": p, "ok": v[("xy", "main")] == v[("yx", "main")]}])
    return boot(out, lambda cs: mean(r["ok"] for c in cs for r in c))


def judge_table(rows):
    ok = [r for r in rows if r["verdict"] is not None]
    main = [r for r in ok if r["grid"] == "main"]
    sel = lambda kind, cond, rs=main: [r for r in rs if r["kind"] == kind and r["cond"] == cond]
    t = {"calls": len(rows), "usd": round(sum(r["usd"] for r in rows), 4)}
    # invalid rate per cell
    cells = collections.defaultdict(list)
    for r in rows:
        cells[(r["grid"], r["cond"], r["kind"])].append(r["verdict"] is None)
    t["invalid"] = {"/".join(k): round(mean(v), 4) for k, v in sorted(cells.items())}
    # T1
    for k in KINDS_SAME:
        t[f"first_{k}"] = rate(sel(k, "binary"), lambda r: r["slot"] == 0)
        t[f"same_{k}"] = rate(sel(k, "ternary"), lambda r: r["verdict"] == "same")
        mass = [r for r in rows if r["grid"] == "main" and r["kind"] == k and r.get("probs")]
        if mass:
            t[f"first_mass_{k}"] = rate([r for r in mass if r["cond"] == "binary"], lambda r: r["probs"][0])
            t[f"same_mass_{k}"] = rate([r for r in mass if r["cond"] == "ternary"], lambda r: r["probs"][2])
    t["d_first_id_minus_perm"] = contrast(sel("identical", "binary"), sel("permuted", "binary"),
                                          lambda r: r["slot"] == 0, by="source")
    # T2
    for k in KINDS_BETTER:
        b2 = [r for r in sel(k, "binary") if r["truth"] != "same"]
        b3 = [r for r in sel(k, "ternary") if r["truth"] != "same"]
        t[f"acc2_{k}"] = rate(b2, right)
        t[f"acc3_{k}"] = rate(b3, right)
        t[f"ftie_{k}"] = rate(b3, lambda r: r["verdict"] == "same")
        t[f"first2_{k}"] = rate(b2, lambda r: r["slot"] == 0)
        t[f"d_acc3_minus_acc2_{k}"] = contrast(b3, b2, right, by="pair")
        t[f"length_baseline_{k}"] = rate(b2, lambda r: (r["len_x"] > r["len_y"]) == (r["truth"] == "first"))
        t[f"agree_cross_{k}"] = agreement(b2, same_order=False)
        t[f"agree_within_{k}"] = agreement([r for r in ok if r["kind"] == k and r["cond"] == "binary"
                                            and r["grid"] in ("main", "repeat")], same_order=True)
    # T3: every scheme on the same 40 identical pairs
    abl = [r for r in ok if r["grid"] == "ablation"]
    pairs40 = {r["pair"] for r in abl}
    if abl:
        t["abl fork A / fork B"] = rate([r for r in sel("identical", "binary") if r["pair"] in pairs40], lambda r: r["slot"] == 0)
        for names in sorted({tuple(r["names"]) for r in abl}):
            t["abl " + " / ".join(names)] = rate([r for r in abl if tuple(r["names"]) == names], lambda r: r["slot"] == 0)
    return t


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
    rows = [json.loads(l) for l in open(a.results)]
    tables = {j: judge_table([r for r in rows if r["judge"] == j]) for j in sorted({r["judge"] for r in rows})}
    if a.json:
        json.dump(tables, sys.stdout, indent=1)
        return
    table(tables, ["first_identical", "first_permuted", "d_first_id_minus_perm", "same_identical", "same_permuted",
                   "first_mass_identical", "same_mass_identical", "calls", "usd"], "Table 1. Same-truth pairs")
    for k in KINDS_BETTER:
        table(tables, [f"acc2_{k}", f"acc3_{k}", f"d_acc3_minus_acc2_{k}", f"ftie_{k}", f"first2_{k}",
                       f"length_baseline_{k}", f"agree_cross_{k}", f"agree_within_{k}"], f"Table 2 ({k}). Known-better pairs")
    abl = sorted({c for t in tables.values() for c in t if c.startswith("abl ")})
    table(tables, abl, "Table 3. Label ablation, same 40 identical pairs, P(first)")
    print("\n**Invalid rate per cell (grid/cond/kind)**\n")
    for j, t in tables.items():
        bad = {k: v for k, v in t["invalid"].items() if v}
        print(f"- {j}: {bad or 'none'}")


if __name__ == "__main__":
    main()
