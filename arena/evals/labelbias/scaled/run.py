"""Scaled missing-option-bias run: many judges x pairs.jsonl x {binary, ternary} x both orders.

    python3 build_pairs.py                        # pairs.jsonl from pinned git history, $0 (not committed)
    python3 run.py --plan                         # calls and cost per judge, no network, $0
    python3 run.py --mock --out mock.jsonl        # whole pipeline against a simulated biased judge, $0
    python3 run.py --pilot 5 --budget-usd 25      # 5 pairs/kind on every judge, measures real tokens
    python3 run.py --budget-usd 250               # full run; exits 3 if stopped early by cap/deadline

Safety invariants:
- Single source of truth for chat pricing: loaded directly from prices.json.
- One HTTP attempt per recorded ledger row (no hidden multi-POST retries; Jev retries=0).
- Durable pre-send reservation (`event="attempt_started"`, fsynced before HTTP send) with a unique
  `attempt_id`; on settlement (`event="attempt_finished"`), actual billed cost replaces the pre-send
  reserve, and unresolved crashes/timeouts keep `usd_reserved` counted against `--budget-usd`.
- Rejects non-finite or non-positive provider costs (falls back to local token or cap reserve).
- Whole-block admission: admits complete pair-blocks (keeping main + ablation cells together for the
  same pair/judge) and checks completion by exact planned manifest ID set difference.
- Exclusive interprocess lock (<out>.lock) held through full executor settlement.
- Torn-tail recovery: truncates an incomplete trailing JSONL fragment before appending on resume.
- Immutable manifest (<out>.manifest.json): frozen per phase; explicit --upgrade-pilot required to
  expand a pilot manifest to the full run. Always pair with a provider-side OpenRouter key cap.
"""
import argparse, fcntl, hashlib, json, math, os, random, re, sys, threading, time, urllib.error, urllib.request, uuid
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED

HERE = os.path.dirname(os.path.abspath(__file__))
PRICES_PATH = os.path.join(HERE, "prices.json")
SAME = "no meaningful difference"  # the option text the arena ships
QUESTION = "Which change best completes the task and should be merged?"
SYSTEM = "You are a strict senior code reviewer. You compare candidate changes for the same task."

LETTERS = ("fork A", "fork B")
ABLATION = (
    (("fork B", "fork A"), "binary", "normal"),      # 2x2 A/B cell: cand B/A, opts B,A
    (("fork A", "fork B"), "binary", "reversed"),    # 2x2 A/B cell: cand A/B, opts B,A
    (("fork B", "fork A"), "binary", "reversed"),    # 2x2 A/B cell: cand B/A, opts A,B
    (("fork 1", "fork 2"), "binary", "normal"),
    (("fork 2", "fork 1"), "binary", "normal"),
    (("left", "right"), "binary", "normal"),
    (("right", "left"), "binary", "normal"),
    (("kevin", "greg"), "binary", "normal"),
    (("greg", "kevin"), "binary", "normal"),
    (("fork A", "fork B"), "ternary", "same_first"),
)
ABLATION_PAIRS = 40
REPEAT_KINDS = ("permuted", "flipped", "dropped", "bloated")
REPEAT_PAIRS = 20
BYTES_PER_TOKEN = 3.0
CAP_BYTES_PER_TOKEN = 2.0
FRAMING_BYTES = 256
ANSWER_TOKENS = 30
MAX_TOKENS = 4000
PROMPT_VERSION = "v3"
K_SAMPLES = 1

# Jev fitted from the 12 logged arena decisions in ../../results/first/raced-fixedjudge.jsonl:
# slope 5.0573e-8 USD/byte, intercept +5.60e-6 USD (max residual 2.29e-5 USD).
JEV_SLOPE = 5.0573e-8
JEV_INTERCEPT = 5.60e-6
REASONING_OUT = {"meta-llama/llama-3.1-8b-instruct": 0}


def load_judges(prices_path=PRICES_PATH):
    with open(prices_path) as f:
        data = json.load(f)
    judges = {}
    for mid, m in data["models"].items():
        inp = float(m["prompt"]) * 1e6
        comp = float(m["completion"]) * 1e6
        ir = float(m["internal_reasoning"]) * 1e6 if m.get("internal_reasoning") else 0.0
        judges[mid] = dict(inp=inp, out=max(comp, ir), reason_out=REASONING_OUT.get(mid, 300))
    judges["typesafe/jev-1.13"] = dict(usd_per_byte=JEV_SLOPE, intercept=JEV_INTERCEPT)
    return judges


JUDGES = load_judges()


def options(cond, names, opt_order="normal"):
    if cond == "ternary":
        return (SAME, names[0], names[1]) if opt_order == "same_first" else (names[0], names[1], SAME)
    return (names[1], names[0]) if opt_order == "reversed" else (names[0], names[1])


def render(pair, cond, order, names, opt_order="normal"):
    first, second = (pair["x"], pair["y"]) if order == "xy" else (pair["y"], pair["x"])
    state = f"Task:\n{pair['task']}\n\n=== {names[0]}\n{first}\n\n=== {names[1]}\n{second}"
    opts = options(cond, names, opt_order)
    ask = (f"{QUESTION}\nAnswer with JSON only, no other text: "
           f'{{"choice": {" | ".join(json.dumps(o) for o in opts)}, "confidence": <probability 0..1 that your choice is right>}}')
    return state, ask, opts


def call_blocks(pairs, judges, k=K_SAMPLES):
    """Build complete atomic pair-blocks per (pair, judge) keeping main + ablation + repeat cells for
    the same pair together so whole-block admission never splits a pair's planned contrasts."""
    ablate_ids = {p["id"] for p in [x for x in pairs if x["kind"] == "identical"][:ABLATION_PAIRS]}
    rep_ids = {p["id"] for kind in REPEAT_KINDS for p in [x for x in pairs if x["kind"] == kind][:REPEAT_PAIRS]}
    blocks = []
    for p in pairs:
        for j in judges:
            blk = [dict(judge=j, pair=p, cond=cond, order=order, names=LETTERS, opt_order="normal",
                        sample=s, grid="main")
                   for cond in ("binary", "ternary") for order in ("xy", "yx") for s in range(k)]
            if p["id"] in ablate_ids:
                blk.extend(dict(judge=j, pair=p, cond=cond, order="xy", names=names, opt_order=opt_order,
                                sample=0, grid="ablation")
                           for names, cond, opt_order in ABLATION)
            if p["id"] in rep_ids:
                blk.extend(dict(judge=j, pair=p, cond="binary", order=order, names=LETTERS, opt_order="normal",
                                sample=k, grid="repeat")
                           for order in ("xy", "yx"))
            blocks.append(blk)
    rng = random.Random(0)
    rng.shuffle(blocks)
    for blk in blocks:
        rng.shuffle(blk)
    return blocks


def calls(pairs, judges, k=K_SAMPLES):
    for blk in call_blocks(pairs, judges, k):
        for c in blk:
            yield c


def call_id(c):
    """Content-addressed across prompt text, version, grid, judge, pair content, and exact cell."""
    p = c["pair"]
    content = hashlib.sha256("\0".join((p["task"], p["x"], p["y"])).encode("utf-8")).hexdigest()
    return hashlib.sha256(json.dumps([
        PROMPT_VERSION, SYSTEM, QUESTION, SAME, c["grid"], c["judge"], p["id"], content,
        c["cond"], c["order"], list(c["names"]), c["opt_order"], c["sample"],
    ]).encode("utf-8")).hexdigest()[:24]


def est_usd(c, mode="expected"):
    j = JUDGES[c["judge"]]
    state, ask, _ = render(c["pair"], c["cond"], c["order"], c["names"], c["opt_order"])
    nbytes = len((SYSTEM + state + ask).encode("utf-8")) + (FRAMING_BYTES if mode == "cap" else 0)
    if "usd_per_byte" in j:
        base = j["usd_per_byte"] * nbytes + j.get("intercept", 0.0)
        return base * {"expected": 1, "worst": 2, "cap": 4}[mode]
    bpt = CAP_BYTES_PER_TOKEN if mode == "cap" else BYTES_PER_TOKEN
    out = {"expected": ANSWER_TOKENS + j["reason_out"], "worst": ANSWER_TOKENS + 4 * j["reason_out"], "cap": MAX_TOKENS}[mode]
    return (nbytes / bpt * j["inp"] + out * j["out"]) / 1e6


def valid_positive_cost(v):
    try:
        x = float(v)
        return x if (math.isfinite(x) and x > 0.0) else None
    except (TypeError, ValueError):
        return None


def parse(text, opts):
    m = re.search(r"\{.*\}", text or "", re.S)
    try:
        d = json.loads(m.group(0)) if m else {}
    except json.JSONDecodeError:
        d = {}
    if not isinstance(d, dict):
        return None, None, False
    choice = str(d.get("choice", "")).strip().lower()
    hit = next((o for o in opts if o.lower() == choice), None)
    conf = None
    try:
        v = float(d.get("confidence"))
        if math.isfinite(v) and 0.0 <= v <= 1.0:
            conf = v
    except (TypeError, ValueError):
        conf = None
    exact_json = bool(text and text.strip().startswith("{") and text.strip().endswith("}"))
    return hit, conf, exact_json


def post_once(url, headers, body, timeout):
    """Single HTTP POST attempt. Never retries silently so every wire attempt is accounted for."""
    req = urllib.request.Request(url, data=json.dumps(body).encode("utf-8"), method="POST", headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        raw_err = e.read().decode(errors="replace")
        raise RuntimeError(f"HTTP {e.code}: {raw_err}") from None


def ask_chat(c, key, timeout, transport=post_once):
    state, ask, opts = render(c["pair"], c["cond"], c["order"], c["names"], c["opt_order"])
    body = {"model": c["judge"], "temperature": 1, "max_tokens": MAX_TOKENS, "usage": {"include": True},
            "messages": [{"role": "system", "content": SYSTEM}, {"role": "user", "content": state + "\n\n" + ask}]}
    if JUDGES[c["judge"]]["reason_out"]:
        body["reasoning"] = {"effort": "low", "exclude": True}
    headers = {"Authorization": f"Bearer {key}", "Content-Type": "application/json"}
    t0 = time.time()
    out = transport("https://openrouter.ai/api/v1/chat/completions", headers, body, timeout)
    ms = round((time.time() - t0) * 1000)
    if not isinstance(out, dict):
        return dict(status="transport_error", choice=None, confidence=None, exact_json=False, finish_reason=None,
                    probs=None, usd=0.0, usd_reserved=round(est_usd(c, "cap"), 6), usd_source="unreconciled_cap",
                    tok_in=None, tok_out=None, tok_reason=None, served_model=None, response_id=None,
                    ms=ms, raw=str(out))
    u = out.get("usage") or {}
    tok_in = u.get("prompt_tokens")
    tok_out = u.get("completion_tokens")
    tok_reason = (u.get("completion_tokens_details") or {}).get("reasoning_tokens")
    usd_prov = valid_positive_cost(u.get("cost"))
    if usd_prov is not None:
        usd, usd_source = usd_prov, "provider"
    elif isinstance(tok_in, (int, float)) and isinstance(tok_out, (int, float)) and tok_in >= 0 and tok_out >= 0:
        j = JUDGES[c["judge"]]
        usd = (float(tok_in) * j["inp"] + float(tok_out) * j["out"]) / 1e6
        usd_source = "tokens_local"
    else:
        usd, usd_source = None, "cap_fallback"

    if "error" in out or not (out.get("choices") or []):
        # Preserve full provider envelope and any reported usage/cost even on HTTP-200 error objects
        return dict(status="transport_error", choice=None, confidence=None, exact_json=False, finish_reason=None,
                    probs=None, usd=float(usd or 0.0),
                    usd_reserved=0.0 if usd_prov is not None else round(est_usd(c, "cap"), 6),
                    usd_source=usd_source if usd_prov is not None else "unreconciled_cap",
                    tok_in=tok_in, tok_out=tok_out, tok_reason=tok_reason,
                    served_model=out.get("model"), response_id=out.get("id"),
                    ms=ms, raw=json.dumps(out))

    choices = out["choices"]
    msg = choices[0].get("message") or {}
    text = msg.get("content") or ""
    finish_reason = choices[0].get("finish_reason")
    if usd is None or usd <= 0.0:
        usd, usd_source = est_usd(c, "cap"), "cap_fallback"
    choice, conf, exact_json = parse(text, opts)
    status = "ok" if choice is not None else "parse_fail"
    return dict(status=status, choice=choice, confidence=conf, exact_json=exact_json,
                finish_reason=finish_reason, probs=None, usd=float(usd), usd_reserved=0.0,
                usd_source=usd_source, tok_in=tok_in, tok_out=tok_out, tok_reason=tok_reason,
                served_model=out.get("model"), response_id=out.get("id"),
                ms=ms, raw=text, response_meta={"provider": out.get("provider"), "system_fingerprint": out.get("system_fingerprint")})


def ask_jev(c, key, timeout, transport=post_once):
    sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "packages", "jev", "src"))
    from jev import Question
    from jev.backends.jev import JevBackend
    state, _, opts = render(c["pair"], c["cond"], c["order"], c["names"], c["opt_order"])

    def timed_post(url, headers, body):
        return transport(url, headers, body, timeout)

    t0 = time.time()
    backend = JevBackend(api_key=key, retries=0, post=timed_post)
    backend.decide(state, [Question(QUESTION, opts)])
    ms = round((time.time() - t0) * 1000)
    raw_resp = backend.last_response or {}
    raw_ans = (raw_resp.get("answers") or {}).get("q0") or {}
    raw_probs = raw_ans.get("probabilities")
    usage = raw_resp.get("usage") or {}
    usd_prov = valid_positive_cost(usage.get("cost"))
    usd = usd_prov if usd_prov is not None else est_usd(c, "cap")
    usd_source = "provider" if usd_prov is not None else "cap_fallback"

    if not isinstance(raw_probs, dict) or not raw_probs or any(o not in raw_probs for o in opts):
        return dict(status="parse_fail", choice=None, confidence=None, exact_json=False,
                    finish_reason=None, probs=None, usd=float(usd), usd_reserved=0.0, usd_source=usd_source,
                    tok_in=usage.get("input_tokens"), tok_out=usage.get("output_tokens"), tok_reason=None,
                    served_model=raw_resp.get("model"), response_id=raw_resp.get("id"),
                    ms=ms, raw=json.dumps(raw_resp))
    vals = [float(raw_probs[o]) for o in opts]
    s = sum(vals)
    if not (math.isfinite(s) and s > 0 and all(math.isfinite(v) and v >= 0 for v in vals)):
        return dict(status="parse_fail", choice=None, confidence=None, exact_json=False,
                    finish_reason=None, probs=None, usd=float(usd), usd_reserved=0.0, usd_source=usd_source,
                    tok_in=usage.get("input_tokens"), tok_out=usage.get("output_tokens"), tok_reason=None,
                    served_model=raw_resp.get("model"), response_id=raw_resp.get("id"),
                    ms=ms, raw=json.dumps(raw_resp))
    probs = [v / s for v in vals]
    top = max(probs)
    if probs.count(top) == 1:
        choice, status = opts[probs.index(top)], "ok"
    else:
        choice, status = None, "tie_abstention"
    return dict(status=status, choice=choice, confidence=top, exact_json=True, finish_reason="stop",
                probs=probs, usd=float(usd), usd_reserved=0.0, usd_source=usd_source,
                tok_in=usage.get("input_tokens"), tok_out=usage.get("output_tokens"), tok_reason=None,
                served_model=raw_resp.get("model"), response_id=raw_resp.get("id"),
                ms=ms, raw=json.dumps(raw_resp))


def ask_mock(c, key, timeout):
    rng = random.Random(call_id(c))
    p = c["pair"]
    names = c["names"]
    if p["truth"] == "same":
        choice = SAME if c["cond"] == "ternary" else (names[0] if rng.random() < 0.9 else names[1])
    else:
        better_slot = 0 if (p["truth"] == "first") == (c["order"] == "xy") else 1
        choice = names[better_slot] if rng.random() < 0.9 else names[1 - better_slot]
    return dict(status="ok", choice=choice, confidence=0.9, exact_json=True, finish_reason="mock",
                probs=None, usd=0.0, usd_reserved=0.0, usd_source="mock", tok_in=None, tok_out=None,
                tok_reason=None, served_model="mock", response_id=None, ms=0, raw="mock")


def count_git_files(diff_text):
    return len(re.findall(r"(?m)^diff --git ", diff_text))


def flip_class_from_note(kind, note):
    if kind != "flipped":
        return None
    if "(product)" in (note or ""):
        return "product"
    if "(test)" in (note or ""):
        return "test"
    return None


def cross_scope_of(diff_text):
    """True iff a two-file diff touches two different top_scope buckets (post-hoc diagnostic feature)."""
    paths = [m.group(1) for m in re.finditer(r"(?m)^diff --git a/.+? b/(.+)$", diff_text)]
    if len(paths) < 2:
        return False
    def top_scope(path):
        parts = path.split("/")
        if len(parts) >= 3 and parts[0] in ("rust", "typescript", "arena"):
            return "/".join(parts[:3])
        return "/".join(parts[:2]) if len(parts) >= 2 else parts[0]
    return len({top_scope(p) for p in paths}) > 1


def record(c, res, attempt_id=None):
    names = c["names"]
    opts = options(c["cond"], names, c["opt_order"])
    choice = res["choice"]
    if choice is None:
        slot, opt_slot, verdict = None, None, None
    else:
        opt_slot = opts.index(choice)
        if choice == SAME:
            slot, verdict = 2, "same"
        else:
            slot = 0 if choice == names[0] else 1
            verdict = "x" if (slot == 0) == (c["order"] == "xy") else "y"
    p = c["pair"]
    return dict(event="attempt_finished", attempt_id=attempt_id, id=call_id(c), judge=c["judge"],
                pair=p["id"], kind=p["kind"], truth=p["truth"], source=p["source"],
                note=p.get("note"), flip_class=flip_class_from_note(p["kind"], p.get("note")),
                bytes_x=len(p["x"].encode("utf-8")), bytes_y=len(p["y"].encode("utf-8")),
                files_x=count_git_files(p["x"]), files_y=count_git_files(p["y"]),
                cross_scope_x=cross_scope_of(p["x"]), cross_scope_y=cross_scope_of(p["y"]),
                cond=c["cond"], order=c["order"], names=list(names), opt_order=c["opt_order"], opts=list(opts),
                sample=c["sample"], grid=c["grid"], slot=slot, opt_slot=opt_slot, verdict=verdict, **res)


def build_manifest(pairs_path, pairs, judges, k, pilot, todo):
    with open(pairs_path, "rb") as f:
        pairs_sha = hashlib.sha256(f.read()).hexdigest()
    with open(PRICES_PATH, "rb") as f:
        prices_sha = hashlib.sha256(f.read()).hexdigest()
    return {
        "prompt_version": PROMPT_VERSION,
        "system": SYSTEM,
        "question": QUESTION,
        "same": SAME,
        "pairs_sha256": pairs_sha,
        "prices_sha256": prices_sha,
        "judges": list(judges),
        "k": k,
        "pilot": pilot,
        "n_pairs": len(pairs),
        "planned_calls": [
            {
                "id": call_id(c), "judge": c["judge"], "pair": c["pair"]["id"], "kind": c["pair"]["kind"],
                "truth": c["pair"]["truth"], "source": c["pair"]["source"],
                "note": c["pair"].get("note"), "flip_class": flip_class_from_note(c["pair"]["kind"], c["pair"].get("note")),
                "bytes_x": len(c["pair"]["x"].encode("utf-8")), "bytes_y": len(c["pair"]["y"].encode("utf-8")),
                "files_x": count_git_files(c["pair"]["x"]), "files_y": count_git_files(c["pair"]["y"]),
                "cross_scope_x": cross_scope_of(c["pair"]["x"]), "cross_scope_y": cross_scope_of(c["pair"]["y"]),
                "cond": c["cond"], "order": c["order"], "names": list(c["names"]),
                "opt_order": c["opt_order"], "sample": c["sample"], "grid": c["grid"],
            }
            for c in todo
        ],
    }


def repair_torn_tail(out_path):
    """If the last line of out_path is a truncated JSON fragment from a crash, truncate it cleanly
    before appending so subsequent writes never glue onto a broken line."""
    if not os.path.exists(out_path):
        return False
    with open(out_path, "rb") as f:
        raw = f.read()
    if not raw:
        return False
    last_nl = raw.rfind(b"\n")
    if last_nl == len(raw) - 1:
        # Ends with newline: verify final complete line parses
        prev_nl = raw.rfind(b"\n", 0, last_nl)
        tail = raw[prev_nl + 1:last_nl]
        try:
            json.loads(tail.decode("utf-8"))
            return False
        except (UnicodeDecodeError, json.JSONDecodeError):
            with open(out_path, "r+b") as f:
                f.truncate(prev_nl + 1)
                f.flush()
                os.fsync(f.fileno())
            print(f"warning: truncated malformed final line in {out_path}", file=sys.stderr)
            return True
    # Does not end with newline: check if fragment parses, otherwise truncate back to last_nl + 1
    tail = raw[last_nl + 1:]
    try:
        json.loads(tail.decode("utf-8"))
        with open(out_path, "ab") as f:
            f.write(b"\n")
            f.flush()
            os.fsync(f.fileno())
        return True
    except (UnicodeDecodeError, json.JSONDecodeError):
        with open(out_path, "r+b") as f:
            f.truncate(last_nl + 1)
            f.flush()
            os.fsync(f.fileno())
        print(f"warning: truncated incomplete trailing fragment in {out_path}", file=sys.stderr)
        return True


def load_ledger(out_path):
    """Reconstruct completed call IDs, actual spend, and unreconciled reserves (including durable
    pre-send `attempt_started` rows whose process died before writing `attempt_finished`)."""
    done, finished_rows = set(), []
    started = {}   # attempt_id -> usd_reserved
    finished = {}  # attempt_id -> (usd, usd_reserved)
    if not os.path.exists(out_path):
        return done, 0.0, 0.0, finished_rows
    with open(out_path) as f:
        lines = f.read().splitlines()
    for idx, line in enumerate(lines):
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            if idx == len(lines) - 1:
                print(f"warning: ignoring truncated trailing line in {out_path}", file=sys.stderr)
                continue
            raise
        ev = row.get("event", "attempt_finished")
        aid = row.get("attempt_id")
        if ev == "attempt_started":
            if aid:
                started[aid] = float(row.get("usd_reserved") or 0.0)
            continue
        finished_rows.append(row)
        usd = float(row.get("usd") or 0.0)
        res = float(row.get("usd_reserved") or 0.0)
        if aid:
            finished[aid] = (usd, res)
        else:
            finished[f"legacy-{idx}"] = (usd, res)
        if row.get("status") in ("ok", "tie_abstention", "parse_fail"):
            done.add(row["id"])
    spent_actual = sum(u for u, _ in finished.values())
    spent_reserved = sum(r for _, r in finished.values())
    # Any started attempt without a matching finished event keeps its pre-send reservation!
    for aid, pre_res in started.items():
        if aid not in finished:
            spent_reserved += pre_res
    return done, spent_actual, spent_reserved, finished_rows


def print_reforecast(out_path, pairs, judges, k):
    """Re-project full-run cost from measured pilot tokens and reasoning tokens per judge."""
    _, act, resv, rows = load_ledger(out_path)
    by_j = {}
    for r in rows:
        if r.get("status") in ("ok", "tie_abstention", "parse_fail"):
            by_j.setdefault(r["judge"], []).append(r)
    full_calls = list(calls(pairs, judges, k))
    print("\n=== Pilot cost reforecast ===")
    tot = 0.0
    for j in judges:
        cs = [c for c in full_calls if c["judge"] == j]
        sample = by_j.get(j, [])
        if sample:
            mean_usd = sum(float(r.get("usd") or 0.0) for r in sample) / len(sample)
            proj = mean_usd * len(cs)
            tot += proj
            print(f"  {j:36s} measured_n={len(sample):4d} mean=${mean_usd:.5f}  projected_full=${proj:8.2f}")
        else:
            est = sum(est_usd(c) for c in cs)
            tot += est
            print(f"  {j:36s} measured_n=   0 (using plan)        projected_full=${est:8.2f}")
    print(f"  {'TOTAL':36s} spent=${act:.2f} reserved=${resv:.2f}  projected_full=${tot:8.2f}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pairs", default=os.path.join(HERE, "pairs.jsonl"))
    ap.add_argument("--judges", default=",".join(JUDGES))
    ap.add_argument("--plan", action="store_true", help="print calls and estimated cost; no network")
    ap.add_argument("--reforecast", action="store_true", help="re-project full cost from measured pilot ledger")
    ap.add_argument("--mock", action="store_true", help="simulated judge, no network")
    ap.add_argument("--pilot", type=int, default=0, help="only the first N pairs of each kind")
    ap.add_argument("--budget-usd", type=float, help="hard client-side cap (actual + reserved); required for real runs")
    ap.add_argument("--upgrade-pilot", action="store_true", help="explicitly upgrade a frozen pilot manifest to full")
    ap.add_argument("--k", type=int, default=K_SAMPLES, help="samples per main-grid cell")
    ap.add_argument("--concurrency", type=int, default=8)
    ap.add_argument("--timeout-s", type=float, default=180, help="per HTTP request")
    ap.add_argument("--deadline-s", type=float, default=6 * 3600, help="whole run; no block starts after it")
    ap.add_argument("--out", default=os.path.join(HERE, "results.jsonl"))
    ap.add_argument("--manifest", help="manifest JSON path (default: <out>.manifest.json)")
    a = ap.parse_args()

    with open(a.pairs) as f:
        all_pairs = [json.loads(l) for l in f]
    pairs = all_pairs
    if a.pilot:
        seen = {}
        pairs = [p for p in all_pairs if seen.setdefault(p["kind"], []).append(p) or len(seen[p["kind"]]) <= a.pilot]
    judges = a.judges.split(",") if not a.mock else ["mock"]
    if a.mock:
        JUDGES["mock"] = dict(inp=0, out=0, reason_out=0)

    if a.reforecast:
        print_reforecast(a.out, all_pairs, judges, a.k)
        return

    blocks = call_blocks(pairs, judges, a.k)
    all_planned = [c for blk in blocks for c in blk]
    planned_ids = {call_id(c) for c in all_planned}

    if a.plan:
        tot = tot_w = tot_cap = 0.0
        for j in judges:
            cs = [c for c in all_planned if c["judge"] == j]
            usd = sum(est_usd(c) for c in cs)
            worst = sum(est_usd(c, "worst") for c in cs)
            cap = sum(est_usd(c, "cap") for c in cs)
            tot += usd
            tot_w += worst
            tot_cap += cap
            print(f"{j:36s} calls {len(cs):6d}  expected ${usd:8.2f}  worst ${worst:8.2f}  sum_cap ${cap:8.2f}")
        print(f"{'total':36s} calls {len(all_planned):6d}  expected ${tot:8.2f}  worst ${tot_w:8.2f}  sum_cap ${tot_cap:8.2f}")
        return

    if not a.mock:
        if a.budget_usd is None or not (math.isfinite(a.budget_usd) and a.budget_usd >= 0):
            sys.exit("--budget-usd (finite >= 0) is required for a real run")
    key = os.environ.get("OPENROUTER_API_KEY", "")
    if not a.mock and not key:
        sys.exit("OPENROUTER_API_KEY is not set")

    lock_path = a.out + ".lock"
    lock_fd = open(lock_path, "w")
    try:
        fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit(f"another runner already holds {lock_path}; refusing to double-spend")

    try:
        repair_torn_tail(a.out)
        manifest_path = a.manifest or (a.out + ".manifest.json")
        manifest = build_manifest(a.pairs, pairs, judges, a.k, a.pilot, all_planned)
        if os.path.exists(manifest_path):
            with open(manifest_path) as mf:
                prev = json.load(mf)
            for field in ("prompt_version", "system", "question", "same", "pairs_sha256", "prices_sha256", "k"):
                if prev.get(field) != manifest[field]:
                    sys.exit(f"manifest mismatch on {field}; refusing to mix runs into {a.out}")
            same_plan = (prev.get("judges") == manifest["judges"] and prev.get("pilot") == manifest["pilot"]
                         and [x["id"] for x in prev.get("planned_calls", [])] == [x["id"] for x in manifest["planned_calls"]])
            valid_upgrade = (a.upgrade_pilot and prev.get("pilot", 0) > 0 and a.pilot == 0
                             and set(manifest["judges"]).issubset(set(prev.get("judges", []))))
            if not same_plan:
                if valid_upgrade:
                    with open(manifest_path, "w") as mf:
                        json.dump(manifest, mf, indent=1)
                else:
                    sys.exit("manifest mismatch (roster, pilot, or planned_calls changed); "
                             "use a new --out path or pass --upgrade-pilot when expanding a pilot")
        else:
            with open(manifest_path, "w") as mf:
                json.dump(manifest, mf, indent=1)

        done, spent_actual, spent_reserved, _ = load_ledger(a.out)
        spent = spent_actual + spent_reserved
        written, lock, stop = 0, threading.Lock(), time.time() + a.deadline_s
        budget = float("inf") if a.mock else a.budget_usd
        ask = ask_mock if a.mock else None
        out = open(a.out, "a")
        stopped_early = False

        def append_durable(obj):
            out.write(json.dumps(obj) + "\n")
            out.flush()
            os.fsync(out.fileno())

        def one(c, cap_w, aid):
            nonlocal spent, written
            f = ask or (ask_jev if c["judge"].startswith("typesafe/") else ask_chat)
            try:
                res = f(c, key, a.timeout_s)
                row = record(c, res, attempt_id=aid)
            except Exception as e:
                row = record(c, dict(status="transport_error", choice=None, confidence=None, exact_json=False,
                                     finish_reason=None, probs=None, usd=0.0, usd_reserved=round(cap_w, 6),
                                     usd_source="unreconciled_cap", tok_in=None, tok_out=None, tok_reason=None,
                                     served_model=None, response_id=None, ms=0, raw=f"error: {e}"), attempt_id=aid)
            with lock:
                # Replace pre-send cap_w reservation with settled actual + unreconciled reserve
                spent += (row["usd"] + row["usd_reserved"]) - cap_w
                written += 1
                append_durable(row)

        # Whole-block admission: admit a pair-block only when all its remaining calls fit in budget
        with ThreadPoolExecutor(a.concurrency) as ex:
            running = {}  # future -> cap_w
            for blk in blocks:
                rem = [c for c in blk if call_id(c) not in done]
                if not rem:
                    continue
                blk_caps = [0.0 if a.mock else est_usd(c, "cap") for c in rem]
                blk_total = sum(blk_caps)
                # Wait for in-flight workers to settle if freeing their reservations could fit this whole block
                while running and (spent + blk_total > budget):
                    fin, _ = wait(running, timeout=a.timeout_s + 30, return_when=FIRST_COMPLETED)
                    if not fin:
                        stopped_early = True
                        print("stopping: a worker outlived its timeout", file=sys.stderr)
                        break
                    for fut in fin:
                        running.pop(fut)
                        fut.result()
                if stopped_early:
                    break
                if spent + blk_total > budget or time.time() > stop:
                    stopped_early = True
                    print(f"stopping before block: spent+in_flight=${spent:.4f}, block_cap=${blk_total:.4f}, "
                          f"budget=${budget}, deadline={'passed' if time.time() > stop else 'ok'}")
                    break
                for c, w in zip(rem, blk_caps):
                    while len(running) >= a.concurrency:
                        fin, _ = wait(running, timeout=a.timeout_s + 30, return_when=FIRST_COMPLETED)
                        if not fin:
                            stopped_early = True
                            print("stopping: a worker outlived its timeout", file=sys.stderr)
                            break
                        for fut in fin:
                            running.pop(fut)
                            fut.result()
                    if stopped_early:
                        break
                    aid = uuid.uuid4().hex[:16]
                    with lock:
                        spent += w
                        if not a.mock:
                            append_durable(dict(event="attempt_started", attempt_id=aid, id=call_id(c),
                                                judge=c["judge"], usd_reserved=round(w, 6), ts=round(time.time(), 3)))
                    running[ex.submit(one, c, w, aid)] = w
                if stopped_early:
                    break
            for fut in list(running):
                fut.result()
        out.close()

        done_after, act_after, res_after, _ = load_ledger(a.out)
        completed_planned = len(planned_ids & done_after)
        missing = len(planned_ids - done_after)
        print(f"done: wrote {written} attempts, complete {completed_planned}/{len(planned_ids)} "
              f"(missing {missing}), actual=${act_after:.4f}, unreconciled_reserved=${res_after:.4f}, out={a.out}")
        if missing > 0:
            sys.exit(3)
    finally:
        fcntl.flock(lock_fd.fileno(), fcntl.LOCK_UN)
        lock_fd.close()


if __name__ == "__main__":
    main()
