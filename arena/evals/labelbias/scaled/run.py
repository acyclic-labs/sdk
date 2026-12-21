"""Scaled missing-option-bias run: many judges x pairs.jsonl x {binary, ternary} x both orders.

    python3 build_pairs.py                        # pairs.jsonl from pinned git history, $0 (not committed)
    python3 run.py --plan                         # calls and cost per judge, no network, $0
    python3 run.py --mock --out mock.jsonl        # whole pipeline against a simulated biased judge, $0
    python3 run.py --pilot 5 --budget-usd 25      # 5 pairs/kind on every judge, measures real tokens
    python3 run.py --budget-usd 250               # full run; exits 3 if stopped early by cap/deadline

Safety invariants:
- Single source of truth for chat pricing: loaded directly from prices.json.
- One HTTP attempt per recorded ledger row (no hidden multi-POST retries inside one reservation).
- Exclusive interprocess lock (<out>.lock) prevents concurrent launches from double-spending.
- Immutable manifest (<out>.manifest.json) pins pairs SHA-256, prices SHA-256, prompt text, and
  planned call IDs; resume refuses mismatched manifests.
- Ambiguous/transport failures reserve worst-case cap cost in `usd_reserved` (counted against
  `--budget-usd` until reconciled against provider billing). Always pair with a provider-side
  API key spend limit equal to --budget-usd.
"""
import argparse, fcntl, hashlib, json, math, os, random, re, sys, threading, time, urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED

HERE = os.path.dirname(os.path.abspath(__file__))
PRICES_PATH = os.path.join(HERE, "prices.json")
SAME = "no meaningful difference"  # the option text the arena ships
QUESTION = "Which change best completes the task and should be merged?"
SYSTEM = "You are a strict senior code reviewer. You compare candidate changes for the same task."

# Label schemes. Main grid uses LETTERS (A/B, opts A|B). Ablation completes the full 2x2 factorial
# on A/B (candidate order x answer-list order), tests 3 more schemes in both directions descriptively,
# and tests listing "no meaningful difference" first vs third on the first 40 identical pairs.
LETTERS = ("fork A", "fork B")
ABLATION = (
    (("fork B", "fork A"), "binary", "normal"),      # 2x2 A/B cell: cand B/A, opts B|A
    (("fork A", "fork B"), "binary", "reversed"),    # 2x2 A/B cell: cand A/B, opts B|A
    (("fork B", "fork A"), "binary", "reversed"),    # 2x2 A/B cell: cand B/A, opts A|B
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
REPEAT_PAIRS = 20  # per non-identical generated kind: a second binary sample in both orders
BYTES_PER_TOKEN = 3.0      # conservative planning estimate for code; pilot measures actuals
CAP_BYTES_PER_TOKEN = 2.0  # pessimistic input tokenisation for cap reservation
FRAMING_BYTES = 256        # JSON/message framing overhead included in cap reservation
ANSWER_TOKENS = 30
MAX_TOKENS = 4000
PROMPT_VERSION = "v3"
K_SAMPLES = 1

# Jev fitted from the 12 logged arena decisions in ../../results/first/raced-fixedjudge.jsonl:
# slope 5.0573e-8 USD/byte, intercept +5.60e-6 USD (max residual 2.29e-5 USD).
JEV_SLOPE = 5.0573e-8
JEV_INTERCEPT = 5.60e-6
REASONING_OUT = {
    "meta-llama/llama-3.1-8b-instruct": 0,
}


def load_judges(prices_path=PRICES_PATH):
    """Load chat judge pricing directly from prices.json + Jev linear byte model."""
    data = json.load(open(prices_path))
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


def calls(pairs, judges, k=K_SAMPLES):
    """Planned calls interleaved by complete pair-blocks across judges (seeded deterministically)
    so routing/time drift is balanced across conditions and partial progress stays auditable."""
    ablate = [p for p in pairs if p["kind"] == "identical"][:ABLATION_PAIRS]
    rep_pairs = [p for kind in REPEAT_KINDS for p in [x for x in pairs if x["kind"] == kind][:REPEAT_PAIRS]]
    blocks = []
    # Main blocks: one block per (pair, judge) containing all 4 cells (binary/ternary x xy/yx x k)
    for p in pairs:
        for j in judges:
            blk = [dict(judge=j, pair=p, cond=cond, order=order, names=LETTERS, opt_order="normal",
                        sample=s, grid="main")
                   for cond in ("binary", "ternary") for order in ("xy", "yx") for s in range(k)]
            blocks.append(blk)
    # Ablation blocks: one block per (pair, judge) containing all 10 ablation cells
    for p in ablate:
        for j in judges:
            blk = [dict(judge=j, pair=p, cond=cond, order="xy", names=names, opt_order=opt_order,
                        sample=0, grid="ablation")
                   for names, cond, opt_order in ABLATION]
            blocks.append(blk)
    # Repeat blocks: one block per (pair, judge) containing both orders
    for p in rep_pairs:
        for j in judges:
            blk = [dict(judge=j, pair=p, cond="binary", order=order, names=LETTERS, opt_order="normal",
                        sample=k, grid="repeat")
                   for order in ("xy", "yx")]
            blocks.append(blk)
    rng = random.Random(0)
    rng.shuffle(blocks)
    for blk in blocks:
        rng.shuffle(blk)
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
    """expected: planning estimate. worst: 4x reasoning tokens. cap: conservative single-attempt reservation."""
    j = JUDGES[c["judge"]]
    state, ask, _ = render(c["pair"], c["cond"], c["order"], c["names"], c["opt_order"])
    nbytes = len((SYSTEM + state + ask).encode("utf-8")) + (FRAMING_BYTES if mode == "cap" else 0)
    if "usd_per_byte" in j:
        base = j["usd_per_byte"] * nbytes + j.get("intercept", 0.0)
        return base * {"expected": 1, "worst": 2, "cap": 4}[mode]
    bpt = CAP_BYTES_PER_TOKEN if mode == "cap" else BYTES_PER_TOKEN
    out = {"expected": ANSWER_TOKENS + j["reason_out"], "worst": ANSWER_TOKENS + 4 * j["reason_out"], "cap": MAX_TOKENS}[mode]
    return (nbytes / bpt * j["inp"] + out * j["out"]) / 1e6


def parse(text, opts):
    """Extract chosen option (exact text, case-insensitive) and finite confidence in [0, 1]."""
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
        raise RuntimeError(f"HTTP {e.code}: {e.read().decode(errors='replace')[:600]}") from None


def ask_chat(c, key, timeout, transport=post_once):
    state, ask, opts = render(c["pair"], c["cond"], c["order"], c["names"], c["opt_order"])
    body = {"model": c["judge"], "temperature": 1, "max_tokens": MAX_TOKENS, "usage": {"include": True},
            "messages": [{"role": "system", "content": SYSTEM}, {"role": "user", "content": state + "\n\n" + ask}]}
    if JUDGES[c["judge"]]["reason_out"]:
        body["reasoning"] = {"effort": "low", "exclude": True}
    headers = {"Authorization": f"Bearer {key}", "Content-Type": "application/json"}
    t0 = time.time()
    out = transport("https://openrouter.ai/api/v1/chat/completions", headers, body, timeout)
    if not isinstance(out, dict) or "error" in out:
        raise RuntimeError(f"provider error body: {str(out)[:600]}")
    choices = out.get("choices") or []
    if not choices:
        raise RuntimeError(f"empty choices in response: {str(out)[:600]}")
    msg = choices[0].get("message") or {}
    text = msg.get("content") or ""
    finish_reason = choices[0].get("finish_reason")
    u = out.get("usage") or {}
    tok_in = u.get("prompt_tokens")
    tok_out = u.get("completion_tokens")
    tok_reason = (u.get("completion_tokens_details") or {}).get("reasoning_tokens")
    usd_reported = u.get("cost")
    if usd_reported is not None:
        usd = float(usd_reported)
        usd_source = "provider"
    elif tok_in is not None and tok_out is not None:
        j = JUDGES[c["judge"]]
        usd = (tok_in * j["inp"] + tok_out * j["out"]) / 1e6
        usd_source = "tokens_local"
    else:
        usd = est_usd(c, "cap")
        usd_source = "cap_fallback"
    choice, conf, exact_json = parse(text, opts)
    status = "ok" if choice is not None else "parse_fail"
    return dict(status=status, choice=choice, confidence=conf, exact_json=exact_json,
                finish_reason=finish_reason, probs=None, usd=float(usd), usd_reserved=0.0,
                usd_source=usd_source, tok_in=tok_in, tok_out=tok_out, tok_reason=tok_reason,
                served_model=out.get("model"), response_id=out.get("id"),
                ms=round((time.time() - t0) * 1000), raw=text)


def ask_jev(c, key, timeout, transport=post_once):
    sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "packages", "jev", "src"))
    from jev import Question
    from jev.backends.jev import JevBackend
    state, _, opts = render(c["pair"], c["cond"], c["order"], c["names"], c["opt_order"])

    def timed_post(url, headers, body):
        return transport(url, headers, body, timeout)

    t0 = time.time()
    backend = JevBackend(api_key=key, retries=0, post=timed_post)
    r = backend.decide(state, [Question(QUESTION, opts)])
    raw_resp = backend.last_response or {}
    raw_ans = (raw_resp.get("answers") or {}).get("q0") or {}
    raw_probs = raw_ans.get("probabilities")
    usage = raw_resp.get("usage") or {}
    usd_reported = usage.get("cost")
    usd = float(usd_reported) if usd_reported is not None else est_usd(c, "cap")
    usd_source = "provider" if usd_reported is not None else "cap_fallback"

    # Validate non-empty probabilities covering all requested options (reject silent uniform fallback)
    if not isinstance(raw_probs, dict) or not raw_probs or any(o not in raw_probs for o in opts):
        return dict(status="parse_fail", choice=None, confidence=None, exact_json=False,
                    finish_reason=None, probs=None, usd=usd, usd_reserved=0.0, usd_source=usd_source,
                    tok_in=usage.get("input_tokens"), tok_out=usage.get("output_tokens"), tok_reason=None,
                    served_model=raw_resp.get("model"), response_id=raw_resp.get("id"),
                    ms=round((time.time() - t0) * 1000), raw=json.dumps(raw_resp))
    vals = [float(raw_probs[o]) for o in opts]
    s = sum(vals)
    if not (math.isfinite(s) and s > 0 and all(math.isfinite(v) and v >= 0 for v in vals)):
        return dict(status="parse_fail", choice=None, confidence=None, exact_json=False,
                    finish_reason=None, probs=None, usd=usd, usd_reserved=0.0, usd_source=usd_source,
                    tok_in=usage.get("input_tokens"), tok_out=usage.get("output_tokens"), tok_reason=None,
                    served_model=raw_resp.get("model"), response_id=raw_resp.get("id"),
                    ms=round((time.time() - t0) * 1000), raw=json.dumps(raw_resp))
    probs = [v / s for v in vals]
    top = max(probs)
    if probs.count(top) == 1:
        choice, status = opts[probs.index(top)], "ok"
    else:
        choice, status = None, "tie_abstention"
    return dict(status=status, choice=choice, confidence=top, exact_json=True, finish_reason="stop",
                probs=probs, usd=usd, usd_reserved=0.0, usd_source=usd_source,
                tok_in=usage.get("input_tokens"), tok_out=usage.get("output_tokens"), tok_reason=None,
                served_model=raw_resp.get("model"), response_id=raw_resp.get("id"),
                ms=round((time.time() - t0) * 1000), raw=json.dumps(raw_resp))


def ask_mock(c, key, timeout):
    """Simulated judge: 0.90 first-state-slot prior on same-truth binary pairs, 0.90 accuracy otherwise."""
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


def record(c, res):
    """Map choice back to state slot (0=first shown, 1=second, 2=same), option slot, and pair side."""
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
    return dict(id=call_id(c), judge=c["judge"], pair=p["id"], kind=p["kind"], truth=p["truth"], source=p["source"],
                bytes_x=len(p["x"].encode("utf-8")), bytes_y=len(p["y"].encode("utf-8")),
                files_x=count_git_files(p["x"]), files_y=count_git_files(p["y"]),
                cond=c["cond"], order=c["order"], names=list(names), opt_order=c["opt_order"], opts=list(opts),
                sample=c["sample"], grid=c["grid"], slot=slot, opt_slot=opt_slot, verdict=verdict, **res)


def build_manifest(pairs_path, pairs, judges, k, pilot, todo):
    return {
        "prompt_version": PROMPT_VERSION,
        "system": SYSTEM,
        "question": QUESTION,
        "same": SAME,
        "pairs_sha256": hashlib.sha256(open(pairs_path, "rb").read()).hexdigest(),
        "prices_sha256": hashlib.sha256(open(PRICES_PATH, "rb").read()).hexdigest(),
        "judges": list(judges),
        "k": k,
        "pilot": pilot,
        "n_pairs": len(pairs),
        "planned_calls": [
            {
                "id": call_id(c), "judge": c["judge"], "pair": c["pair"]["id"], "kind": c["pair"]["kind"],
                "truth": c["pair"]["truth"], "source": c["pair"]["source"],
                "bytes_x": len(c["pair"]["x"].encode("utf-8")), "bytes_y": len(c["pair"]["y"].encode("utf-8")),
                "files_x": count_git_files(c["pair"]["x"]), "files_y": count_git_files(c["pair"]["y"]),
                "cond": c["cond"], "order": c["order"], "names": list(c["names"]),
                "opt_order": c["opt_order"], "sample": c["sample"], "grid": c["grid"],
            }
            for c in todo
        ],
    }


def load_ledger(out_path):
    """Read existing JSONL ledger safely; warn and ignore a truncated trailing line from a crash."""
    done, spent_actual, spent_reserved, rows = set(), 0.0, 0.0, []
    if not os.path.exists(out_path):
        return done, spent_actual, spent_reserved, rows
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
        rows.append(row)
        spent_actual += float(row.get("usd") or 0.0)
        spent_reserved += float(row.get("usd_reserved") or 0.0)
        status = row.get("status")
        if status in ("ok", "tie_abstention", "parse_fail"):
            done.add(row["id"])
    return done, spent_actual, spent_reserved, rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pairs", default=os.path.join(HERE, "pairs.jsonl"))
    ap.add_argument("--judges", default=",".join(JUDGES))
    ap.add_argument("--plan", action="store_true", help="print calls and estimated cost; no network")
    ap.add_argument("--mock", action="store_true", help="simulated judge, no network")
    ap.add_argument("--pilot", type=int, default=0, help="only the first N pairs of each kind")
    ap.add_argument("--budget-usd", type=float, help="hard client-side cap (actual + reserved); required for real runs")
    ap.add_argument("--k", type=int, default=K_SAMPLES, help="samples per main-grid cell")
    ap.add_argument("--concurrency", type=int, default=8)
    ap.add_argument("--timeout-s", type=float, default=180, help="per HTTP request")
    ap.add_argument("--deadline-s", type=float, default=6 * 3600, help="whole run; no call starts after it")
    ap.add_argument("--out", default=os.path.join(HERE, "results.jsonl"))
    ap.add_argument("--manifest", help="manifest JSON path (default: <out>.manifest.json)")
    a = ap.parse_args()

    pairs = [json.loads(l) for l in open(a.pairs)]
    if a.pilot:
        seen = {}
        pairs = [p for p in pairs if seen.setdefault(p["kind"], []).append(p) or len(seen[p["kind"]]) <= a.pilot]
    judges = a.judges.split(",") if not a.mock else ["mock"]
    if a.mock:
        JUDGES["mock"] = dict(inp=0, out=0, reason_out=0)
    all_planned = list(calls(pairs, judges, a.k))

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

    if not a.mock and a.budget_usd is None:
        sys.exit("--budget-usd is required for a real run")
    key = os.environ.get("OPENROUTER_API_KEY", "")
    if not a.mock and not key:
        sys.exit("OPENROUTER_API_KEY is not set")

    lock_path = a.out + ".lock"
    lock_fd = open(lock_path, "w")
    try:
        fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit(f"another runner already holds {lock_path}; refusing to double-spend")

    manifest_path = a.manifest or (a.out + ".manifest.json")
    manifest = build_manifest(a.pairs, pairs, judges, a.k, a.pilot, all_planned)
    if os.path.exists(manifest_path):
        prev = json.load(open(manifest_path))
        # Allow upgrading from pilot manifest to full manifest on same pairs/prices/prompt/judges
        for field in ("prompt_version", "system", "question", "same", "pairs_sha256", "prices_sha256"):
            if prev.get(field) != manifest[field]:
                sys.exit(f"manifest mismatch on {field}; refusing to mix runs into {a.out}")
        if a.pilot and prev.get("pilot") != a.pilot:
            sys.exit(f"manifest pilot mismatch ({prev.get('pilot')} vs {a.pilot}); refusing to mix runs")
    with open(manifest_path, "w") as mf:
        json.dump(manifest, mf, indent=1)

    done, spent_actual, spent_reserved, _ = load_ledger(a.out)
    spent = spent_actual + spent_reserved
    todo = [c for c in all_planned if call_id(c) not in done]
    written, lock, stop = 0, threading.Lock(), time.time() + a.deadline_s
    budget = float("inf") if a.mock else a.budget_usd
    ask = ask_mock if a.mock else None
    out = open(a.out, "a")
    stopped_early = False

    def one(c, cap_w):
        nonlocal spent, written
        f = ask or (ask_jev if c["judge"].startswith("typesafe/") else ask_chat)
        try:
            row = record(c, f(c, key, a.timeout_s))
        except Exception as e:
            # Ambiguous failure after/during request: hold reserved worst-case cost until reconciled
            row = record(c, dict(status="transport_error", choice=None, confidence=None, exact_json=False,
                                 finish_reason=None, probs=None, usd=0.0, usd_reserved=round(cap_w, 6),
                                 usd_source="unreconciled_cap", tok_in=None, tok_out=None, tok_reason=None,
                                 served_model=None, response_id=None, ms=0, raw=f"error: {e}"))
        with lock:
            spent += row["usd"] + row["usd_reserved"]
            written += 1
            out.write(json.dumps(row) + "\n")
            out.flush()

    reserved = 0.0
    ex = ThreadPoolExecutor(a.concurrency)
    running = {}
    try:
        for c in todo:
            w = 0.0 if a.mock else est_usd(c, "cap")
            # Wait for in-flight calls to settle if concurrency is full OR freeing reservations could afford w
            while len(running) >= a.concurrency or (running and spent + reserved + w > budget):
                fin, _ = wait(running, timeout=a.timeout_s + 30, return_when=FIRST_COMPLETED)
                if not fin:
                    stopped_early = True
                    print("stopping: a worker outlived its timeout", file=sys.stderr)
                    break
                for fut in fin:
                    reserved -= running.pop(fut)
                    fut.result()  # propagate unexpected worker errors
            if stopped_early:
                break
            if spent + reserved + w > budget or time.time() > stop:
                stopped_early = True
                print(f"stopping: spent+reserved_fail=${spent:.4f}, in_flight=${reserved:.4f}, "
                      f"next_cap=${w:.4f}, budget=${budget}, deadline={'passed' if time.time() > stop else 'ok'}")
                break
            reserved += w
            running[ex.submit(one, c, w)] = w
        if running:
            fin, pending = wait(running, timeout=a.timeout_s + 30)
            for fut in fin:
                fut.result()
            if pending:
                stopped_early = True
                print(f"warning: {len(pending)} worker(s) still pending at shutdown", file=sys.stderr)
    finally:
        out.close()
        ex.shutdown(wait=not stopped_early, cancel_futures=True)
        fcntl.flock(lock_fd.fileno(), fcntl.LOCK_UN)
        lock_fd.close()

    done_after, act_after, res_after, _ = load_ledger(a.out)
    missing = len(all_planned) - len(done_after)
    print(f"done: wrote {written} attempts, complete {len(done_after)}/{len(all_planned)} "
          f"(missing {missing}), actual=${act_after:.4f}, unreconciled_reserved=${res_after:.4f}, out={a.out}")
    if missing > 0:
        sys.exit(3)


if __name__ == "__main__":
    main()
