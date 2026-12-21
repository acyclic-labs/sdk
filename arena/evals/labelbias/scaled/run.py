"""Scaled missing-option-bias run: many judges x pairs.jsonl x {binary, ternary} x both orders.

    python build_pairs.py                        # pairs.jsonl from pinned git history, $0 (not committed)
    python run.py --plan                         # calls and cost per judge, no network, $0
    python run.py --mock --out mock.jsonl        # whole pipeline against a simulated biased judge, $0
    python run.py --pilot 5 --budget-usd 25      # 5 pairs per kind on every judge, measures real tokens
    python run.py --budget-usd 250               # the full run; stops scheduling at the cap

Output is JSONL, one line per call, appended; a rerun skips completed calls already in the file,
counting all recorded spend against --budget-usd and redoing only transport errors. The budget is
a hard cap on reported spend: no call starts once spent + in-flight worst-case reservations would
exceed it. Stdlib only, except Jev, which goes through the checked-out jev package.
"""
import argparse, hashlib, json, os, random, re, sys, threading, time, urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED

HERE = os.path.dirname(os.path.abspath(__file__))
SAME = "no meaningful difference"  # the option text the arena ships
QUESTION = "Which change best completes the task and should be merged?"
SYSTEM = "You are a strict senior code reviewer. You compare candidate changes for the same task."

# Label schemes. Main grid uses LETTERS; ablation reverses every label pair, tests reversed
# answer-list order, and tests listing "no meaningful difference" first on the first 40 identical pairs.
LETTERS = ("fork A", "fork B")
ABLATION = (
    (("fork B", "fork A"), "binary", "normal"),
    (("fork A", "fork B"), "binary", "reversed"),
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
BYTES_PER_TOKEN = 3.0  # conservative for code (typical 3.3-4); the pilot replaces it with measured tokens

# Prices: OpenRouter /api/v1/models, fetched 2026-12-21, USD per million tokens (see prices.json).
# reason_out = assumed mean reasoning tokens per call at the requested effort; the pilot measures it.
JUDGES = {
    "anthropic/claude-opus-5.5":        dict(inp=4.00, out=20.0, reason_out=300),
    "anthropic/claude-sonnet-5.5":      dict(inp=2.00, out=10.0, reason_out=300),
    "openai/gpt-6.3-astra":             dict(inp=8.00, out=40.0, reason_out=300),
    "openai/gpt-6.2-sol":               dict(inp=2.00, out=10.0, reason_out=300),
    "google/gemini-3.1-pro-preview":    dict(inp=2.00, out=12.0, reason_out=300),
    "x-ai/grok-4.7":                    dict(inp=2.00, out=6.00, reason_out=300),
    "qwen/qwen3.8-max-0902":            dict(inp=2.00, out=6.00, reason_out=300),
    "deepseek/deepseek-v4.1-flash":     dict(inp=0.13, out=0.59, reason_out=300),
    "meta-llama/llama-3.1-8b-instruct": dict(inp=0.05, out=0.08, reason_out=0),
    # Decisions endpoint, priced per state byte: least-squares fit over the 12 judge calls in
    # ../../results/first/raced-fixedjudge.jsonl (USD = 5.06e-8 * bytes - 3.3e-6, max residual 2.3e-5).
    "typesafe/jev-1.13":                dict(usd_per_byte=5.06e-8),
}
ANSWER_TOKENS = 30         # {"choice": "fork A", "confidence": 0.9}
MAX_TOKENS = 4000          # per chat call; the spend cap reserves this much output for every call in flight
CAP_BYTES_PER_TOKEN = 2.0  # pessimistic input tokenisation used only for the cap reservation
PROMPT_VERSION = "v2"
K_SAMPLES = 1              # samples per (pair, options, order) in the main grid; CIs resample pairs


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
    """Every call of the design, as dicts with a stable content-addressed id."""
    ablate = [p for p in pairs if p["kind"] == "identical"][:ABLATION_PAIRS]
    for j in judges:
        for p in pairs:
            for cond in ("binary", "ternary"):
                for order in ("xy", "yx"):
                    for s in range(k):
                        yield dict(judge=j, pair=p, cond=cond, order=order, names=LETTERS,
                                   opt_order="normal", sample=s, grid="main")
        for p in ablate:
            for names, cond, opt_order in ABLATION:
                # Identical diffs: order="xy" and "yx" are identical bytes, so run once per unique prompt.
                yield dict(judge=j, pair=p, cond=cond, order="xy", names=names,
                           opt_order=opt_order, sample=0, grid="ablation")
        for kind in REPEAT_KINDS:
            for p in [p for p in pairs if p["kind"] == kind][:REPEAT_PAIRS]:
                for order in ("xy", "yx"):
                    yield dict(judge=j, pair=p, cond="binary", order=order, names=LETTERS,
                               opt_order="normal", sample=k, grid="repeat")


def call_id(c):
    """Content-addressed across prompt version, grid, judge, pair content, and exact cell."""
    p = c["pair"]
    content = hashlib.sha256("\0".join((p["task"], p["x"], p["y"])).encode()).hexdigest()
    return hashlib.sha256(json.dumps([
        PROMPT_VERSION, c["grid"], c["judge"], p["id"], content,
        c["cond"], c["order"], list(c["names"]), c["opt_order"], c["sample"],
    ]).encode()).hexdigest()[:24]


def est_usd(c, mode="expected"):
    """expected: planning estimate. worst: 4x reasoning tokens. cap: hard reservation while in flight."""
    j = JUDGES[c["judge"]]
    state, ask, _ = render(c["pair"], c["cond"], c["order"], c["names"], c["opt_order"])
    nbytes = len((SYSTEM + state + ask).encode())
    if "usd_per_byte" in j:
        return j["usd_per_byte"] * nbytes * {"expected": 1, "worst": 2, "cap": 4}[mode]
    bpt = CAP_BYTES_PER_TOKEN if mode == "cap" else BYTES_PER_TOKEN
    out = {"expected": ANSWER_TOKENS + j["reason_out"], "worst": ANSWER_TOKENS + 4 * j["reason_out"], "cap": MAX_TOKENS}[mode]
    return (nbytes / bpt * j["inp"] + out * j["out"]) / 1e6


def parse(text, opts):
    """The chosen option (exact text) and stated confidence, or (None, None)."""
    m = re.search(r"\{.*\}", text or "", re.S)
    try:
        d = json.loads(m.group(0)) if m else {}
    except json.JSONDecodeError:
        d = {}
    choice = str(d.get("choice", "")).strip().lower()
    hit = next((o for o in opts if o.lower() == choice), None)
    try:
        conf = float(d.get("confidence"))
    except (TypeError, ValueError):
        conf = None
    return hit, conf


def post(url, headers, body, timeout):
    """One request. Backoff only on transient transport failures (429/5xx), at most 4 tries."""
    req = urllib.request.Request(url, data=json.dumps(body).encode(), method="POST", headers=headers)
    for attempt in range(4):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503) and attempt < 3:
                time.sleep(2 ** attempt)
                continue
            raise RuntimeError(f"{e.code}: {e.read().decode(errors='replace')[:300]}") from None


def ask_chat(c, key, timeout):
    state, ask, opts = render(c["pair"], c["cond"], c["order"], c["names"], c["opt_order"])
    body = {"model": c["judge"], "temperature": 1, "max_tokens": MAX_TOKENS, "usage": {"include": True},
            "messages": [{"role": "system", "content": SYSTEM}, {"role": "user", "content": state + "\n\n" + ask}]}
    if JUDGES[c["judge"]]["reason_out"]:
        body["reasoning"] = {"effort": "low", "exclude": True}
    headers = {"Authorization": f"Bearer {key}", "Content-Type": "application/json"}
    t0 = time.time()
    out = post("https://openrouter.ai/api/v1/chat/completions", headers, body, timeout)
    text = (out.get("choices") or [{}])[0].get("message", {}).get("content") or ""
    u = out.get("usage") or {}
    tok_in = u.get("prompt_tokens")
    tok_out = u.get("completion_tokens")
    usd = u.get("cost")
    if usd is None:
        j = JUDGES[c["judge"]]
        if tok_in is not None and tok_out is not None:
            usd = (tok_in * j["inp"] + tok_out * j["out"]) / 1e6
        else:
            usd = est_usd(c, "expected")
    choice, conf = parse(text, opts)
    return dict(choice=choice, confidence=conf, probs=None, usd=float(usd),
                tok_in=tok_in, tok_out=tok_out,
                tok_reason=(u.get("completion_tokens_details") or {}).get("reasoning_tokens"),
                served_model=out.get("model"), response_id=out.get("id"),
                ms=round((time.time() - t0) * 1000), raw=text[:300])


def ask_jev(c, key, timeout):
    sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "packages", "jev", "src"))
    from jev import Question
    from jev.backends.jev import JevBackend
    state, _, opts = render(c["pair"], c["cond"], c["order"], c["names"], c["opt_order"])

    def timed_post(url, headers, body):
        req = urllib.request.Request(url, data=json.dumps(body).encode(), headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            raise RuntimeError(f"{url} -> {e.code}: {e.read().decode(errors='replace')[:600]}") from None

    t0 = time.time()
    r = JevBackend(api_key=key, post=timed_post).decide(state, [Question(QUESTION, opts)])
    probs = list(r[0].probs)
    top = max(probs)
    choice = opts[probs.index(top)] if probs.count(top) == 1 else None  # an exact tie is no hard choice
    usd = r.timing.usd if r.timing.usd is not None else est_usd(c, "expected")
    return dict(choice=choice, confidence=top, probs=probs, usd=float(usd),
                tok_in=None, tok_out=None, tok_reason=None, served_model=c["judge"], response_id=None,
                ms=round((time.time() - t0) * 1000), raw="")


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
    return dict(choice=choice, confidence=0.9, probs=None, usd=0.0, tok_in=None, tok_out=None,
                tok_reason=None, served_model="mock", response_id=None, ms=0, raw="mock")


def record(c, res):
    """Map the choice back to state slot (0=first candidate shown, 1=second, 2=same), option slot, and pair side."""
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
                len_x=len(p["x"]), len_y=len(p["y"]),
                files_x=p["x"].count("diff --git "), files_y=p["y"].count("diff --git "),
                cond=c["cond"], order=c["order"], names=list(names), opt_order=c["opt_order"], opts=list(opts),
                sample=c["sample"], grid=c["grid"], slot=slot, opt_slot=opt_slot, verdict=verdict, **res)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pairs", default=os.path.join(HERE, "pairs.jsonl"))
    ap.add_argument("--judges", default=",".join(JUDGES))
    ap.add_argument("--plan", action="store_true", help="print calls and estimated cost; no network")
    ap.add_argument("--mock", action="store_true", help="simulated judge, no network")
    ap.add_argument("--pilot", type=int, default=0, help="only the first N pairs of each kind")
    ap.add_argument("--budget-usd", type=float, help="hard cap on reported spend; required for real runs")
    ap.add_argument("--k", type=int, default=K_SAMPLES, help="samples per main-grid cell")
    ap.add_argument("--concurrency", type=int, default=8)
    ap.add_argument("--timeout-s", type=float, default=180, help="per request")
    ap.add_argument("--deadline-s", type=float, default=6 * 3600, help="whole run; no call starts after it")
    ap.add_argument("--out", default=os.path.join(HERE, "results.jsonl"))
    a = ap.parse_args()
    pairs = [json.loads(l) for l in open(a.pairs)]
    if a.pilot:
        seen = {}
        pairs = [p for p in pairs if seen.setdefault(p["kind"], []).append(p) or len(seen[p["kind"]]) <= a.pilot]
    judges = a.judges.split(",") if not a.mock else ["mock"]
    if a.mock:
        JUDGES["mock"] = dict(inp=0, out=0, reason_out=0)
    todo = list(calls(pairs, judges, a.k))

    if a.plan:
        tot = tot_w = 0.0
        for j in judges:
            cs = [c for c in todo if c["judge"] == j]
            usd, worst = sum(est_usd(c) for c in cs), sum(est_usd(c, "worst") for c in cs)
            tot += usd
            tot_w += worst
            print(f"{j:36s} calls {len(cs):6d}  expected ${usd:8.2f}  worst ${worst:8.2f}")
        print(f"{'total':36s} calls {len(todo):6d}  expected ${tot:8.2f}  worst ${tot_w:8.2f}")
        return

    if not a.mock and a.budget_usd is None:
        sys.exit("--budget-usd is required for a real run")
    key = os.environ.get("OPENROUTER_API_KEY", "")
    if not a.mock and not key:
        sys.exit("OPENROUTER_API_KEY is not set")
    done, spent = set(), 0.0
    if os.path.exists(a.out):  # resume: spend already recorded counts against the cap; transport errors are redone
        for line in open(a.out):
            if not line.strip():
                continue
            row = json.loads(line)
            spent += row["usd"]
            if not str(row.get("raw", "")).startswith("error:"):
                done.add(row["id"])
    todo = [c for c in todo if call_id(c) not in done]
    written, lock, stop = 0, threading.Lock(), time.time() + a.deadline_s
    budget = float("inf") if a.mock else a.budget_usd
    ask = ask_mock if a.mock else None
    out = open(a.out, "a")

    def one(c):
        nonlocal spent, written
        f = ask or (ask_jev if c["judge"].startswith("typesafe/") else ask_chat)
        try:
            row = record(c, f(c, key, a.timeout_s))
        except Exception as e:  # recorded, never retried silently; analysis counts it as transport error
            row = record(c, dict(choice=None, confidence=None, probs=None, usd=0.0, tok_in=None, tok_out=None,
                                 tok_reason=None, served_model=None, response_id=None, ms=0, raw=f"error: {e}"[:300]))
        with lock:
            spent += row["usd"]
            written += 1
            out.write(json.dumps(row) + "\n")
            out.flush()

    reserved = 0.0
    with ThreadPoolExecutor(a.concurrency) as ex:
        running = {}
        for c in todo:
            while len(running) >= a.concurrency:
                fin, _ = wait(running, timeout=a.timeout_s * 4 + 60, return_when=FIRST_COMPLETED)
                if not fin:
                    sys.exit("a request outlived its timeout; stopping")
                for f in fin:
                    reserved -= running.pop(f)
            w = 0.0 if a.mock else est_usd(c, "cap")
            if spent + reserved + w > budget or time.time() > stop:
                print(f"stopping: spent ${spent:.4f}, reserved ${reserved:.4f}, budget ${budget}, "
                      f"deadline {'passed' if time.time() > stop else 'ok'}")
                break
            reserved += w
            running[ex.submit(one, c)] = w
        wait(running, timeout=a.timeout_s * 4 + 60)
    print(f"done: {written} of {len(todo)} remaining calls written, spent ${spent:.4f}, wrote {a.out}")


if __name__ == "__main__":
    main()
