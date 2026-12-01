#!/usr/bin/env python3
"""
Signal Desk server bot (runs on GitHub Actions, no phone needed).

Every run (every 15 minutes) it:
  1. downloads real 4h / 1h / 15m candles for each symbol in config.json,
  2. applies the same rules as the Signal Desk app
     (4h + 1h trend agree -> 15m pullback to the 20 EMA -> confirming candle -> not stretched),
  3. if there is a BUY or SELL, places a Deriv Multiplier trade with a stop loss
     and take profit (2:1) on your DEMO account.

Secrets come from environment variables DERIV_TOKEN and DERIV_APP_ID
(set them as GitHub repository secrets, never in the code).
Not financial advice. Demo only until you have seen it work.
"""
import json, os, sys, time, urllib.request, urllib.error, datetime as dt

try:
    import websocket          # pip install websocket-client
except ImportError:           # lets the file be imported for testing
    websocket = None

API = "https://api.derivws.com/trading/v1/options"
WS_URLS = ["wss://api.derivws.com/trading/v1/options/ws/public",
           "wss://ws.derivws.com/websockets/v3?app_id=1089"]
HERE = os.path.dirname(os.path.abspath(__file__))
CFG_PATH = os.path.join(HERE, "config.json")
STATE_PATH = os.path.join(HERE, "state.json")
DEFAULT = dict(symbols=["R_75", "frxEURUSD", "frxXAUUSD"], risk_pct=1.0, risk_usd=None,
               max_trades_day=3, max_open=2, account_type="demo", account_id=None,
               allow_real=False, dry_run=False, min_stake=1.0, multiplier=None)
TFS = [("4h", 14400, 500), ("1h", 3600, 1000), ("15m", 900, 1000)]


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


# ------------------------------------------------------------ network helpers
def ws_connect(url):
    return websocket.create_connection(url, timeout=20)


class Conn:
    def __init__(self, url):
        self.ws = ws_connect(url)
        self.n = 0

    def ask(self, msg, timeout=25):
        self.n += 1
        msg = dict(msg)
        msg["req_id"] = self.n
        self.ws.send(json.dumps(msg))
        end = time.time() + timeout
        while time.time() < end:
            m = json.loads(self.ws.recv())
            if m.get("req_id") == self.n:
                if m.get("error"):
                    e = m["error"]
                    raise RuntimeError("%s (%s)" % (e.get("message", "Deriv error"), e.get("code", "")))
                return m
        raise TimeoutError("Deriv did not answer")

    def close(self):
        try:
            self.ws.close()
        except Exception:
            pass


def http_json(method, path, token, app_id):
    req = urllib.request.Request(API + path, method=method, data=(b"" if method == "POST" else None),
                                 headers={"Authorization": "Bearer " + token, "Deriv-App-ID": app_id,
                                          "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read().decode() or "null")
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        try:
            return e.code, json.loads(body)
        except Exception:
            return e.code, {"error": {"message": body[:200]}}


def fetch_candles(sym, gran, count):
    last = None
    for url in WS_URLS:
        c = None
        try:
            c = Conn(url)
            m = c.ask({"ticks_history": sym, "adjust_start_time": 1, "count": count, "end": "latest",
                       "style": "candles", "granularity": gran})
            if m.get("candles"):
                return m["candles"]
        except Exception as e:
            last = e
        finally:
            if c:
                c.close()
    raise RuntimeError("could not download candles for %s: %s" % (sym, last))


# ------------------------------------------------------------ the rules (same as the app)
def ema(a, n):
    k = 2.0 / (n + 1)
    out, p = [], a[0]
    for i, x in enumerate(a):
        p = a[0] if i == 0 else x * k + p * (1 - k)
        out.append(p)
    return out


def prep(cs):
    return dict(o=[float(x["open"]) for x in cs], h=[float(x["high"]) for x in cs],
                l=[float(x["low"]) for x in cs], c=[float(x["close"]) for x in cs],
                t=[int(x["epoch"]) for x in cs])


def trend_arr(d):
    e20, e50 = ema(d["c"], 20), ema(d["c"], 50)
    tr = []
    for i in range(len(d["c"])):
        if i < 50:
            tr.append(0)
        elif e20[i] > e50[i] and d["c"][i] > e50[i]:
            tr.append(1)
        elif e20[i] < e50[i] and d["c"][i] < e50[i]:
            tr.append(-1)
        else:
            tr.append(0)
    d["e20"], d["e50"], d["tr"] = e20, e50, tr


def atr_arr(d):
    tr = []
    for i in range(len(d["c"])):
        pc = d["c"][i - 1] if i else d["c"][i]
        tr.append(max(d["h"][i] - d["l"][i], abs(d["h"][i] - pc), abs(d["l"][i] - pc)))
    out, s = [], 0.0
    for i, x in enumerate(tr):
        s += x
        if i >= 14:
            s -= tr[i - 14]
        out.append(s / 14 if i >= 13 else s / (i + 1))
    d["atr"] = out


def levels(m, i, direction, entry):
    a = m["atr"][i]
    lo = min(m["l"][max(0, i - 7):i + 1])
    hi = max(m["h"][max(0, i - 7):i + 1])
    if direction == 1:
        sl = lo - 0.25 * a
        if entry - sl < a:
            sl = entry - a
    else:
        sl = hi + 0.25 * a
        if sl - entry < a:
            sl = entry + a
    return abs(entry - sl)


def analyze(c4, c1, c15, now):
    """Return dict(signal=0/1/-1, reason, price, risk, bar)."""
    h4, h1, m = prep(c4), prep(c1), prep(c15)
    cur = m["c"][-1]
    forming = m["t"][-1]
    for d in (h4, h1, m):
        for k in ("o", "h", "l", "c", "t"):
            d[k].pop()
    if min(len(h4["c"]), len(h1["c"]), len(m["c"])) < 60:
        return dict(signal=0, reason="not enough candles", bar=None)
    trend_arr(h4); trend_arr(h1); trend_arr(m); atr_arr(m)
    i = len(m["c"]) - 1
    bar = m["t"][i]
    if now - forming > 3600:
        return dict(signal=0, reason="market looks closed", bar=bar)
    t4, t1 = h4["tr"][-1], h1["tr"][-1]
    if t4 == 0 or t4 != t1:
        return dict(signal=0, reason="4h trend %d and 1h trend %d do not agree" % (t4, t1), bar=bar)
    d = t4
    pull = False
    for j in range(max(0, i - 7), i + 1):
        if d == 1 and m["l"][j] <= m["e20"][j]:
            pull = True
        if d == -1 and m["h"][j] >= m["e20"][j]:
            pull = True
    if not pull:
        return dict(signal=0, reason="waiting for a pullback to the 15m 20 EMA", bar=bar)
    conf = (m["c"][i] > m["o"][i] and m["c"][i] > m["e20"][i]) if d == 1 else \
           (m["c"][i] < m["o"][i] and m["c"][i] < m["e20"][i])
    if not conf:
        return dict(signal=0, reason="pulled back, no confirming candle yet", bar=bar)
    if abs(m["c"][i] - m["e20"][i]) > 1.5 * m["atr"][i]:
        return dict(signal=0, reason="too far from the 20 EMA (chasing)", bar=bar)
    return dict(signal=d, reason="signal", price=cur, risk=levels(m, i, d, cur), bar=bar)


# ------------------------------------------------------------ trade planning
def plan_trade(sig, balance, cfg, mults):
    """Pick multiplier + stake so that hitting the stop loss costs about the risk amount."""
    f = sig["risk"] / sig["price"]
    risk = cfg["risk_usd"] if cfg.get("risk_usd") else balance * cfg["risk_pct"] / 100.0
    minstake = cfg["min_stake"]
    if cfg.get("multiplier"):
        M = float(cfg["multiplier"])
    else:
        kmax = min(0.9, risk / minstake)
        ok = [x for x in sorted(mults) if x * f <= kmax]
        if not ok:
            raise ValueError("stop too wide for a risk of $%.2f (smallest multiplier %s)" % (risk, min(mults)))
        M = ok[-1]
    k = M * f
    stake = round(risk / k, 2)
    if stake < minstake:
        stake = minstake
    if stake > balance:
        raise ValueError("need about $%.2f but balance is %.2f" % (stake, balance))
    loss = round(stake * k, 2)
    if loss > stake:
        loss = round(stake * 0.9, 2)
    return dict(M=int(M) if M == int(M) else M, stake=stake, loss=loss, tp=round(2 * loss, 2))


def mult_list(cf, ctype):
    for c in ((cf or {}).get("contracts_for") or {}).get("available", []):
        if c.get("contract_type") == ctype and c.get("multiplier_range"):
            return sorted(float(x) for x in c["multiplier_range"])
    return [10, 20, 30, 50, 100, 200, 300, 500]


def contracts_open_on(portfolio, sym):
    for c in ((portfolio or {}).get("portfolio") or {}).get("contracts", []):
        if any(str(v) == sym for v in c.values()):
            return True
    return False


def count_open(portfolio):
    return len(((portfolio or {}).get("portfolio") or {}).get("contracts", []))


# ------------------------------------------------------------ state
def load_json(path, default):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return default


def save_state(st):
    with open(STATE_PATH, "w") as f:
        json.dump(st, f, indent=1, sort_keys=True)


# ------------------------------------------------------------ main
def pick_account(accts, cfg):
    want = cfg["account_type"]
    if want == "real" and not cfg["allow_real"]:
        raise SystemExit("config.json asks for a real account but allow_real is false. Stopping.")
    c = [a for a in accts if a.get("account_type") == want and a.get("status", "active") == "active"]
    if cfg.get("account_id"):
        c = [a for a in c if a.get("account_id") == cfg["account_id"]]
    return c[0] if c else None


def run(cfg, token, app_id, now=None, state=None):
    now = int(now or time.time())
    st = state if state is not None else load_json(STATE_PATH, {})
    today = dt.datetime.utcfromtimestamp(now).strftime("%Y-%m-%d")
    if st.get("day") != today:
        st["day"], st["count"] = today, 0
    st.setdefault("bars", {})

    code, r = http_json("GET", "/accounts", token, app_id)
    if code != 200 or not isinstance(r, dict) or "data" not in r:
        raise SystemExit("Could not read accounts: %s %s" % (code, json.dumps(r)[:200]))
    acct = pick_account(r["data"], cfg)
    if not acct:
        raise SystemExit("No active %s account found." % cfg["account_type"])
    bal = float(acct["balance"])
    log("account ...%s (%s)" % (str(acct["account_id"])[-3:], acct["account_type"]))

    conn = {"c": None, "portfolio": None}

    def authed():
        if conn["c"] is None:
            code, o = http_json("POST", "/accounts/%s/otp" % acct["account_id"], token, app_id)
            url = ((o or {}).get("data") or {}).get("url")
            if code != 200 or not url:
                raise RuntimeError("could not open trading connection: %s %s" % (code, json.dumps(o)[:160]))
            conn["c"] = Conn(url)
        return conn["c"]

    try:
        for sym in cfg["symbols"]:
            try:
                cs = [fetch_candles(sym, g, n) for _, g, n in TFS]
                sig = analyze(cs[0], cs[1], cs[2], now)
                if not sig["signal"]:
                    log("%s: WAIT, %s" % (sym, sig["reason"]))
                    continue
                if st["bars"].get(sym) == sig["bar"]:
                    log("%s: signal already handled for this candle" % sym)
                    continue
                if st["count"] >= cfg["max_trades_day"]:
                    log("%s: signal, but daily limit (%d) reached" % (sym, cfg["max_trades_day"]))
                    continue
                st["bars"][sym] = sig["bar"]          # one attempt per candle
                c = authed()
                if conn["portfolio"] is None:
                    conn["portfolio"] = c.ask({"portfolio": 1})
                if contracts_open_on(conn["portfolio"], sym):
                    log("%s: signal, but a trade is already open on it" % sym)
                    continue
                if count_open(conn["portfolio"]) >= cfg["max_open"]:
                    log("%s: signal, but %d trades already open" % (sym, cfg["max_open"]))
                    continue
                ctype = "MULTUP" if sig["signal"] == 1 else "MULTDOWN"
                try:
                    cf = c.ask({"contracts_for": sym})
                except Exception:
                    cf = None
                pl = plan_trade(sig, bal, cfg, mult_list(cf, ctype))
                pm = c.ask({"proposal": 1, "contract_type": ctype, "currency": acct["currency"],
                            "underlying_symbol": sym, "amount": pl["stake"], "basis": "stake",
                            "multiplier": pl["M"], "limit_order": {"stop_loss": pl["loss"], "take_profit": pl["tp"]}})
                p = pm.get("proposal") or {}
                if not p.get("id"):
                    raise RuntimeError("no price returned")
                log("%s: %s signal. stake $%s x%s, stop loss -$%s, take profit +$%s" % (
                    sym, "BUY" if sig["signal"] == 1 else "SELL", pl["stake"], pl["M"], pl["loss"], pl["tp"]))
                if cfg["dry_run"]:
                    log("%s: dry run, not buying" % sym)
                    continue
                bm = c.ask({"buy": p["id"], "price": p.get("ask_price", pl["stake"])})
                b = bm.get("buy") or {}
                st["count"] += 1
                conn["portfolio"] = None
                log("%s: TRADE PLACED. contract %s" % (sym, b.get("contract_id")))
            except Exception as e:
                log("%s: not traded: %s" % (sym, e))
    finally:
        if conn["c"]:
            conn["c"].close()
    save_state(st) if state is None else None
    return st


def main():
    token, app_id = os.environ.get("DERIV_TOKEN", ""), os.environ.get("DERIV_APP_ID", "")
    if not token or not app_id:
        sys.exit("Set the DERIV_TOKEN and DERIV_APP_ID secrets first.")
    cfg = dict(DEFAULT)
    cfg.update(load_json(CFG_PATH, {}))
    run(cfg, token, app_id)


if __name__ == "__main__":
    main()
