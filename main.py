#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
g68_taixiu.py — Tool lay du lieu TAI XIU HU va TAI XIU MD5 (68gamebai68.info)

Tinh nang:
  * dang nhap bang tai khoan (sdt + mat khau) hoac token
  * lay lich su phien (50 phien gan nhat) cua ca 2 ban
  * nghe realtime: moi phien ket thuc -> dice + Tai/Xiu (+ md5 key cua ban MD5)
  * HTTP API: /api/history /api/latest /api/sessions /api/stats /api/stream
  * dashboard HTML o trang chu
  * webhook (POST JSON moi phien) + luu JSONL

Cai dat:
    pip install websocket-client

RENDER (chay 24/7): dat bien moi truong G68_PHONE, G68_PASSWORD roi chay `python main.py`
                    (khong can tham so) -> tu dang nhap + mo API tren $PORT.

Dung (may local):
    python3 g68_taixiu.py login --phone 0339827724 --password 'matkhau'
    python3 g68_taixiu.py history --game all
    python3 g68_taixiu.py watch
    python3 g68_taixiu.py serve --port 8787

Luu y: tool dung dung protocol cua client (pomelo + protobuf), tai khoan cua ban
       chi dung de dang nhap/doc du lieu, khong dat cuoc.
"""
import argparse, base64, json, os, random, re, sqlite3, struct, sys, threading
import time, zlib
import hashlib, math
from datetime import datetime, timedelta, timezone
import urllib.request

try:
    import websocket  # pip install websocket-client
except Exception:
    websocket = None

# ======================================================================
# CONFIG
# ======================================================================
APP_DIR = os.path.expanduser("~/.g68")
CFG_FILE = os.path.join(APP_DIR, "config.json")
DB_FILE = os.path.join(APP_DIR, "sessions.db")

AUTH_SUFFIX = ".au.qnwxdhwica.com"
CONNECT_SUFFIX = ".cq.qnwxdhwica.com"
AUTH_FALLBACK = "https://5ekxbxbo50qzeq.au.qnwxdhwica.com"
CHANNEL = 85
ORIGIN = "https://68gamebai68.info"

# bang choi: alias -> (ten hien thi, handler)
GAMES = {
    "hu":  {"name": "Tài Xỉu Hũ",  "handler": "mnshaibao.mnshaibaohandler", "kindid": 1001,
            "end_route": "mnsbgameend",  "end_proto": "MNShaiBaoGameEnd", "status_proto": "MNShaiBaoStatusPlay"},
    "md5": {"name": "Tài Xỉu MD5", "handler": "mnmdsb.mnmdsbhandler", "kindid": 1005,
            "end_route": "mnmdsbgameend", "end_proto": "MNMD5SBGameEnd", "status_proto": "MNMD5SBStatusPlay"},
}
GAME_BY_END_ROUTE = {g["end_route"]: k for k, g in GAMES.items()}

# ======================================================================
# PROTO SCHEMA (tach tu bundle client, da nen)
# ======================================================================
SCHEMA_B64 = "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"

SCALARS = {"sint32", "int32", "uint32", "sint64", "int64", "uint64", "bool",
           "string", "bytes", "float", "double", "fixed32", "fixed64",
           "sfixed32", "sfixed64"}
WIRE = {"sint32": 0, "int32": 0, "uint32": 0, "sint64": 0, "int64": 0, "uint64": 0,
        "bool": 0, "string": 2, "bytes": 2, "message": 2,
        "float": 5, "fixed32": 5, "double": 1, "fixed64": 1,
        "sfixed32": 5, "sfixed64": 1}
REPEATED_OVERRIDE = {
    "MNShaiBaoGameEnd": {"poker": (1, "sint32")},
    "MNMD5SBGameEnd": {"poker": (1, "sint32")},
}


def _load_schema():
    raw = json.loads(zlib.decompress(base64.b64decode(SCHEMA_B64)).decode())

    def resolve(expr):
        if expr.startswith("msg:"):
            return ("message", expr[4:])
        m = re.match(r'e\.(\w+)\(\)$', expr)
        if m and m.group(1) in SCALARS:
            return (m.group(1), None)
        return ("unknown", None)

    schema = {}
    for tname, fields in raw.items():
        fm = {}
        for fname, f in fields.items():
            kind, sub = resolve(f["expr"])
            fm[f["num"]] = {"name": fname, "kind": kind, "sub": sub, "rep": f["repeated"]}
        for fname, (num, kind) in REPEATED_OVERRIDE.get(tname, {}).items():
            fm[num] = {"name": fname, "kind": kind, "sub": None, "rep": True}
        schema[tname] = fm
    return schema


SCHEMA = _load_schema()


# ======================================================================
# protobuf codec
# ======================================================================
def wvarint(n):
    out = bytearray()
    n &= (1 << 64) - 1
    while True:
        b = n & 0x7F
        n >>= 7
        out.append(b | (0x80 if n else 0))
        if not n:
            return bytes(out)


def rvarint(buf, pos):
    shift = 0
    val = 0
    while True:
        b = buf[pos]; pos += 1
        val |= (b & 0x7F) << shift
        if not b & 0x80:
            return val, pos
        shift += 7


def zz_enc(n):
    return (n << 1) ^ (n >> 63) if n < 0 else (n << 1)


def zz_dec(n):
    return (n >> 1) ^ -(n & 1)


def skip(buf, pos, wt):
    if wt == 0:
        _, pos = rvarint(buf, pos)
        return pos
    if wt == 2:
        ln, pos = rvarint(buf, pos)
        return pos + ln
    if wt == 5:
        return pos + 4
    if wt == 1:
        return pos + 8
    return len(buf)


def pb_decode(tname, buf):
    if tname not in SCHEMA:
        return {"_raw": bytes(buf).hex()}
    fields = SCHEMA[tname]
    out = {}
    pos, end = 0, len(buf)
    while pos < end:
        key, pos = rvarint(buf, pos)
        num, wt = key >> 3, key & 7
        f = fields.get(num)
        if f is None:
            pos = skip(buf, pos, wt); continue
        kind = f["kind"]
        if wt == 0:
            val, pos = rvarint(buf, pos)
            if kind in ("sint32", "sint64"):
                val = zz_dec(val)
            elif kind == "bool":
                val = bool(val)
            elif kind == "int32" and val >= (1 << 31):
                val -= 1 << 32
        elif wt == 2:
            ln, pos = rvarint(buf, pos)
            raw = bytes(buf[pos:pos + ln]); pos += ln
            if f["rep"] and kind not in ("message", "string", "bytes"):
                vals, p2 = [], 0
                while p2 < len(raw):
                    v, p2 = rvarint(raw, p2)
                    if kind in ("sint32", "sint64"):
                        v = zz_dec(v)
                    vals.append(v)
                out.setdefault(f["name"], []).extend(vals)
                continue
            if kind == "message":
                val = pb_decode(f["sub"], raw)
            elif kind == "string":
                val = raw.decode("utf-8", "replace")
            else:
                val = raw.hex()
        elif wt == 5:
            val = struct.unpack("<f", bytes(buf[pos:pos + 4]))[0]; pos += 4
        elif wt == 1:
            val = struct.unpack("<d", bytes(buf[pos:pos + 8]))[0]; pos += 8
        else:
            pos = skip(buf, pos, wt); continue
        if f["rep"]:
            out.setdefault(f["name"], []).append(val)
        else:
            out[f["name"]] = val
    return out


def pb_encode(tname, obj):
    if tname not in SCHEMA:
        return b""
    fields = SCHEMA[tname]
    byname = {f["name"]: (num, f) for num, f in fields.items()}
    out = bytearray()
    for k, v in (obj or {}).items():
        if k not in byname or v is None:
            continue
        num, f = byname[k]
        kind = f["kind"]
        vals = v if isinstance(v, list) else [v]
        for item in vals:
            out += wvarint((num << 3) | WIRE.get(kind, 2))
            if kind == "message":
                b = pb_encode(f["sub"], item)
                out += wvarint(len(b)) + b
            elif kind == "string":
                b = item.encode() if isinstance(item, str) else str(item).encode()
                out += wvarint(len(b)) + b
            elif kind == "bytes":
                b = bytes(item)
                out += wvarint(len(b)) + b
            elif kind == "bool":
                out += wvarint(1 if item else 0)
            elif kind in ("sint32", "sint64"):
                out += wvarint(zz_enc(int(item)))
            elif kind == "float":
                out += struct.pack("<f", float(item))
            elif kind == "double":
                out += struct.pack("<d", float(item))
            elif kind in ("fixed32", "sfixed32"):
                out += struct.pack("<I", int(item) & 0xFFFFFFFF)
            elif kind in ("fixed64", "sfixed64"):
                out += struct.pack("<Q", int(item) & 0xFFFFFFFFFFFFFFFF)
            else:
                out += wvarint(int(item))
    return bytes(out)


# ======================================================================
# config
# ======================================================================
def load_cfg():
    if os.path.exists(CFG_FILE):
        try:
            return json.load(open(CFG_FILE))
        except Exception:
            return {}
    return {}


def save_cfg(cfg):
    os.makedirs(APP_DIR, exist_ok=True)
    with open(CFG_FILE, "w") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=1)
    try:
        os.chmod(CFG_FILE, 0o600)
    except Exception:
        pass


def format_phone(p):
    p = str(p).strip().replace(" ", "").replace("-", "").replace("+", "")
    while p.startswith("0"):
        p = p[1:]
    return "0084" + p


# ======================================================================
# HTTP login
# ======================================================================
def http_post(url, payload, timeout=15):
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json;charset=UTF-8",
                 "User-Agent": "Mozilla/5.0", "Origin": ORIGIN})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "replace"))


def discover_auth(count=8):
    for host in [AUTH_FALLBACK] + ["https://" + "".join(random.choice("cdefghijklmnopqrstuvwxyz56789")
                                                        for _ in range(random.randint(4, 12)))
                                   + AUTH_SUFFIX for _ in range(count)]:
        try:
            r = http_post(host.rstrip("/") + "/captcha/get", {}, timeout=8)
            if isinstance(r, dict) and r.get("code") == 200:
                return host.rstrip("/")
        except Exception:
            continue
    return None


def api_login(phone, password, auth=None):
    cfg = load_cfg()
    auth = (auth or cfg.get("auth") or discover_auth() or AUTH_FALLBACK).rstrip("/")
    body = {"lang": 3, "platform": 3, "device": 101, "token": "", "referral": "",
            "channel": CHANNEL, "phone": format_phone(phone), "password": password,
            "captcha": "", "sid": ""}
    r = http_post(auth + "/logon", body, timeout=20)
    if r.get("code") != 200:
        tips = {
            60010: "sai so dien thoai / mat khau",
            60041: "IP nay het luot dang ky guest",
            60043: "token het han / dang nhap noi khac",
            60050: "can captcha",
        }
        raise RuntimeError("login that bai: code=%s (%s)" % (r.get("code"), tips.get(r.get("code"), r.get("msg") or "")))
    d = r["data"]
    cfg.update({"phone": phone, "password": password, "auth": auth,
                "token": d.get("token"), "user_id": (d.get("account") or {}).get("user_id"),
                "token_at": int(time.time())})
    save_cfg(cfg)
    return cfg


def ensure_token(cfg):
    if not cfg.get("token"):
        if cfg.get("phone") and cfg.get("password"):
            return api_login(cfg["phone"], cfg["password"], cfg.get("auth"))
        raise RuntimeError("chua dang nhap: chay 'login --phone ... --password ...'")
    return cfg


# ======================================================================
# pomelo client
# ======================================================================
PKG_HS, PKG_HS_ACK, PKG_HB, PKG_DATA, PKG_KICK = 1, 2, 3, 4, 5
M_REQ, M_NOTIFY, M_RESP, M_PUSH = 0, 1, 2, 3


def pkg(t, body=b""):
    return bytes([t]) + len(body).to_bytes(3, "big") + body


def gen_connect_host():
    tpl = "-a-b-0-"
    while "-" in tpl:
        tpl = tpl.replace("-", "".join(random.choice("cdefghijklmnopqrstuvwxyz56789")
                                       for _ in range(random.randint(1, 5))), 1)
    return tpl + CONNECT_SUFFIX


def norm_route(r):
    return re.sub(r"\d+", "", r or "")


class Pomelo(object):
    def __init__(self, cfg, on_push=None, on_log=None):
        self.cfg = cfg
        self.on_push = on_push
        self.on_log = on_log or (lambda m: None)
        self.ws = None
        self.dict = {}
        self.serializer = "protobuf"
        self.hb = 15
        self.msg_id = 0
        self.pending = {}
        self.lock = threading.Lock()
        self.alive = True
        self.connected = False
        self.logged_on = False
        self.handlers = []          # route re-enter sau khi reconnect
        self.cfg = ensure_token(cfg)
        self._th = None

    # ---------------- low level ----------------
    def _read_frame(self):
        fr = self.ws.recv()
        if isinstance(fr, str):
            fr = fr.encode()
        return fr[0], fr[4:]

    def connect(self, timeout=20):
        if websocket is None:
            raise RuntimeError("thieu thu vien: pip install websocket-client")
        err = None
        for _ in range(5):
            url = "wss://" + gen_connect_host()
            try:
                self.ws = websocket.create_connection(
                    url, timeout=timeout, suppress_origin=True,
                    header=["Origin: " + ORIGIN])
                self.on_log("socket: " + url)
                break
            except Exception as e:
                err = e
                time.sleep(1)
        else:
            raise RuntimeError("khong ket noi duoc socket: %s" % err)

        hs = json.dumps({"sys": {"platform": "js-websocket",
                                 "clientBuildNumber": "0.0.1", "clientVersion": ""}}).encode()
        self.ws.send_binary(pkg(PKG_HS, hs))
        t, body = self._read_frame()
        info = json.loads(body.decode("utf-8", "replace"))
        if info.get("code") != 200:
            raise RuntimeError("handshake fail: %s" % info)
        sysinfo = info.get("sys") or {}
        self.dict = sysinfo.get("dict") or {}
        self.serializer = sysinfo.get("serializer") or "protobuf"
        self.hb = sysinfo.get("heartbeat") or 15
        self.ws.send_binary(pkg(PKG_HS_ACK))
        self.connected = True
        self.alive = True
        threading.Thread(target=self._hb_loop, daemon=True).start()
        if self._th is None or not self._th.is_alive():
            self._th = threading.Thread(target=self._loop, daemon=True)
            self._th.start()
        return True

    def _hb_loop(self):
        while self.alive and self.connected:
            time.sleep(self.hb)
            try:
                self.ws.send_binary(pkg(PKG_HB))
            except Exception:
                return

    def _loop(self):
        while self.alive:
            try:
                t, body = self._read_frame()
            except Exception:
                self.connected = False
                if self.on_log:
                    self.on_log("socket dong")
                return
            if t != PKG_DATA:
                continue
            try:
                head = body[0]
                mtype = (head >> 1) & 7
                compress = head & 1
                i = 1
                mid = 0
                if mtype in (M_REQ, M_RESP):
                    mid, i = rvarint(body, i)
                route = None
                if mtype in (M_REQ, M_NOTIFY, M_PUSH):
                    if compress:
                        rid = int.from_bytes(body[i:i + 2], "big"); i += 2
                        route = self.dict.get(rid)
                    else:
                        rl = body[i]; i += 1
                        route = body[i:i + rl].decode("utf-8", "replace"); i += rl
                payload = bytes(body[i:])
            except Exception:
                continue
            if mtype == M_RESP and mid in self.pending:
                item = self.pending[mid]
                item[2] = payload
                item[0].set()
            elif mtype in (M_PUSH, M_NOTIFY):
                if self.on_push:
                    try:
                        self.on_push(route, payload)
                    except Exception:
                        pass

    def request(self, route, obj=None, proto=None, timeout=12):
        payload = pb_encode(proto, obj or {}) if (proto and self.serializer == "protobuf") else b""
        with self.lock:
            self.msg_id += 1
            mid = self.msg_id
        rid = self.dict.get(norm_route(route)) or self.dict.get(route)
        if rid:
            body = bytes([(M_REQ << 1) | 1]) + wvarint(mid) + int(rid).to_bytes(2, "big") + payload
        else:
            rb = route.encode()
            body = bytes([(M_REQ << 1)]) + wvarint(mid) + bytes([len(rb)]) + rb + payload
        ev = threading.Event()
        self.pending[mid] = [ev, route, None]
        self.ws.send_binary(pkg(PKG_DATA, body))
        ev.wait(timeout)
        item = self.pending.pop(mid, None)
        return item[2] if item else None

    # ---------------- auth / rooms ----------------
    def logon(self):
        raw = self.request("connector.logon",
                           {"platform": 3, "device": 101, "token": self.cfg["token"],
                            "channel": str(CHANNEL)},
                           proto="LogonReq", timeout=15)
        d = pb_decode("LogonResponse", raw) if raw else {}
        if d.get("code") != 200:
            self.on_log("logon socket code=%s -> dang nhap lai" % d.get("code"))
            cfg = load_cfg()
            if cfg.get("phone") and cfg.get("password"):
                self.cfg = api_login(cfg["phone"], cfg["password"], cfg.get("auth"))
                raw = self.request("connector.logon",
                                   {"platform": 3, "device": 101, "token": self.cfg["token"],
                                    "channel": str(CHANNEL)},
                                   proto="LogonReq", timeout=15)
                d = pb_decode("LogonResponse", raw) if raw else {}
            if d.get("code") != 200:
                raise RuntimeError("logon socket that bai: %s" % d)
        self.logged_on = True
        return d

    def enter(self, alias):
        h = GAMES[alias]["handler"] + ".entergameroom"
        if h not in self.handlers:
            self.handlers.append(h)
        raw = self.request(h, {}, timeout=12)
        return pb_decode("EnterGameRoomResponse", raw) if raw else {}

    def re_enter_all(self):
        for h in list(self.handlers):
            try:
                self.request(h, {}, timeout=10)
            except Exception:
                pass

    def fetch_history(self, alias, timeout=12):
        h = GAMES[alias]["handler"] + ".reqpokerinfo"
        raw = self.request(h, {}, timeout=timeout)
        if not raw:
            return None
        d = pb_decode("MNShaiBaoRecordList", raw)
        # server tra ve cu -> moi, dao lai cho dong nhat (moi nhat truoc)
        return list(reversed([r.get("systemCardList") or [] for r in (d.get("recordList") or [])]))

    def close(self):
        self.alive = False
        self.connected = False
        try:
            self.ws.close()
        except Exception:
            pass


# ======================================================================
# data helpers
# ======================================================================
def classify(dice):
    if not dice or len(dice) < 3:
        return None, None, None
    total = sum(dice)
    result = "TÀI" if total >= 11 else "XỈU"
    triple = len(set(dice)) == 1
    return total, result, triple


def to_record(alias, dice, round_no=None, md5=None, ts=None):
    total, result, triple = classify(dice)
    return {"game": alias, "name": GAMES[alias]["name"], "round": round_no,
            "dice": list(dice), "total": total, "result": result,
            "triple": bool(triple), "md5": md5,
            "ts": ts or int(time.time())}


def pattern_stats(records):
    """records: newest first -> tra ve thong ke cau"""
    seq = [r["result"] for r in reversed(records) if r.get("result")]
    if not seq:
        return {}
    cnt_t = seq.count("TÀI")
    streak, cur = 0, seq[-1]
    for x in reversed(seq):
        if x == cur:
            streak += 1
        else:
            break
    # cau bet (so lan lap lai cua cung 1 cua lien tiep)
    runs, last, n = [], None, 0
    for x in seq:
        if x == last:
            n += 1
        else:
            if last:
                runs.append(n)
            last, n = x, 1
    runs.append(n)
    transitions = sum(1 for a, b in zip(seq, seq[1:]) if a != b)
    return {
        "n": len(seq),
        "tai": cnt_t, "xiu": len(seq) - cnt_t,
        "tai_pct": round(cnt_t * 100.0 / len(seq), 1),
        "streak_side": cur, "streak_len": streak,
        "pattern_1_1": round(transitions * 100.0 / max(1, len(seq) - 1), 1),
        "avg_run": round(sum(runs) / len(runs), 2),
        "runs": runs[-12:],
    }


def vn_iso(ts):
    """unix ts -> '2026-12-12T07:37:12.684+07:00' (gio Viet Nam)"""
    if not ts:
        return None
    ts = float(ts)
    t = time.gmtime(ts + 7 * 3600)
    ms = int(round((ts - int(ts)) * 1000))
    return "%04d-%02d-%02dT%02d:%02d:%02d.%03d+07:00" % (
        t.tm_year, t.tm_mon, t.tm_mday, t.tm_hour, t.tm_min, t.tm_sec, ms)


def predict_next(records):
    """Doan phien tiep theo. records: moi nhat truoc.
    Mo hinh gop: ty le nen + markov duoi 1..4 phien + xu huong do dai chuoi."""
    seq = [r["result"] for r in reversed(records) if r.get("result")]
    n = len(seq)
    out = {"ok": False, "n": n, "mau": n, "p_tai": 50.0, "p_xiu": 50.0,
           "du_doan": None, "do_tin_cay": 0,
           "ly_do": "chưa đủ dữ liệu (cần tối thiểu 12 phiên)"}
    if n < 12:
        return out

    samples = [(seq.count("TÀI") / float(n), 0.6)]     # (p_tai, trong so)

    for k in range(1, min(4, n // 4) + 1):             # markov theo duoi
        suf = tuple(seq[-k:])
        nxt = [seq[i] for i in range(k, n) if tuple(seq[i - k:i]) == suf]
        if len(nxt) >= 4:
            samples.append((nxt.count("TÀI") / float(len(nxt)), 0.5 + 0.35 * k))

    run, side = 1, seq[-1]                             # do dai chuoi hien tai
    for i in range(n - 1, 0, -1):
        if seq[i] == seq[i - 1]:
            run += 1
        else:
            break
    cap = min(run, 5)
    same_run = total_run = 0                           # xac suat tiep dien sau cap phien cung cua
    for i in range(cap - 1, n - 1):
        if all(seq[j] == side for j in range(i - cap + 1, i + 1)):
            total_run += 1
            if seq[i + 1] == side:
                same_run += 1
    p_same = None
    if total_run >= 4 and cap >= 2:
        p_same = same_run / float(total_run)
        samples.append((p_same if side == "TÀI" else 1 - p_same, 0.9))

    transitions = sum(1 for a, b in zip(seq, seq[1:]) if a != b)
    alt = transitions / float(max(1, n - 1))

    w = sum(x[1] for x in samples)
    p_tai = sum(p * ww for p, ww in samples) / w
    # co lai ve 50% khi mau con it (tranh tu tin ao voi 8-20 phien)
    p_tai = 0.5 + (p_tai - 0.5) * min(1.0, n / 50.0)
    p_tai = min(0.72, max(0.28, p_tai))

    conf = int(round(abs(p_tai - 0.5) * 200))
    parts = ["mẫu %d phiên" % n,
             "Tài %d%% / Xỉu %d%%" % (round(seq.count("TÀI") * 100.0 / n),
                                      round((n - seq.count("TÀI")) * 100.0 / n))]
    if run >= 2:
        parts.append("chuỗi %s ×%d" % (side, run))
    if alt >= 0.55:
        parts.append("cầu 1-1 %.0f%%" % (alt * 100))
    if p_same is not None:
        parts.append("sau nhịp ×%d: tiếp %.0f%%" % (cap, p_same * 100))
    out.update({"ok": True, "p_tai": round(p_tai * 100, 1),
                "p_xiu": round((1 - p_tai) * 100, 1),
                "du_doan": "tai" if p_tai >= 0.5 else "xiu",
                "do_tin_cay": conf, "ly_do": " · ".join(parts)})
    return out


# ======================================================================
# Prediction model for the two new endpoints (independent of predict_next)
# ======================================================================
def prediction_signal(alias, state, next_round):
    # Bayesian uses every recorded outcome; the pattern rules need only the tail.
    seq = [1 if c == "t" else 0 for c in state["tail"]]
    if not seq:
        # Chua co chuoi (ngay sau reset) -> tra trung tinh, khong vo.
        return {"round": next_round, "side": "t", "confidence": 50.0, "caution": False}
    # Bayesian retains lifetime counts, just like bot.pylc after history reset.
    total = state["tai"] + state["xiu"]
    n = state.get("history_n", total)
    p_bayes = (1 + state["tai"]) / (2 + total)
    hmm = 0
    if len(seq) >= 8:
        last = seq[-1]
        streak = 0
        for x in reversed(seq):
            if x != last:
                break
            streak += 1
        h = 0.0
        if streak >= 4:
            h += min(1.2, streak * 0.25)
        if seq[-6:] in ([1, 0, 1, 0, 1, 0], [0, 1, 0, 1, 0, 1]):
            h -= 1.0
        if seq[-7:-1].count(last) <= 2:
            h -= 0.8
        if len(set(seq[-6:])) == 2 and streak <= 2:
            h *= 0.5
        hmm = 1 if h > 0.4 else (-1 if h < -0.4 else 0)

    if alias == "md5":
        # Hash the ID of the predicted round, NOT its unknown future MD5 key.
        h = hashlib.md5(str(next_round).encode("utf-8")).hexdigest()
        third = 1.0 if int(h[-1], 16) < 8 else -1.0
        if n > 40:
            third *= 0.4
    else:
        # First-order Markov, Laplace smoothing; no MD5 on the green table.
        # Estimate P(TAI | last outcome) from observed consecutive transitions.
        last = state["tail"][-1]
        counts = state["transitions"][last]
        p_markov = (1 + counts["t"]) / (2 + counts["t"] + counts["x"])
        third = 2 * p_markov - 1

    w = min(1.5, max(0.3, state["bandit"]))
    # All three models receive the same W/L update in the supplied algorithm.
    if n < 25:
        score = (p_bayes - 0.5) * 4 + hmm * 3 + third * 2
    else:
        score = (p_bayes - 0.5) * 6 * w + hmm * 2 * w + third * w
    prob = 1 / (1 + math.exp(-score))
    recent = seq[-30:]
    p = sum(recent) / len(recent)
    entropy = -(p * math.log2(p) + (1 - p) * math.log2(1 - p)) if 0 < p < 1 else 0.0
    return {"round": next_round, "side": "t" if prob >= 0.5 else "x",
            "confidence": round(min(95, 50 + abs(score) * 18), 2),
            "caution": n >= 25 and entropy > 0.92}


def new_prediction_state():
    return {"last": None, "tai": 0, "xiu": 0, "tail": "", "bandit": 0.0,
            "transitions": {"t": {"t": 0, "x": 0}, "x": {"t": 0, "x": 0}},
            "pending": None, "history_n": 0, "caution_results": [],
            "needs_refill": False}


def prediction_observe(alias, state, rnd, symbol):
    # Never settle a prediction with a different round or count a duplicate.
    last = state["last"]
    if last is not None and rnd <= last:
        return False
    # Migrate existing prediction_state JSON without discarding stored models.
    state.setdefault("history_n", state["tai"] + state["xiu"])
    caution_results = state.setdefault("caution_results", [])
    # During a refill, count new live outcomes once, but do not issue or
    # settle forecasts until the fresh server history is installed.
    if state.get("needs_refill", False):
        state["tai" if symbol == "t" else "xiu"] += 1
        state["last"] = rnd
        return False
    reset = False
    pending = state["pending"]
    if pending and pending["round"] == rnd:
        win = pending["side"] == symbol
        state["bandit"] = state["bandit"] * 0.95 + (0.15 if win else -0.20)
        # bot.pylc: only settle predictions that were marked caution.
        if pending.get("caution", False):
            caution_results.append(int(win))
            del caution_results[:-10]
            if len(caution_results) == 10:
                wins = sum(caution_results)
                reset = (10 - wins) >= 8
    if last is not None and rnd == last + 1 and state["tail"]:
        state["transitions"][state["tail"][-1]][symbol] += 1
    elif last is not None:
        # Missing rounds must not create a fake consecutive pattern.
        state["tail"] = ""
    state["tai" if symbol == "t" else "xiu"] += 1
    state["history_n"] += 1
    state["tail"] = (state["tail"] + symbol)[-30:]
    state["last"] = rnd
    if reset:
        # Keep lifetime Bayesian/Bandit state and the live round watermark.
        # Rebuild only the prediction history from a fresh server response.
        state["history_n"] = 0
        state["tail"] = ""
        state["transitions"] = {"t": {"t": 0, "x": 0}, "x": {"t": 0, "x": 0}}
        state["caution_results"] = []
        state["pending"] = None
        state["needs_refill"] = True
    else:
        state["pending"] = prediction_signal(alias, state, rnd + 1)
    return reset


# ======================================================================
# in-memory prediction feed: tu dong cap nhat + du doan ngay lap tuc
# ======================================================================
SYNTH_BASE = 10 ** 9    # moc tam khi chua biet so phien that


def _valid_dice(d):
    return (isinstance(d, (list, tuple)) and len(d) == 3
            and all(isinstance(x, int) and 1 <= x <= 6 for x in d))


class PredictionFeed(object):
    """Bo nao cua 1 ban.

    - Thread nen nap lich su server vao day (moi ~1.2s), socket push cung
      day vao day. Vua co phien moi -> cap nhat model + xuat snapshot NGAY.
    - Endpoint HTTP chi doc snapshot trong RAM: khong SQLite, khong mang,
      khong lock -> khong the treo du server game cham hay DB ban.
    """

    def __init__(self, alias, store=None, log=None):
        self.alias = alias
        self.store = store
        self.log = log or (lambda m: None)
        self.state = new_prediction_state()
        self.rounds = []              # tang dan [(round, dice tuple)]
        self.dice_by_round = {}
        self.md5_by_round = {}
        self.push_rounds = {}         # phien nhan tu socket (giu 400 phien moi nhat)
        self.hist = []                # dice moi nhat truoc
        self.hist_round = None        # so phien cua hist[0]
        self.hist_at = 0.0
        self.last_round = 0
        self.round_at = 0.0
        self.anchor_known = False
        self.version = 0
        self.lock = threading.RLock()
        self.cond = threading.Condition(self.lock)
        self.snap = self._empty_snapshot()
        self.fetches = 0
        self.fail = 0
        self._restore()

    # ---------------- khoi tao / snapshot ----------------
    def _empty_snapshot(self):
        return {"version": 0, "phienhientai": None, "pending": None,
                "round_known": False, "updated": 0.0, "round_at": 0.0,
                "ketqua": None, "xucxac": [], "tong": None, "md5": None,
                "tail": "", "count": 0}

    def snapshot(self):
        """Doc khong lock: writer luon thay ca dict, khong sua tai cho."""
        return self.snap

    def wait_change(self, version, timeout):
        """Long-poll: cho toi khi co phien moi (hoac het timeout)."""
        with self.cond:
            if self.version != version:
                return True
            return self.cond.wait_for(lambda: self.version != version,
                                      timeout=max(0.0, min(float(timeout), 30.0)))

    def _restore(self):
        """Khoi phuc nhanh tu DB (live + state) de co du doan ngay khi restart."""
        if self.store is None:
            return
        try:
            rows = self.store.live(self.alias, 200)
        except Exception:
            return
        rows = [r for r in reversed(rows) if r.get("round") and _valid_dice(r.get("dice"))]
        if not rows:
            return
        with self.lock:
            for r in rows:
                rnd, dice = int(r["round"]), tuple(r["dice"])
                self.push_rounds[rnd] = dice
                if r.get("md5"):
                    self.md5_by_round[rnd] = r["md5"]
                self._observe(rnd, dice, replay_on_reset=False)
            self.anchor_known = bool(self.rounds)
            self._publish()

    # ---------------- nap du lieu ----------------
    def feed_history(self, items):
        """Nhan list dice moi-nhat-truoc tu server. Tra True neu co thay doi."""
        if not items:
            return False
        cleaned = []
        for d in items:
            if not _valid_dice(d):
                return False          # khong day du 3 xuc xac -> khong doan so phien
            cleaned.append(tuple(d))
        with self.lock:
            if cleaned == self.hist:
                self.hist_at = time.time()
                return False
            base = self._align(cleaned)
            anchor = base is not None
            if not anchor:
                if self.anchor_known and self.rounds:
                    return False          # history la/khong khop -> giu moc cu
                base = SYNTH_BASE
            rows = [(base - i, d) for i, d in enumerate(cleaned)]
            rows = [x for x in rows if x[0] > 0]
            if len(rows) != len(cleaned):
                rows = [(SYNTH_BASE - i, d) for i, d in enumerate(cleaned)]
                anchor = False
            rows.reverse()             # tang dan
            if not self._install(rows):
                return False
            self.hist = cleaned
            self.hist_round = base if anchor else None
            self.hist_at = time.time()
            self.anchor_known = anchor
            return True

    def push(self, rnd, dice, md5=None, ts=None):
        """Nhan ket qua tu socket -> cap nhat + du doan lai ngay."""
        if not rnd:
            return
        try:
            rnd = int(rnd)
        except (TypeError, ValueError):
            return
        if not _valid_dice(dice):
            return
        dice = tuple(dice)
        with self.lock:
            self.push_rounds[rnd] = dice
            if md5:
                self.md5_by_round[rnd] = md5
            if len(self.push_rounds) > 400:
                for r in sorted(self.push_rounds)[:-400]:
                    self.push_rounds.pop(r, None)
                    self.md5_by_round.pop(r, None)
            # Chua biet so phien that ma push den -> neo lai bang cach khop xuc xac
            if not self.anchor_known and self.hist:
                try:
                    i = self.hist.index(dice)
                except ValueError:
                    i = None
                if i is None:
                    # push moi hon history: chua biet khoang cach -> de vong
                    # history ke tiep tu khop (tranh doan bua so phien)
                    rows = []
                else:
                    base = rnd + i
                    rows = [(base - j, d) for j, d in enumerate(self.hist) if base - j > 0]
                rows.reverse()
                if rows:
                    self.anchor_known = True
                    self._replay(rows)
            if rnd > self.last_round:
                self._observe(rnd, dice)
            self._publish()

    # ---------------- xu ly chuoi ----------------
    def _align(self, items):
        """Tim so phien cua items[0] bang cach khop xuc xac da biet."""
        idx = {}
        if self.anchor_known:
            for rnd, dice in self.dice_by_round.items():
                if rnd < SYNTH_BASE // 2:      # bo qua so phien tam
                    idx.setdefault(dice, []).append(rnd)
        if not idx and self.store is not None:
            try:
                for r in self.store.live(self.alias, 300):
                    if r.get("round") and _valid_dice(r.get("dice")):
                        idx.setdefault(tuple(r["dice"]), []).append(int(r["round"]))
            except Exception:
                pass
        best = None
        for i, dice in enumerate(items):
            for rnd in sorted(idx.get(dice, ()), reverse=True)[:4]:
                base = rnd + i
                score, good = 0, True
                for j, d2 in enumerate(items):
                    old = self.dice_by_round.get(base - j)
                    if old is not None and self.anchor_known:
                        if old != d2:
                            good = False
                            break
                        score += 1
                if not good:
                    continue
                if best is None or (score, base) > best:
                    best = (score, base)
        if best is not None and best[1] < SYNTH_BASE // 2 and (
                best[0] >= 2 or not self.rounds or not self.anchor_known):
            return best[1]
        if self.hist and self.anchor_known and self.hist_round:
            try:
                return self.hist_round + self.hist.index(items[0])
            except ValueError:
                pass
        return None

    def _install(self, rows):
        if not rows:
            return False
        if self.rounds and rows[-1][0] < self.last_round - 2:
            # History dang cu hon live (hoac du lieu lech) -> khong dung lai
            # model tu chuoi cu, chi cho vong sau.
            return False
        rebuild = not self.rounds
        if not rebuild:
            for rnd, dice in rows:
                old = self.dice_by_round.get(rnd)
                if old is not None and old != dice:
                    if rnd in self.push_rounds:
                        # Socket la nguon that: history mau thuan voi ket qua
                        # da nhan truc tiep -> bo qua ban history nay.
                        return False
                    rebuild = True
                    break
            if not rebuild and abs(rows[-1][0] - self.last_round) > 400:
                rebuild = True
        if rebuild:
            self._replay(rows)
        else:
            for rnd, dice in rows:
                if rnd > self.last_round:
                    self._observe(rnd, dice)
        self._publish()
        return True

    def _replay(self, rows):
        """Dung lai model tu chuoi day du (chi xay ra khi doi moc phien)."""
        self.state = new_prediction_state()
        self.rounds = []
        self.dice_by_round = {}
        self.last_round = 0
        for rnd, dice in rows:
            self._observe(rnd, dice, replay_on_reset=False)
            self.state["needs_refill"] = False
        newest = rows[-1][0]
        for rnd, dice in sorted((r, d) for r, d in self.push_rounds.items() if r > newest):
            self._observe(rnd, dice, replay_on_reset=False)
            self.state["needs_refill"] = False

    def _observe(self, rnd, dice, replay_on_reset=True):
        if rnd <= self.last_round:
            return False
        sym = "t" if sum(dice) >= 11 else "x"
        prediction_observe(self.alias, self.state, rnd, sym)
        if self.state.get("needs_refill"):
            self.state["needs_refill"] = False
            if replay_on_reset:
                rows = list(self.rounds) + [(rnd, dice)]
                self._replay(rows)
                return True
        self.rounds.append((rnd, dice))
        self.dice_by_round[rnd] = dice
        if len(self.rounds) > 400:
            for r, _ in self.rounds[:-400]:
                self.dice_by_round.pop(r, None)
                self.md5_by_round.pop(r, None)
            self.rounds = self.rounds[-400:]
        self.last_round = rnd
        self.round_at = time.time()
        return True

    def _publish(self):
        last = self.state.get("last")
        pending = self.state.get("pending")
        if last is not None and (not pending or pending.get("round") != last + 1):
            pending = prediction_signal(self.alias, self.state, last + 1)
            self.state["pending"] = pending
        dice = self.dice_by_round.get(last) if last is not None else None
        total = sum(dice) if dice else None
        now = time.time()
        self.version += 1
        show = last if self.anchor_known else None
        self.snap = {
            "version": self.version,
            "phienhientai": show,
            "pending": dict(pending) if pending else None,
            "round_known": bool(self.anchor_known),
            "updated": now,
            "round_at": self.round_at,
            "ketqua": ("TÀI" if total >= 11 else "XỈU") if dice else None,
            "xucxac": list(dice) if dice else [],
            "tong": total,
            "md5": self.md5_by_round.get(last) if last is not None else None,
            "tail": self.state["tail"][-20:],
            "count": len(self.rounds),
        }
        with self.cond:
            self.cond.notify_all()


class FeedHub(object):
    """Mot thread nen duy nhat: tu lay lich su server lien tuc cho ca 2 ban.

    Request HTTP khong bao gio cho mang. Server game cham / socket chet thi
    du doan van tra bang du lieu cu + tu dong thu lai.
    """

    def __init__(self, engine, interval=1.2):
        self.engine = engine
        self.interval = max(0.4, float(interval))
        self.feeds = {a: PredictionFeed(a, engine.store, engine.log) for a in engine.aliases}
        self.started = False
        self.lock = threading.Lock()
        self._th = None

    def start(self):
        with self.lock:
            if self.started:
                return
            self.started = True
            self._th = threading.Thread(target=self._loop, name="feed", daemon=True)
            self._th.start()

    def _loop(self):
        fails = 0
        while True:
            eng = self.engine
            cli = eng.cli
            if cli is None or not getattr(cli, "connected", False):
                time.sleep(0.8)
                continue
            got = False
            for alias, feed in list(self.feeds.items()):
                cli = eng.cli
                if cli is None or not getattr(cli, "connected", False):
                    break
                try:
                    with eng.hist_lock:
                        items = cli.fetch_history(alias, timeout=4)
                    if items:
                        feed.fetches += 1
                        if feed.feed_history(items):
                            eng.store.save_hist(alias, items)
                        got = True
                except Exception as e:
                    fails += 1
                    if fails in (1, 20, 200):
                        eng.log("feed %s loi: %s" % (alias, e))
            fails = 0 if got else fails + 1
            time.sleep(self.interval if fails == 0
                       else min(6.0, self.interval * (1 + fails * 0.5)))


# ======================================================================
# store
# ======================================================================
class Store(object):
    def __init__(self, path=DB_FILE):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self.lock = threading.Lock()
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.execute("""CREATE TABLE IF NOT EXISTS live(
            game TEXT, round INTEGER, dice TEXT, total INTEGER, result TEXT,
            triple INTEGER, md5 TEXT, ts INTEGER, PRIMARY KEY(game, round))""")
        self.conn.execute("""CREATE TABLE IF NOT EXISTS hist(
            game TEXT PRIMARY KEY, fetched INTEGER, payload TEXT)""")
        self.conn.execute("""CREATE TABLE IF NOT EXISTS prediction_history(
            game TEXT, round INTEGER, symbol TEXT NOT NULL CHECK(symbol IN ('t','x')),
            PRIMARY KEY(game, round))""")
        self.conn.execute("""CREATE TABLE IF NOT EXISTS prediction_state(
            game TEXT PRIMARY KEY, payload TEXT NOT NULL)""")
        self.conn.execute("""CREATE TABLE IF NOT EXISTS round_hint(
            game TEXT PRIMARY KEY, round INTEGER NOT NULL, ts INTEGER NOT NULL)""")
        self.conn.commit()

    def save_round_hint(self, game, rnd):
        try:
            with self.lock:
                self.conn.execute("REPLACE INTO round_hint(game,round,ts) VALUES(?,?,?)",
                                  (game, int(rnd), int(time.time())))
                self.conn.commit()
        except Exception:
            pass

    def get_round_hint(self, game, max_age=3600):
        try:
            with self.lock:
                row = self.conn.execute("SELECT round,ts FROM round_hint WHERE game=?",
                                        (game,)).fetchone()
        except Exception:
            return None
        if not row or time.time() - row[1] > max_age:
            return None
        return row[0]

    def sync_prediction(self, game):
        """Update once per round, under the existing SQLite lock; no network calls."""
        with self.lock, self.conn:
            saved = self.conn.execute("SELECT payload FROM prediction_state WHERE game=?", (game,)).fetchone()
            state = json.loads(saved[0]) if saved else new_prediction_state()
            last = state["last"]
            rows = self.conn.execute(
                "SELECT round,dice,total,result,triple,md5,ts FROM live WHERE game=?"
                " AND round IS NOT NULL AND round>0 AND result IN ('TÀI','XỈU')"
                " AND (? IS NULL OR round>?) ORDER BY round ASC", (game, last, last)).fetchall()
            if rows:
                samples = {r[0]: "t" if r[3] == "TÀI" else "x" for r in rows}
                # The old history API contains dice but no round IDs. Bootstrap only
                # when a unique alignment can be found against recorded live dice.
                # Do not infer any result newer than the latest confirmed live round.
                if not saved:
                    cached = self.conn.execute("SELECT payload FROM hist WHERE game=?", (game,)).fetchone()
                    hist = json.loads(cached[0]) if cached else []
                    if hist:
                        known = {r[0]: tuple(json.loads(r[1])) for r in rows}
                        anchor = rows[-1][0]
                        candidates = []
                        for i, dice in enumerate(hist):
                            if tuple(dice) != known[anchor]:
                                continue
                            base = anchor + i
                            overlap = [(rnd, hist[base-rnd]) for rnd in known if 0 <= base-rnd < len(hist)]
                            if all(known[rnd] == tuple(d) for rnd, d in overlap):
                                candidates.append((len(overlap), base))
                        if candidates:
                            best = max(x[0] for x in candidates)
                            bases = [b for count, b in candidates if count == best]
                            # One live round is allowed only when its dice match uniquely.
                            if len(bases) == 1:
                                base = bases[0]
                                for i, dice in enumerate(hist):
                                    rnd = base - i
                                    if 0 < rnd <= anchor and len(dice) == 3 and all(isinstance(d, int) and 1 <= d <= 6 for d in dice):
                                        samples.setdefault(rnd, "t" if sum(dice) >= 11 else "x")
                for rnd, symbol in sorted(samples.items()):
                    if not state.get("needs_refill", False):
                        self.conn.execute("INSERT OR IGNORE INTO prediction_history(game,round,symbol) VALUES(?,?,?)",
                                          (game, rnd, symbol))
                    if prediction_observe(game, state, rnd, symbol):
                        # Only the selected table's prediction history; never
                        # delete live/hist or the other table. In the same
                        # transaction as the updated prediction state.
                        self.conn.execute("DELETE FROM prediction_history WHERE game=?", (game,))
                self.conn.execute("REPLACE INTO prediction_state(game,payload) VALUES(?,?)",
                                  (game, json.dumps(state)))
            # Return only a round with a real live ID and dice, not a guessed ID.
            row = self.conn.execute(
                "SELECT round,dice,total,result,triple,md5,ts FROM live WHERE game=? AND round=?",
                (game, state["last"])).fetchone()
            if not row:
                return None, None
            rec = {"round": row[0], "dice": json.loads(row[1]), "total": row[2],
                   "result": row[3], "md5": row[5], "ts": row[6]}
            return rec, state["pending"]

    def prediction_needs_refill(self, game):
        with self.lock:
            row = self.conn.execute("SELECT payload FROM prediction_state WHERE game=?", (game,)).fetchone()
            return bool(row and json.loads(row[0]).get("needs_refill", False))

    def refill_prediction(self, game, items):
        """Install fresh server history without replaying wins or Bayes counts.

        Server history is newest-first and has no IDs; verify alignment against
        real live records, and never invent a result beyond the live watermark.
        """
        if not items:
            return False
        def valid(d):
            return isinstance(d, (list, tuple)) and len(d) == 3 and all(
                isinstance(x, int) and 1 <= x <= 6 for x in d)
        if not all(valid(d) for d in items):
            return False
        # Catch up on any live results already saved while the request ran.
        self.sync_prediction(game)
        with self.lock, self.conn:
            saved = self.conn.execute("SELECT payload FROM prediction_state WHERE game=?", (game,)).fetchone()
            if not saved:
                return False
            state = json.loads(saved[0])
            if not state.get("needs_refill", False):
                return False
            last = state["last"]
            rows = self.conn.execute(
                "SELECT round,dice,result FROM live WHERE game=? AND round<=?"
                " AND result IN ('TÀI','XỈU') ORDER BY round DESC LIMIT ?",
                (game, last, max(120, len(items) * 2))).fetchall()
            known = {r: tuple(json.loads(d)) for r, d, _ in rows}
            hist = [tuple(d) for d in items]
            bases = {r + i for r, d in known.items() for i, h in enumerate(hist) if h == d}
            candidates = []
            for base in bases:
                overlap = [(r, d) for r, d in known.items() if 0 <= base-r < len(hist)]
                if overlap and all(hist[base-r] == d for r, d in overlap):
                    candidates.append((len(overlap), base))
            if not candidates:
                return False
            best = max(n for n, _ in candidates)
            bases = [base for n, base in candidates if n == best]
            if len(bases) != 1:
                return False
            base = bases[0]
            samples = {base-i: "t" if sum(d) >= 11 else "x"
                       for i, d in enumerate(hist) if 0 < base-i <= last}
            if not samples:
                return False
            # Include confirmed newer live rounds if the server history lags.
            newest_hist = max(samples)
            samples.update({r: "t" if result == "TÀI" else "x"
                            for r, _, result in rows if newest_hist < r <= last})
            if last not in samples:
                return False
            first = last
            while first-1 in samples:
                first -= 1
            seq = [(r, samples[r]) for r in range(first, last+1)]
            # Do not mark the refill successful if the server history could not
            # be joined to the current live sequence (or no server row survived).
            if first > newest_hist:
                return False
            tail = "".join(symbol for _, symbol in seq)
            transitions = {"t": {"t": 0, "x": 0}, "x": {"t": 0, "x": 0}}
            for a, b in zip(tail, tail[1:]):
                transitions[a][b] += 1
            state.update({"history_n": len(tail), "tail": tail[-30:],
                          "transitions": transitions, "needs_refill": False,
                          "caution_results": []})
            state["pending"] = prediction_signal(game, state, last+1)
            self.conn.execute("DELETE FROM prediction_history WHERE game=?", (game,))
            self.conn.executemany("INSERT INTO prediction_history(game,round,symbol) VALUES(?,?,?)",
                                  [(game, r, symbol) for r, symbol in seq])
            self.conn.execute("REPLACE INTO prediction_state(game,payload) VALUES(?,?)",
                              (game, json.dumps(state)))
            return True

    def add(self, rec):
        if rec.get("round") is None:
            return False
        with self.lock:
            try:
                cur = self.conn.execute(
                    "INSERT OR IGNORE INTO live(game,round,dice,total,result,triple,md5,ts)"
                    " VALUES(?,?,?,?,?,?,?,?)",
                    (rec["game"], rec["round"], json.dumps(rec["dice"]), rec["total"],
                     rec["result"], int(rec["triple"]), rec.get("md5"), rec["ts"]))
                self.conn.commit()
                return cur.rowcount > 0
            except Exception:
                return False

    def save_hist(self, game, items):
        with self.lock:
            self.conn.execute("REPLACE INTO hist(game,fetched,payload) VALUES(?,?,?)",
                              (game, int(time.time()), json.dumps(items)))
            self.conn.commit()

    def get_hist(self, game, max_age=0):
        with self.lock:
            row = self.conn.execute("SELECT fetched,payload FROM hist WHERE game=?", (game,)).fetchone()
        if not row:
            return None, 0
        if max_age and time.time() - row[0] > max_age:
            return None, row[0]
        return json.loads(row[1]), row[0]

    def md5_of(self, game, rnd):
        if rnd is None:
            return None
        with self.lock:
            row = self.conn.execute("SELECT md5 FROM live WHERE game=? AND round=?",
                                    (game, rnd)).fetchone()
        return row[0] if row else None

    def live(self, game, limit=100):
        with self.lock:
            rows = self.conn.execute(
                "SELECT round,dice,total,result,triple,md5,ts FROM live WHERE game=?"
                " ORDER BY ts DESC, round DESC LIMIT ?", (game, limit)).fetchall()
        out = []
        for r in rows:
            out.append({"game": game, "name": GAMES[game]["name"], "round": r[0],
                        "dice": json.loads(r[1]), "total": r[2], "result": r[3],
                        "triple": bool(r[4]), "md5": r[5], "ts": r[6]})
        return out


# ======================================================================
# engine: login + history + watch (auto reconnect)
# ======================================================================
class Engine(object):
    def __init__(self, aliases, store, webhook=None, jsonl=None, log=None):
        self.aliases = aliases
        self.store = store
        self.webhook = webhook
        self.jsonl = jsonl
        self.log = log or (lambda m: print(m, file=sys.stderr, flush=True))
        self.cfg = ensure_token(load_cfg())
        self.cli = None
        self.subs = []          # SSE subscribers
        self.hist_cache = {}
        self.latest = {}
        self.last_push = {}     # alias -> ts cua lan nhan ket qua gan nhat
        self.lock = threading.Lock()
        self.hist_lock = threading.Lock()
        self.last_hist_fetch = 0
        self.prediction_refill_attempt = {}
        self.hub = FeedHub(self, interval=float(os.environ.get("G68_FEED_INTERVAL", "1.2")))
        self.feeds = self.hub.feeds

    # ---------- push handling ----------
    def on_push(self, route, payload):
        alias = GAME_BY_END_ROUTE.get(route)
        if not alias:
            return
        d = pb_decode(GAMES[alias]["end_proto"], payload)
        dice = d.get("poker") or []
        if len(dice) < 3:
            return
        rec = to_record(alias, dice, round_no=d.get("gamePlayNum"), md5=d.get("md5Key"))
        is_new = self.store.add(rec)
        # Model cap nhat trong RAM, khong ghi DB trong thread doc socket.
        try:
            self.feeds[alias].push(rec["round"], rec["dice"], rec.get("md5"), rec["ts"])
        except Exception as e:
            self.log("prediction %s loi: %s" % (alias, e))
        with self.lock:
            self.latest[alias] = rec
            self.last_push[alias] = rec["ts"]
        self.log("[%s] %-12s round=%s dice=%s tong=%s -> %s%s" % (
            time.strftime("%H:%M:%S"), GAMES[alias]["name"], rec["round"],
            rec["dice"], rec["total"], rec["result"],
            (" md5=" + rec["md5"][:16] + "...") if rec.get("md5") else ""))
        if is_new:
            if self.jsonl:
                with open(self.jsonl, "a", encoding="utf-8") as f:
                    f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            if self.webhook:
                threading.Thread(target=self._post_webhook, args=(rec,), daemon=True).start()
            self._broadcast(rec)

    def _post_webhook(self, rec):
        try:
            req = urllib.request.Request(
                self.webhook, data=json.dumps(rec, ensure_ascii=False).encode(),
                headers={"Content-Type": "application/json"})
            urllib.request.urlopen(req, timeout=8).read()
        except Exception as e:
            self.log("webhook loi: %s" % e)

    def _broadcast(self, rec):
        with self.lock:
            subs = list(self.subs)
        for q in subs:
            try:
                q.append(rec)
            except Exception:
                pass

    # ---------- history ----------
    def fetch_all_history(self, force=True):
        out = {}
        for a in self.aliases:
            cached, at = self.store.get_hist(a, 0 if force else 8)
            if cached is None:
                try:
                    with self.hist_lock:
                        items = self.cli.fetch_history(a, timeout=4)
                except Exception as e:
                    self.log("history %s loi: %s" % (a, e))
                    items = None
                if items is not None:
                    self.store.save_hist(a, items)
                    cached = items
            if cached is not None:
                out[a] = cached
                if a in self.feeds:
                    try:
                        self.feeds[a].feed_history(cached)
                    except Exception:
                        pass
        self.last_hist_fetch = int(time.time())
        return out

    def refill_reset_predictions(self):
        # Called from the engine loop, never from the socket reader callback:
        # fetch_history waits for a response handled by that reader.
        for alias in self.aliases:
            if not self.store.prediction_needs_refill(alias):
                continue
            if not self.cli or not self.cli.connected:
                continue
            now = time.monotonic()
            if now - self.prediction_refill_attempt.get(alias, -100.0) < 5:
                continue
            self.prediction_refill_attempt[alias] = now
            try:
                items = self.cli.fetch_history(alias)
                if items:
                    self.store.save_hist(alias, items)
                    if self.store.refill_prediction(alias, items):
                        self.log("prediction %s: reset xong, da nap lai lich su server" % alias)
                        continue
                self.log("prediction %s: cho lich su server hop le" % alias)
            except Exception as e:
                self.log("prediction %s refill loi: %s" % (alias, e))

    # ---------- main loop ----------
    def start(self):
        if websocket is None:
            raise RuntimeError("thieu websocket-client: pip install websocket-client")
        self.hub.start()          # thread nen tu cap nhat lich su ca 2 ban
        backoff = 3
        while True:
            try:
                self.cli = Pomelo(self.cfg, on_push=self.on_push, on_log=self.log)
                self.cli.connect()
                acc = self.cli.logon()
                self.log("da dang nhap socket: %s (user_id=%s)" % (
                    (acc.get("account") or {}).get("nickname"), (acc.get("account") or {}).get("userId")))
                for a in self.aliases:
                    r = self.cli.enter(a)
                    self.log("vao ban %s -> %s" % (GAMES[a]["name"], r))
                self.fetch_all_history()
                backoff = 3
                while self.cli.connected:
                    time.sleep(1)
            except KeyboardInterrupt:
                raise
            except Exception as e:
                self.log("mat ket noi / loi: %s" % e)
            time.sleep(backoff)
            backoff = min(backoff * 2, 60)


# ======================================================================
# HTTP API
# ======================================================================
class Api(object):
    def __init__(self, engine, api_id="noname09", online_window=180):
        self.engine = engine
        self.api_id = api_id
        self.online_window = float(online_window)
        self.feeds = engine.feeds
        self.hist_cache = {}     # alias -> (ts, [dice...]) (chi la fallback DB)
        self.hist_ttl = 6
        self.seen = {}           # alias -> [round, ts luc thay phien moi]
        self._snap_cache = {}    # alias -> (version, ts, payload)

    # ---------- helper cho cac endpoint kieu 68gb ----------
    def _note(self, alias, rnd):
        """Ghi nhan khi so phien tang (ke ca khi doc tu history)."""
        if rnd is None:
            return
        cur = self.seen.get(alias)
        if cur is None:
            self.seen[alias] = [rnd, 0.0]
        elif rnd > cur[0]:
            cur[0] = rnd
            cur[1] = time.time()

    def _status(self, alias):
        eng = self.engine
        sc = (self.seen.get(alias) or [0, 0.0])[1]
        feed = self.feeds.get(alias)
        live_at = feed.round_at if feed is not None else 0.0
        last = max(eng.last_push.get(alias, 0) or 0, sc, live_at)
        if not last:
            lv = eng.store.live(alias, 1)
            last = lv[0]["ts"] if lv else 0
        online = bool(last) and (time.time() - float(last) <= self.online_window)
        return ("online" if online else "offline"), (last or None)

    def _hist_fresh(self, alias):
        """Chi doc bo nho (thread nen lo viec lay du lieu) -> khong bao gio cho mang."""
        feed = self.feeds.get(alias)
        if feed is not None and feed.hist:
            return feed.hist
        cached, _ = self.engine.store.get_hist(alias, 0)
        return cached or []

    def _latest(self, alias):
        lv = self.engine.store.live(alias, 1)
        hd = (self.history_full(alias, 50).get("data") or [None])[0]
        if hd and hd.get("phienhientai") and (
                not lv or hd["phienhientai"] > lv[0]["round"]):
            rec = to_record(alias, hd["xucxac"], round_no=hd["phienhientai"])
            md5 = self.engine.store.md5_of(alias, hd["phienhientai"])
            if md5:
                rec["md5"] = md5
            return rec
        if lv:
            return lv[0]
        return to_record(alias, hd["xucxac"], round_no=hd.get("phienhientai")) if hd else None

    def game_api(self, alias):
        rec = self._latest(alias)
        st, last = self._status(alias)
        d = {"id": self.api_id}
        if rec:
            d["phienhientai"] = rec.get("round")
            d["ketqua"] = "tai" if rec.get("result") == "TÀI" else "xiu"
            d["xucxac"] = list(rec.get("dice") or [])
            d["tong"] = rec.get("total")
            if alias == "md5":
                d["md5"] = rec.get("md5")
        else:
            d.update({"phienhientai": None, "ketqua": None, "xucxac": [], "tong": None})
            if alias == "md5":
                d["md5"] = None
        d["trangthai"] = st
        d["uptime"] = vn_iso(last or (rec or {}).get("ts"))
        return d

    def prediction_api(self, alias):
        """Tra du doan tu snapshot RAM: khong DB, khong mang -> khong treo."""
        feed = self.feeds[alias]
        snap = feed.snapshot() or {}
        last = snap.get("phienhientai")
        pending = snap.get("pending")
        st, last_seen = self._status(alias)
        rec_ts = snap.get("updated") or None
        d = {"id": self.api_id, "phienhientai": last,
             "ketqua": ("tai" if snap.get("ketqua") == "TÀI" else "xiu") if snap.get("ketqua") else None,
             "xucxac": list(snap.get("xucxac") or []), "tong": snap.get("tong")}
        if alias == "md5":
            d["md5"] = snap.get("md5")
        d.update({
            "dudoanphien": (pending.get("round") if (pending and snap.get("round_known")) else None),
            "dudoan": ("tai" if pending["side"] == "t" else "xiu") if pending else None,
            "dotincay": ("%.2f%%" % pending["confidence"]) if pending else None,
            "trangthai": st,
            "uptime": vn_iso(last_seen or rec_ts),
            "capnhat": vn_iso(rec_ts) if rec_ts else None,
            "tre": round(max(0.0, time.time() - rec_ts), 2) if rec_ts else None,
            "version": snap.get("version", 0),
            "nguon": "auto",
            "chuoi": snap.get("tail") or "",
        })
        return d

    def history_full(self, alias, limit=50):
        items = self._hist_fresh(alias) or []
        # suy so phien: khop chuoi xuc xac voi cac phien da bat duoc (server lag vai phien)
        live = self.engine.store.live(alias, 120)
        rmap = {}
        for r in live:
            rmap.setdefault(tuple(r["dice"]), r["round"])
        base = None
        if live and rmap:
            rmax = live[0]["round"]
            cands = {}
            for i, dice in enumerate(items[:50]):
                rn = rmap.get(tuple(dice))
                if rn is None:
                    continue
                c = rn + i
                if rmax - 5 <= c <= rmax + 120:
                    cands[c] = cands.get(c, 0) + 1
            if cands:
                best, score = max(cands.items(), key=lambda kv: (kv[1], kv[0]))
                known = sum(1 for d in items[:50] if tuple(d) in rmap)
                if score >= min(2, known):
                    base = best
        if base is None:
            feed = self.feeds.get(alias)
            if feed is not None and feed.anchor_known and items:
                for rnd, dice in reversed(feed.rounds):
                    if dice == tuple(items[0]):
                        base = rnd
                        break
        data = []
        for i, dice in enumerate(items[:limit]):
            total, result, _ = classify(dice)
            if result is None:
                continue
            row = {"phienhientai": (base - i) if base is not None else None,
                   "ketqua": "tai" if result == "TÀI" else "xiu",
                   "xucxac": list(dice), "tong": total}
            if alias == "md5":
                row["md5"] = None
            data.append(row)
        if data:
            self._note(alias, data[0].get("phienhientai"))
        st, last = self._status(alias)
        return {"id": self.api_id, "ban": GAMES[alias]["name"],
                "count": len(data), "trangthai": st, "uptime": vn_iso(last),
                "data": data, "items": data}

    def status_all(self):
        out = {"id": self.api_id, "now": vn_iso(time.time())}
        for alias in GAMES:
            st, last = self._status(alias)
            rec = self._latest(alias)
            out[alias] = {"ban": GAMES[alias]["name"],
                          "phienhientai": (rec or {}).get("round"),
                          "trangthai": st, "uptime": vn_iso(last)}
        return out

    def predict(self, alias):
        items = [to_record(alias, d) for d in (self._hist_fresh(alias) or [])[:120]]
        if len(items) < 12:
            items = self.engine.store.live(alias, 120) or items
        p = predict_next(items)
        p.update({"game": alias, "ban": GAMES[alias]["name"]})
        return p

    def snapshot(self):
        eng = self.engine
        out = {"now": int(time.time()), "games": {}}
        for a in eng.aliases:
            feed = self.feeds.get(a)
            ver = feed.snapshot().get("version", 0) if feed is not None else 0
            c = self._snap_cache.get(a)
            if c and c[0] == ver and time.time() - c[1] < 2.0:
                out["games"][a] = c[2]
                continue
            hist = self._hist_fresh(a) or []
            at = int(getattr(feed, "hist_at", 0) or 0) if feed is not None else 0
            live = eng.store.live(a, 100)
            items = [to_record(a, d) for d in hist[:100]]
            base = items if len(items) >= 20 else (live if live else items)
            latest = self._latest(a) or (live[0] if live else (items[0] if items else None))
            if latest:
                self._note(a, latest.get("round"))
            st, last = self._status(a)
            g = {
                "name": GAMES[a]["name"], "kindid": GAMES[a]["kindid"],
                "handler": GAMES[a]["handler"],
                "history": items,
                "live": live,
                "latest": latest,
                "stats": pattern_stats(base),
                "predict": predict_next(base),
                "trangthai": st,
                "uptime": vn_iso(last),
                "updated": at,
                "version": ver,
            }
            out["games"][a] = g
            self._snap_cache[a] = (ver, time.time(), g)
        return out

    def history(self, alias, limit):
        eng = self.engine
        feed = self.feeds.get(alias)
        hist = feed.hist if (feed is not None and feed.hist) else None
        if not hist:
            hist, at = eng.store.get_hist(alias, 0)
        recs = [to_record(alias, d) for d in (hist or [])[:limit]]
        return {"game": alias, "name": GAMES[alias]["name"], "count": len(recs),
                "items": recs}

    def start(self, port, host="0.0.0.0"):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from urllib.parse import urlparse, parse_qs
        api = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def setup(self):
                BaseHTTPRequestHandler.setup(self)
                try:
                    import socket as _s
                    self.connection.setsockopt(_s.IPPROTO_TCP, _s.TCP_NODELAY, 1)
                except Exception:
                    pass

            def _json(self, obj, code=200):
                b = json.dumps(obj, ensure_ascii=False).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.send_header("Cache-Control", "no-store, max-age=0")
                self.send_header("Content-Length", str(len(b)))
                self.end_headers()
                self.wfile.write(b)

            def _html(self, html):
                b = html.encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(b)))
                self.end_headers()
                self.wfile.write(b)

            def do_GET(self):
                u = urlparse(self.path)
                q = parse_qs(u.query)
                p = u.path
                game = (q.get("game") or ["hu"])[0]
                if game not in GAMES:
                    return self._json({"error": "game khong hop le", "choose": list(GAMES)}, 400)
                try:
                    limit = max(1, min(500, int((q.get("limit") or ["50"])[0])))
                except ValueError:
                    limit = 50
                if p in ("/", "/index.html"):
                    return self._html(DASHBOARD)
                # ---- endpoint kieu 68gb ----
                if p in ("/api/dudoanbando", "/api/dudoanbanxanh"):
                    alias = "md5" if p.endswith("bando") else "hu"
                    wait = (q.get("wait") or [None])[0]
                    if wait is not None:
                        try:
                            ver = int(wait)
                        except ValueError:
                            ver = None
                        if ver is not None:
                            try:
                                to = float((q.get("timeout") or ["10"])[0])
                            except ValueError:
                                to = 10.0
                            api.feeds[alias].wait_change(ver, max(0.0, min(to, 30.0)))
                    return self._json(api.prediction_api(alias))
                if p == "/api/dudoanstream":
                    alias = (q.get("game") or ["hu"])[0]
                    if alias not in GAMES:
                        return self._json({"error": "game khong hop le"}, 400)
                    return self._pred_stream(alias)
                if p == "/api/68gbbando":
                    return self._json(api.game_api("md5"))
                if p == "/api/68gbbanxanh":
                    return self._json(api.game_api("hu"))
                if p == "/api/historyfullbando":
                    return self._json(api.history_full("md5", limit))
                if p == "/api/historyfullbanxanh":
                    return self._json(api.history_full("hu", limit))
                if p == "/api/68gbstatus":
                    return self._json(api.status_all())
                if p == "/api/predict":
                    return self._json(api.predict(game))
                if p == "/health":
                    return self._json({"ok": True, "games": list(api.engine.aliases),
                                       "connected": bool(api.engine.cli and api.engine.cli.connected)})
                if p == "/api/games":
                    return self._json({k: {"name": v["name"], "kindid": v["kindid"],
                                           "handler": v["handler"]} for k, v in GAMES.items()})
                if p == "/api/history":
                    return self._json(api.history(game, limit))
                if p == "/api/sessions":
                    items = api.engine.store.live(game, limit)
                    return self._json({"game": game, "name": GAMES[game]["name"],
                                       "count": len(items), "items": items})
                if p == "/api/latest":
                    items = api.engine.store.live(game, 1)
                    if items:
                        return self._json(items[0])
                    h = api.history(game, 1)
                    if h["items"]:
                        rec = dict(h["items"][0]); rec["source"] = "history"
                        return self._json(rec)
                    return self._json({"empty": True})
                if p == "/api/stats":
                    h = api.history(game, limit)
                    return self._json({"game": game, "name": GAMES[game]["name"],
                                       "stats": pattern_stats(h["items"])})
                if p == "/api/export":
                    items = api.engine.store.live(game, limit)
                    if not items:
                        items = api.history(game, limit)["items"]
                    lines = ["round,time,dice,total,result,triple,md5"]
                    for r in reversed(items):
                        lines.append("%s,%s,%s,%d,%s,%d,%s" % (
                            r.get("round") or "", time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(r["ts"])),
                            "-".join(map(str, r["dice"])), r["total"], r["result"],
                            1 if r.get("triple") else 0, r.get("md5") or ""))
                    b = ("\n".join(lines) + "\n").encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "text/csv; charset=utf-8")
                    self.send_header("Content-Disposition",
                                     'attachment; filename="%s_%s.csv"' % (game, time.strftime("%Y%m%d_%H%M")))
                    self.send_header("Content-Length", str(len(b)))
                    self.end_headers()
                    self.wfile.write(b)
                    return
                if p == "/api/snapshot":
                    return self._json(api.snapshot())
                if p == "/api/stream":
                    return self._stream(game)
                return self._json({"error": "not found", "paths": [
                    "/api/dudoanbando", "/api/dudoanbanxanh",
                    "/api/68gbbando", "/api/68gbbanxanh",
                    "/api/historyfullbando", "/api/historyfullbanxanh",
                    "/api/68gbstatus", "/api/predict?game=hu|md5",
                    "/api/snapshot", "/api/history?game=hu|md5", "/api/latest?game=hu",
                    "/api/sessions?game=hu", "/api/stats?game=hu", "/api/stream?game=hu",
                    "/api/games", "/health"]}, 404)

            def _stream(self, game):
                q = []
                with api.engine.lock:
                    api.engine.subs.append(q)
                self.close_connection = True
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "close")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                try:
                    last_ping = time.time()
                    while True:
                        time.sleep(0.5)
                        while q:
                            rec = q.pop(0)
                            if rec["game"] != game:
                                continue
                            self.wfile.write(("data: " + json.dumps(rec, ensure_ascii=False) + "\n\n").encode())
                            self.wfile.flush()
                        if time.time() - last_ping > 15:
                            self.wfile.write(b": ping\n\n")
                            self.wfile.flush()
                            last_ping = time.time()
                except Exception:
                    pass
                finally:
                    with api.engine.lock:
                        try:
                            api.engine.subs.remove(q)
                        except ValueError:
                            pass

            def _pred_stream(self, alias):
                feed = api.feeds[alias]
                self.close_connection = True
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Cache-Control", "no-cache, no-store")
                self.send_header("Connection", "close")
                self.send_header("X-Accel-Buffering", "no")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                ver = -1
                last_ping = time.time()
                try:
                    while True:
                        snap = feed.snapshot()
                        if snap.get("version", 0) != ver:
                            ver = snap.get("version", 0)
                            payload = json.dumps(api.prediction_api(alias), ensure_ascii=False)
                            self.wfile.write(("data: " + payload + "\n\n").encode())
                            self.wfile.flush()
                        if time.time() - last_ping > 10:
                            self.wfile.write(b": ping\n\n")
                            self.wfile.flush()
                            last_ping = time.time()
                        time.sleep(0.3)
                except Exception:
                    pass

            def log_message(self, *a):
                pass

        class Srv(ThreadingHTTPServer):
            daemon_threads = True
            allow_reuse_address = True
            request_queue_size = 128
            disable_nagle_algorithm = True

        srv = Srv((host, port), H)
        print("[+] API: http://127.0.0.1:%d/" % port, file=sys.stderr, flush=True)
        srv.serve_forever()


# ======================================================================
# dashboard
# ======================================================================
DASHBOARD = r"""<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="utf-8">
<title>Tài Xỉu Live · Hũ &amp; MD5</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="theme-color" content="#070b12">
<style>
:root{
  --bg:#070b12;--card:#0f1826;--card2:#121e2e;--line:#1e2c3f;--txt:#e9f1fa;--dim:#8aa0b8;
  --tai:#ff5d6c;--xiu:#35b6ff;--ok:#34d399;--bad:#f87171;--brand1:#7c5cff;--brand2:#22d3ee;
}
*{box-sizing:border-box}
html,body{margin:0}
body{
  background:
    radial-gradient(1100px 560px at 12% -12%,rgba(92,72,255,.22),transparent 62%),
    radial-gradient(900px 520px at 92% -6%,rgba(34,211,238,.16),transparent 58%),
    var(--bg);
  color:var(--txt);min-height:100vh;
  font:14px/1.5 "Inter",system-ui,-apple-system,"Segoe UI",Roboto,"Helvetica Neue",Arial;
  -webkit-font-smoothing:antialiased;
}
a{color:var(--brand2);text-decoration:none}
.wrap{max-width:1280px;margin:0 auto;padding:0 18px 48px}
header{
  position:sticky;top:0;z-index:20;backdrop-filter:blur(14px);
  background:rgba(7,11,18,.72);border-bottom:1px solid var(--line);
}
.hbar{max-width:1280px;margin:0 auto;padding:14px 18px;display:flex;align-items:center;gap:14px;flex-wrap:wrap}
.logo{
  width:40px;height:40px;border-radius:12px;display:grid;place-items:center;font-weight:800;font-size:15px;
  background:linear-gradient(135deg,var(--brand1),var(--brand2));color:#06121a;letter-spacing:-.5px;
  box-shadow:0 8px 22px rgba(90,80,255,.35);
}
.brand h1{font-size:16px;margin:0;font-weight:700;letter-spacing:.2px}
.brand p{margin:1px 0 0;font-size:11.5px;color:var(--dim);letter-spacing:.4px;text-transform:uppercase}
.spacer{flex:1}
.pill{
  display:inline-flex;align-items:center;gap:7px;padding:6px 12px;border-radius:999px;
  border:1px solid var(--line);background:rgba(255,255,255,.03);font-size:12px;color:var(--dim);
}
.pill b{color:var(--txt);font-weight:600}
.dot{width:7px;height:7px;border-radius:50%;background:var(--ok);box-shadow:0 0 0 3px rgba(52,211,153,.15)}
.dot.off{background:var(--bad);box-shadow:0 0 0 3px rgba(248,113,113,.15)}
.dot.live{animation:pulse 1.8s infinite}
@keyframes pulse{0%,100%{opacity:1}50%{opacity:.35}}
h2.section{font-size:13px;letter-spacing:.14em;text-transform:uppercase;color:var(--dim);margin:26px 0 12px;font-weight:600}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(400px,100%),1fr));gap:18px}
.card{
  background:linear-gradient(180deg,rgba(255,255,255,.035),rgba(255,255,255,0)) ,var(--card);
  border:1px solid var(--line);border-radius:20px;padding:18px;position:relative;overflow:hidden;
  box-shadow:0 18px 40px rgba(0,0,0,.35);
}
.card:before{content:"";position:absolute;inset:0 0 auto 0;height:2px;background:linear-gradient(90deg,var(--brand1),var(--brand2),transparent)}
.chead{display:flex;justify-content:space-between;align-items:flex-start;gap:10px}
.chead h3{margin:0;font-size:17px;font-weight:700;letter-spacing:.2px}
.kind{font-size:11px;color:var(--dim);border:1px solid var(--line);border-radius:6px;padding:2px 6px;margin-left:8px;vertical-align:2px}
.state{display:inline-flex;align-items:center;gap:6px;font-size:12px;padding:5px 10px;border-radius:999px;border:1px solid var(--line);text-transform:uppercase;letter-spacing:.06em}
.state.on{color:var(--ok);border-color:rgba(52,211,153,.35);background:rgba(52,211,153,.08)}
.state.off{color:var(--bad);border-color:rgba(248,113,113,.3);background:rgba(248,113,113,.07)}
.main-row{display:flex;align-items:center;gap:18px;margin:16px 0 6px;flex-wrap:wrap}
.dice{display:flex;gap:10px}
.die{
  width:54px;height:54px;border-radius:13px;background:#f7fbff;display:grid;
  grid-template-columns:repeat(3,1fr);grid-template-rows:repeat(3,1fr);gap:3px;padding:8px;
  box-shadow:0 6px 16px rgba(0,0,0,.35),inset 0 -2px 0 rgba(0,0,0,.06);
}
.die i{border-radius:50%;background:transparent}
.die i.on{background:#0b1220}
.res{font-size:30px;font-weight:800;letter-spacing:1px;line-height:1}
.res.tai{color:var(--tai);text-shadow:0 0 24px rgba(255,93,108,.35)}
.res.xiu{color:var(--xiu);text-shadow:0 0 24px rgba(53,182,255,.35)}
.meta{display:flex;gap:12px;flex-wrap:wrap;color:var(--dim);font-size:12.5px;margin-top:10px}
.meta b{color:var(--txt);font-weight:600}
.md5{
  margin-top:12px;padding:8px 10px;border-radius:9px;background:rgba(34,211,238,.06);
  border:1px solid rgba(34,211,238,.18);font-family:ui-monospace,SFMono-Regular,Menlo,monospace;
  font-size:11.5px;color:#a7e4ff;word-break:break-all;line-height:1.4;
}
.pred{margin-top:14px;padding:12px;border-radius:12px;background:rgba(255,255,255,.025);border:1px solid var(--line)}
.pred .top{display:flex;justify-content:space-between;font-size:12px;color:var(--dim);margin-bottom:8px}
.pred .top b{color:var(--txt)}
.bar{height:10px;border-radius:999px;background:rgba(53,182,255,.22);overflow:hidden;display:flex}
.bar>span{display:block;height:100%}
.bar .t{background:linear-gradient(90deg,#ff7a86,var(--tai))}
.bar .x{background:linear-gradient(90deg,#6fd0ff,var(--xiu))}
.picks{display:flex;justify-content:space-between;margin-top:8px;font-size:12.5px;font-weight:700}
.picks .tai{color:var(--tai)} .picks .xiu{color:var(--xiu)}
.verdict{display:flex;align-items:baseline;gap:10px;margin:2px 0 10px}
.verdict b{font-size:26px;font-weight:800;letter-spacing:1px}
.verdict span{font-size:11.5px;color:var(--dim)}
.why{margin:8px 0 0;font-size:11.5px;color:var(--dim);line-height:1.45}
.stats{display:grid;grid-template-columns:repeat(3,1fr);gap:8px;margin-top:14px}
.st{background:rgba(255,255,255,.03);border:1px solid var(--line);border-radius:10px;padding:8px 10px}
.st span{display:block;font-size:10.5px;color:var(--dim);text-transform:uppercase;letter-spacing:.07em;margin-bottom:3px}
.st b{font-size:14px;font-weight:700}
.beads{display:flex;gap:5px;flex-wrap:wrap;margin-top:14px}
.bead{
  width:28px;height:28px;border-radius:50%;display:grid;place-items:center;font-size:10.5px;font-weight:700;
  color:#fff;border:1px solid rgba(255,255,255,.08);cursor:default;transition:transform .15s;
}
.bead:hover{transform:translateY(-2px)}
.b-tai{background:rgba(255,93,108,.9)}
.b-xiu{background:rgba(53,182,255,.9)}
.tbl-wrap{margin-top:14px;max-height:250px;overflow:auto;border:1px solid var(--line);border-radius:12px}
table{width:100%;border-collapse:collapse;font-size:12.5px}
th,td{text-align:left;padding:7px 10px;border-bottom:1px solid rgba(30,44,63,.7);white-space:nowrap}
th{position:sticky;top:0;background:#0d1725;color:#9db3c9;font-weight:600;font-size:11px;text-transform:uppercase;letter-spacing:.06em;z-index:1}
td{color:#c9d7e6}
td.tai{color:var(--tai);font-weight:700}
td.xiu{color:var(--xiu);font-weight:700}
td.mono{font-family:ui-monospace,Menlo,monospace;font-size:11px;color:#7fa7c4;max-width:210px;overflow:hidden;text-overflow:ellipsis}
tbody tr:hover{background:rgba(255,255,255,.03)}
.api-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(320px,100%),1fr));gap:12px}
.ep{border:1px solid var(--line);border-radius:12px;background:rgba(255,255,255,.025);padding:12px 14px;position:relative}
.ep code{font-family:ui-monospace,Menlo,monospace;font-size:12.5px;color:#9ee7ff}
.ep .ver{display:inline-block;font-size:10px;font-weight:700;letter-spacing:.08em;color:#06121a;background:var(--brand2);border-radius:5px;padding:1px 6px;margin-right:8px;vertical-align:1px}
.ep p{margin:6px 0 0;font-size:12px;color:var(--dim)}
.copy{position:absolute;right:10px;top:10px;border:1px solid var(--line);background:rgba(255,255,255,.04);color:var(--dim);border-radius:7px;padding:4px 8px;font-size:11px;cursor:pointer}
.copy:hover{color:var(--txt);border-color:#31506e}
footer{margin-top:30px;color:#5d7288;font-size:11.5px;text-align:center;line-height:1.7}
.bad{color:var(--bad)}
@media(max-width:520px){
  .stats{grid-template-columns:repeat(2,1fr)}
  .res{font-size:26px}
  .die{width:46px;height:46px;padding:7px}
  .hbar{padding:12px}
}
</style>
</head>
<body>
<header><div class="hbar">
  <div class="logo">68</div>
  <div class="brand"><h1>Tài Xỉu Live</h1><p>Hũ &amp; MD5 · realtime API</p></div>
  <div class="spacer"></div>
  <span class="pill"><span class="dot live" id="conn-dot"></span><span id="conn">đang kết nối</span></span>
  <span class="pill">🇻🇳 <b id="clock">--:--:--</b></span>
</div></header>

<div class="wrap">
  <h2 class="section">Bảng đang theo dõi</h2>
  <div class="grid" id="games"></div>

  <h2 class="section">API endpoints</h2>
  <div class="api-grid">
    <div class="ep"><button class="copy" data-p="/api/dudoanbando">copy</button>
      <code><span class="ver">GET</span>/api/dudoanbando</code><p>Dự đoán phiên tiếp theo bàn đỏ (MD5)</p></div>
    <div class="ep"><button class="copy" data-p="/api/dudoanbanxanh">copy</button>
      <code><span class="ver">GET</span>/api/dudoanbanxanh</code><p>Dự đoán phiên tiếp theo bàn xanh (Markov)</p></div>
    <div class="ep"><button class="copy" data-p="/api/68gbbando">copy</button>
      <code><span class="ver">GET</span>/api/68gbbando</code><p>Kết quả mới nhất bàn MD5 (kèm md5)</p></div>
    <div class="ep"><button class="copy" data-p="/api/68gbbanxanh">copy</button>
      <code><span class="ver">GET</span>/api/68gbbanxanh</code><p>Kết quả mới nhất bàn Hũ</p></div>
    <div class="ep"><button class="copy" data-p="/api/historyfullbando">copy</button>
      <code><span class="ver">GET</span>/api/historyfullbando</code><p>50 phiên gần nhất từ server — bàn MD5</p></div>
    <div class="ep"><button class="copy" data-p="/api/historyfullbanxanh">copy</button>
      <code><span class="ver">GET</span>/api/historyfullbanxanh</code><p>50 phiên gần nhất từ server — bàn Hũ</p></div>
    <div class="ep"><button class="copy" data-p="/api/68gbstatus">copy</button>
      <code><span class="ver">GET</span>/api/68gbstatus</code><p>Trạng thái online/offline cả 2 bàn</p></div>
    <div class="ep"><button class="copy" data-p="/api/stream?game=hu">copy</button>
      <code><span class="ver">SSE</span>/api/stream?game=hu</code><p>Đẩy realtime từng phiên (hu | md5)</p></div>
    <div class="ep"><button class="copy" data-p="/api/dudoanstream?game=hu">copy</button>
      <code><span class="ver">SSE</span>/api/dudoanstream?game=hu</code><p>Tự đẩy dự đoán ngay khi có phiên mới (bàn xanh)</p></div>
  </div>

  <footer>
    Zaka · Tài Xỉu Live API — dữ liệu đọc trực tiếp từ server game, không đặt cược.<br>
    Dự đoán là mô hình thống kê trên chuỗi phiên, chỉ mang tính tham khảo.
  </footer>
</div>

<script>
var MAIN=document.getElementById('games');
var PIPS={1:[4],2:[0,8],3:[0,4,8],4:[0,2,6,8],5:[0,2,4,6,8],6:[0,2,3,5,6,8]};
var LAST={};
function esc(s){return String(s==null?'':s).replace(/[&<>"]/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]})}
function die(n){
  var on=PIPS[n]||[],c='',i;
  for(i=0;i<9;i++){c+='<i class="'+(on.indexOf(i)>=0?'on':'')+'"></i>'}
  return '<div class="die">'+c+'</div>';
}
function bead(r){
  var cls=r.result==='TÀI'?'b-tai':'b-xiu';
  return '<div class="bead '+cls+'" title="'+(r.round?('phiên '+r.round+' · '):'')+r.dice.join('-')+' = '+r.total+' · '+r.result+'">'+r.total+'</div>';
}
function fmt(n){return n==null?'—':n}

function card(key,g){
  var L=g.latest||(g.live||[])[0]||(g.history||[])[0]||null;
  var st=g.trangthai||'offline';
  var p=g.predict||{};var s=g.stats||{};
  var hist=(g.history||[]).slice(0,30);
  var rows=(g.live&&g.live.length?g.live:(g.history||[])).slice(0,12);
  var pt=p.p_tai||50,px=p.p_xiu||50;
  var html='';
  html+='<div class="chead"><div><h3>'+esc(g.name)+'<span class="kind">kindID '+g.kindid+'</span></h3></div>';
  html+='<span class="state '+(st==='online'?'on':'off')+'"><span class="dot '+(st==='online'?'live':'off')+'"></span>'+st+'</span></div>';

  if(L){
    html+='<div class="main-row"><div class="dice">'+L.dice.map(die).join('')+'</div>';
    html+='<div><div class="res '+(L.result==='TÀI'?'tai':'xiu')+'">'+L.result+'</div>';
    html+='<div class="meta"><span>tổng <b>'+L.total+'</b></span>'+(L.triple?'<span><b>BÃO</b></span>':'')+
          '<span>phiên <b>'+(L.round==null?'—':L.round)+'</b></span></div></div></div>';
    if(L.md5){html+='<div class="md5">md5: '+esc(L.md5)+'</div>'}
  }else{
    html+='<div class="main-row"><div class="meta">chưa có dữ liệu — đang chờ phiên mới…</div></div>';
  }

  var vd=p.du_doan==='tai'?'TÀI':(p.du_doan==='xiu'?'XỈU':'—');
  var vc=p.du_doan==='tai'?'tai':(p.du_doan==='xiu'?'xiu':'');
  html+='<div class="pred"><div class="top"><span>AI dự đoán phiên tới</span><span>độ tin cậy <b>'+(p.do_tin_cay||0)+'%</b></span></div>';
  html+='<div class="verdict"><b class="'+vc+'">'+vd+'</b><span>'+(p.ok?'mô hình chuỗi · '+p.n+' phiên':'chưa đủ dữ liệu')+'</span></div>';
  html+='<div class="bar"><span class="t" style="width:'+pt+'%"></span><span class="x" style="width:'+px+'%"></span></div>';
  html+='<div class="picks"><span class="tai">TÀI '+pt+'%</span><span class="xiu">XỈU '+px+'%</span></div>';
  html+='<p class="why">'+esc(p.ly_do||'chưa đủ dữ liệu')+'</p></div>';

  html+='<div class="stats">';
  html+='<div class="st"><span>Mẫu</span><b>'+(s.n||0)+' phiên</b></div>';
  html+='<div class="st"><span>Tài / Xỉu</span><b>'+(s.tai||0)+' / '+(s.xiu||0)+'</b></div>';
  html+='<div class="st"><span>Tỷ lệ Tài</span><b>'+(s.tai_pct==null?'—':s.tai_pct+'%')+'</b></div>';
  html+='<div class="st"><span>Chuỗi hiện tại</span><b>'+(s.streak_side||'—')+' ×'+(s.streak_len||0)+'</b></div>';
  html+='<div class="st"><span>Cầu 1-1</span><b>'+(s.pattern_1_1==null?'—':s.pattern_1_1+'%')+'</b></div>';
  html+='<div class="st"><span>Chuỗi TB</span><b>'+(s.avg_run==null?'—':s.avg_run)+'</b></div>';
  html+='</div>';

  html+='<div class="beads">'+hist.map(bead).join('')+'</div>';

  html+='<div class="tbl-wrap"><table><thead><tr><th>Phiên</th><th>Xúc xắc</th><th>Tổng</th><th>KQ</th><th>md5</th></tr></thead><tbody>';
  rows.forEach(function(r){
    html+='<tr><td>'+(r.round==null?'—':r.round)+'</td><td>'+r.dice.join('-')+'</td><td>'+r.total+'</td>'+
      '<td class="'+(r.result==='TÀI'?'tai':'xiu')+'">'+r.result+'</td>'+
      '<td class="mono">'+(r.md5?esc(r.md5):'—')+'</td></tr>';
  });
  html+='</tbody></table></div>';
  return html;
}

function paint(s){
  var keys=Object.keys(s.games||{});
  if(!MAIN.dataset.built){
    MAIN.innerHTML=keys.map(function(k){return '<article class="card" id="c-'+k+'"></article>'}).join('');
    MAIN.dataset.built='1';
  }
  keys.forEach(function(k){
    var g=s.games[k],el=document.getElementById('c-'+k);
    if(!el)return;
    var h=card(k,g);
    var L=g.latest;
    if(L&&LAST[k]&&LAST[k]!==L.ts){el.animate([{transform:'scale(1)'},{transform:'scale(1.006)'},{transform:'scale(1)'}],{duration:420});}
    if(L)LAST[k]=L.ts;
    el.innerHTML=h;
  });
}

function clock(){
  var d=new Date(Date.now()+7*3600*1000);
  document.getElementById('clock').textContent=d.toISOString().substr(11,8);
}

var fails=0;
async function tick(){
  try{
    var r=await fetch('/api/snapshot',{cache:'no-store'});
    if(!r.ok)throw new Error('http');
    var s=await r.json();
    paint(s);
    fails=0;
    document.getElementById('conn').textContent='API online';
    document.getElementById('conn-dot').className='dot live';
  }catch(e){
    fails++;
    document.getElementById('conn').textContent='mất kết nối API';
    document.getElementById('conn-dot').className='dot off';
  }
}

document.querySelectorAll('.copy').forEach(function(b){
  b.addEventListener('click',function(){
    var url=location.origin+b.dataset.p;
    navigator.clipboard.writeText(url).then(function(){
      b.textContent='đã copy';setTimeout(function(){b.textContent='copy'},1200);
    });
  });
});

clock();setInterval(clock,1000);tick();setInterval(tick,2000);
</script>
</body>
</html>
"""


# ======================================================================
# CLI
# ======================================================================
def cmd_login(a):
    cfg = api_login(a.phone, a.password, a.auth)
    print("OK đăng nhập: user_id=%s token=%s..." % (cfg.get("user_id"), str(cfg.get("token"))[:12]))
    print("đã lưu: %s" % CFG_FILE)
    return 0


def _engine(args):
    aliases = list(GAMES) if args.game == "all" else [args.game]
    store = Store()
    return Engine(aliases, store, webhook=args.webhook, jsonl=args.save)


def cmd_history(a):
    cfg = load_cfg()
    if not cfg.get("token"):
        print("chưa đăng nhập: python3 g68_taixiu.py login --phone ... --password ...", file=sys.stderr)
        return 2
    cli = Pomelo(cfg)
    cli.connect()
    cli.logon()
    aliases = list(GAMES) if a.game == "all" else [a.game]
    store = Store()
    out = {}
    for g in aliases:
        items = cli.fetch_history(g)
        if items is None:
            print("%s: không lấy được dữ liệu" % GAMES[g]["name"], file=sys.stderr)
            continue
        store.save_hist(g, items)
        out[g] = [to_record(g, d) for d in items]
        print("== %s (%d phiên, mới nhất trước) ==" % (GAMES[g]["name"], len(items)))
        for i, r in enumerate(out[g][:a.limit], 1):
            print("%3d. %-8s tổng %2d  %s%s" % (
                i, "-".join(map(str, r["dice"])), r["total"], r["result"],
                "  (bão)" if r["triple"] else ""))
    cli.close()
    if a.json:
        print(json.dumps(out, ensure_ascii=False, indent=1))
    return 0


def cmd_watch(a):
    store = Store()
    aliases = list(GAMES) if a.game == "all" else [a.game]
    eng = Engine(aliases, store, webhook=a.webhook, jsonl=a.save,
                 log=lambda m: print(m, file=sys.stderr, flush=True))
    print("Đang nghe realtime: %s  (Ctrl+C để dừng)" %
          ", ".join(GAMES[x]["name"] for x in aliases), file=sys.stderr)
    eng.start()
    return 0


def cmd_serve(a):
    store = Store()
    aliases = list(GAMES) if a.game == "all" else [a.game]
    eng = Engine(aliases, store, webhook=a.webhook, jsonl=a.save,
                 log=lambda m: print(m, file=sys.stderr, flush=True))
    threading.Thread(target=eng.start, daemon=True).start()
    time.sleep(1)
    api = Api(eng, api_id=getattr(a, "id", None) or os.environ.get("G68_API_ID") or "noname09",
              online_window=getattr(a, "online_window", 180) or 180)
    api.start(a.port, a.host)
    return 0


def cmd_games(a):
    print("Bàn hỗ trợ:")
    for k, v in GAMES.items():
        print("  %-4s %-14s kindID=%s  handler=%s" % (k, v["name"], v["kindid"], v["handler"]))
    return 0


def main():
    ap = argparse.ArgumentParser(description="Tài Xỉu Hũ / MD5 data tool (68gamebai)")
    sub = ap.add_subparsers(dest="cmd")

    p = sub.add_parser("login"); p.add_argument("--phone", required=True)
    p.add_argument("--password", required=True); p.add_argument("--auth")

    for name in ("history", "watch", "serve"):
        q = sub.add_parser(name)
        q.add_argument("--game", default="all", choices=["all", "hu", "md5"])
        q.add_argument("--webhook")
        q.add_argument("--save", help="ghi JSONL ra file")
        if name == "history":
            q.add_argument("--limit", type=int, default=50)
            q.add_argument("--json", action="store_true")
        if name == "serve":
            q.add_argument("--port", type=int, default=8787)
            q.add_argument("--host", default="0.0.0.0")
            q.add_argument("--id", default=None, help="id tra ve trong JSON (mac dinh noname09)")
            q.add_argument("--online-window", type=int, default=180,
                           help="giay khong co ket qua moi thi coi la offline (mac dinh 180)")

    sub.add_parser("games")
    a = ap.parse_args()
    try:
        if a.cmd == "login":
            return cmd_login(a)
        if a.cmd == "history":
            return cmd_history(a)
        if a.cmd == "watch":
            return cmd_watch(a)
        if a.cmd == "serve":
            return cmd_serve(a)
        if a.cmd == "games":
            return cmd_games(a)
    except KeyboardInterrupt:
        print("\nstop", file=sys.stderr)
        return 0
    except Exception as e:
        print("[!] %s" % e, file=sys.stderr)
        return 1
    ap.print_help()
    return 0


# ======================================================================
# RENDER MODE: chay 24/7 chi bang bien moi truong
#   G68_PHONE, G68_PASSWORD (bat buoc) | G68_GAME=all|hu|md5 | G68_API_ID
#   G68_WEBHOOK | G68_ONLINE_WINDOW | PORT, RENDER_EXTERNAL_URL (Render tu cap)
# ======================================================================
def _log(m):
    print(m, file=sys.stderr, flush=True)


def _keepalive(url):
    """Tu goi /health moi 10 phut de goi free khong bi sleep."""
    target = url.rstrip("/") + "/health"
    while True:
        time.sleep(600)
        try:
            urllib.request.urlopen(target, timeout=15).read()
        except Exception as e:
            _log("keepalive loi: %s" % e)


def run_render():
    phone = os.environ.get("G68_PHONE")
    password = os.environ.get("G68_PASSWORD")
    if not phone or not password:
        _log("Thieu bien moi truong G68_PHONE / G68_PASSWORD")
        return 1
    for i in range(1, 6):
        try:
            cfg = api_login(phone, password)
            _log("dang nhap OK user_id=%s" % cfg.get("user_id"))
            break
        except Exception as e:
            _log("dang nhap that bai (%d/5): %s" % (i, e))
            time.sleep(5 * i)
    else:
        return 1

    game = os.environ.get("G68_GAME", "all")
    aliases = list(GAMES) if game == "all" else [game]
    eng = Engine(aliases, Store(), webhook=os.environ.get("G68_WEBHOOK") or None,
                 jsonl=None, log=_log)
    threading.Thread(target=eng.start, daemon=True).start()

    ext = os.environ.get("RENDER_EXTERNAL_URL")
    if ext:
        threading.Thread(target=_keepalive, args=(ext,), daemon=True).start()

    api = Api(eng, api_id=os.environ.get("G68_API_ID", "noname09"),
              online_window=int(os.environ.get("G68_ONLINE_WINDOW", "180")))
    api.start(int(os.environ.get("PORT", "8787")), "0.0.0.0")
    return 0


if __name__ == "__main__":
    # khong co tham so + co G68_PHONE -> che do Render; nguoc lai chay CLI nhu cu
    if len(sys.argv) == 1 and os.environ.get("G68_PHONE"):
        sys.exit(run_render())
    sys.exit(main())
