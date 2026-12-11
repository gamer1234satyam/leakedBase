#!/usr/bin/env python3
"""
app.py — Rajabets Search API (Flask).

- Pure Flask, no Gradio, no FastAPI, no DuckDB.
- Streaming CSV loader with hash indexes.
- Smart phone normalization: +91, 91, 0, or bare 10-digit — sab match karega.
- Root shows API info (JSON), not HTML.

deps:
    pip install flask httpx phonenumbers
run:
    python app.py
"""

import csv
import json
import os
import re
import threading
import time
from typing import Any, Optional

import httpx
import phonenumbers
from flask import Flask, Response, jsonify, request

# ── Config ──────────────────────────────────────────────────────────────────
# NOTE: if the GitHub URL 404s, replace with the correct raw URL from the repo.
# Example: https://raw.githubusercontent.com/<user>/<repo>/<branch>/<file>.csv
CSV_URL = os.environ.get(
    "RAJABETS_CSV_URL",
    "https://raw.githubusercontent.com/tgXzri/Rajabets/main/clean.csv",
).strip()

QUERY_CACHE_SIZE = int(os.environ.get("RAJABETS_QUERY_CACHE", "8192"))
QUERY_CACHE_TTL  = int(os.environ.get("RAJABETS_QUERY_TTL", "600"))
HTTP_PORT        = int(os.environ.get("PORT", "7860"))
HOST             = os.environ.get("HOST", "0.0.0.0")

SEARCH_FIELDS = ["id", "email", "username", "first_name", "last_name", "phone", "country", "city"]

# ── Phone normalization ─────────────────────────────────────────────────────
# Produces canonical variants for a given input so that +91, 91, 0, and bare
# 10-digit numbers all resolve to the same underlying record.
_DIGITS_RE = re.compile(r"\D+")

def phone_variants(raw: str) -> set[str]:
    """Return all plausible stored forms of a phone number."""
    if not raw:
        return set()
    s = raw.strip()
    digits = _DIGITS_RE.sub("", s)
    out: set[str] = {s, digits}

    # try E.164 parse (needs region for bare numbers)
    for region in ("IN", None):
        try:
            pn = phonenumbers.parse(s, region)
            if phonenumbers.is_valid_number(pn):
                e164 = phonenumbers.format_number(pn, phonenumbers.PhoneNumberFormat.E164)
                out.add(e164)
                out.add(e164.lstrip("+"))
                national = phonenumbers.format_number(pn, phonenumbers.PhoneNumberFormat.NATIONAL)
                out.add(_DIGITS_RE.sub("", national))
        except phonenumbers.NumberParseException:
            pass

    # India-specific heuristics
    if digits.startswith("91") and len(digits) == 12:
        out.add(digits[2:])          # 10-digit
        out.add("0" + digits[2:])    # 0 + 10-digit
        out.add("+91" + digits[2:])  # +91 + 10-digit
    if digits.startswith("0") and len(digits) == 11:
        out.add(digits[1:])          # 10-digit
        out.add("91" + digits[1:])   # 91 + 10-digit
        out.add("+91" + digits[1:])
    if len(digits) == 10:
        out.add("91" + digits)
        out.add("+91" + digits)
        out.add("0" + digits)

    # drop empties
    return {v for v in out if v}


# ── Store ───────────────────────────────────────────────────────────────────
class Store:
    def __init__(self):
        self.rows: list[dict] = []
        self.idx: dict[str, dict[str, list[dict]]] = {
            "phone": {}, "id": {}, "email": {}, "username": {},
        }
        self.name_idx: dict[str, list[dict]] = {}
        self.ready = threading.Event()
        self.lock = threading.Lock()

    def load_stream(self) -> None:
        if self.ready.is_set():
            return
        with self.lock:
            if self.ready.is_set():
                return
            t0 = time.perf_counter()
            print(f"[stream] opening {CSV_URL}")

            with httpx.stream(
                "GET", CSV_URL,
                headers={"User-Agent": "rajabets-search/6.0"},
                timeout=httpx.Timeout(60.0, connect=10.0),
                follow_redirects=True,
            ) as r:
                r.raise_for_status()
                print(f"[stream] {r.status_code} — len={r.headers.get('Content-Length') or 'chunked'}")

                reader = csv.DictReader(r.iter_lines())
                idx_phone, idx_id, idx_email, idx_user = {}, {}, {}, {}
                name_idx: dict[str, list[dict]] = {}
                rows: list[dict] = []

                for row in reader:
                    clean = {k: (row.get(k) or "").strip() for k in SEARCH_FIELDS}
                    rows.append(clean)

                    # phone index: store under all variants
                    pv = phone_variants(clean["phone"])
                    for v in pv:
                        idx_phone.setdefault(v, []).append(clean)

                    for field, bucket in (
                        ("id", idx_id), ("email", idx_email), ("username", idx_user),
                    ):
                        v = clean[field]
                        if v:
                            key = v if field == "id" else v.lower()
                            bucket.setdefault(key, []).append(clean)

                    fn, ln = clean["first_name"].lower(), clean["last_name"].lower()
                    if fn:
                        name_idx.setdefault(fn, []).append(clean)
                    if ln:
                        name_idx.setdefault(ln, []).append(clean)
                    if fn or ln:
                        full = f"{fn} {ln}".strip()
                        if full:
                            name_idx.setdefault(full, []).append(clean)

                dt = time.perf_counter() - t0
                self.rows = rows
                self.idx.update({"phone": idx_phone, "id": idx_id,
                                 "email": idx_email, "username": idx_user})
                self.name_idx = name_idx
                self.ready.set()
                print(f"[stream] {len(rows):,} rows in {dt:.2f}s "
                      f"(phone={len(idx_phone):,} email={len(idx_email):,} "
                      f"user={len(idx_user):,} names={len(name_idx):,})")

    def exact(self, field: str, value: str, limit: int) -> list[dict]:
        if field == "phone":
            out, seen = [], set()
            for v in phone_variants(value):
                for row in self.idx["phone"].get(v, []):
                    rid = row.get("id", "")
                    if rid in seen:
                        continue
                    seen.add(rid)
                    out.append(row)
                    if len(out) >= limit:
                        return out
            return out
        if field not in self.idx:
            return []
        key = value if field == "id" else value.lower()
        return self.idx[field].get(key, [])[:limit]

    def contains(self, field: str, value: str, limit: int) -> list[dict]:
        needle = value.lower()
        out = []
        if field in ("first_name", "last_name", "username", "email", "country", "city"):
            for row in self.rows:
                if needle in row.get(field, "").lower():
                    out.append(row)
                    if len(out) >= limit:
                        break
        return out

    def name_search(self, value: str, limit: int) -> list[dict]:
        needle = value.lower().strip()
        direct = self.name_idx.get(needle)
        if direct:
            return direct[:limit]
        out, seen = [], set()
        for key, rws in self.name_idx.items():
            if needle in key:
                for row in rws:
                    rid = row.get("id", "")
                    if rid in seen:
                        continue
                    seen.add(rid)
                    out.append(row)
                    if len(out) >= limit:
                        return out
        return out


store = Store()


# ── Query cache ─────────────────────────────────────────────────────────────
class _TTLCache:
    def __init__(self, maxsize: int, ttl: int):
        self._max, self._ttl = maxsize, ttl
        self._d: dict[str, tuple[float, Any]] = {}
        self._lock = threading.Lock()

    def get(self, k: str):
        now = time.time()
        with self._lock:
            v = self._d.get(k)
            if not v:
                return None
            exp, val = v
            if exp < now:
                self._d.pop(k, None)
                return None
            return val

    def set(self, k: str, val: Any):
        now = time.time()
        with self._lock:
            if len(self._d) >= self._max:
                for kk in sorted(self._d, key=lambda x: self._d[x][0])[: self._max // 10]:
                    self._d.pop(kk, None)
            self._d[k] = (now + self._ttl, val)

    def stats(self):
        with self._lock:
            return {"entries": len(self._d), "maxsize": self._max, "ttl": self._ttl}


_qcache = _TTLCache(QUERY_CACHE_SIZE, QUERY_CACHE_TTL)


# ── Search ──────────────────────────────────────────────────────────────────
def _run_field_search(field: str, value: str, mode: str, limit: int) -> dict:
    if field not in SEARCH_FIELDS:
        raise ValueError(f"unknown field: {field}")
    ck = f"{field}|{mode}|{limit}|{value}"
    cached = _qcache.get(ck)
    if cached is not None:
        return cached

    if mode == "exact":
        results = store.exact(field, value, limit)
    elif mode == "contains":
        results = store.contains(field, value, limit)
    else:
        raise ValueError(f"unknown mode: {mode}")

    out = {"field": field, "value": value, "mode": mode,
           "count": len(results), "results": results}
    _qcache.set(ck, out)
    return out


def _unified_search(q: str, limit: int = 20) -> dict:
    q = q.strip()
    if not q:
        return {"query": q, "searched_fields": [], "count": 0, "results": []}
    ck = f"u|{limit}|{q}"
    cached = _qcache.get(ck)
    if cached is not None:
        return cached

    all_rows, searched = [], []
    # treat as phone if digits dominate
    digits = _DIGITS_RE.sub("", q)
    is_phone = len(digits) >= 6 and len(digits) >= len(q) * 0.6

    if is_phone:
        r = _run_field_search("phone", q, "exact", limit)
        all_rows.extend(r["results"])
        searched.append("phone")
        if not all_rows:
            r = _run_field_search("id", q, "exact", limit)
            all_rows.extend(r["results"])
            searched.append("id")
    else:
        if "@" in q:
            r = _run_field_search("email", q, "exact", limit)
            all_rows.extend(r["results"])
            searched.append("email")
        if not all_rows:
            r = _run_field_search("username", q, "exact", limit)
            all_rows.extend(r["results"])
            searched.append("username")
        if len(all_rows) < limit:
            extra = store.name_search(q, limit - len(all_rows))
            if extra:
                all_rows.extend(extra)
                searched.append("name")
        if len(all_rows) < limit:
            for f in ["email", "username"]:
                r = _run_field_search(f, q, "contains", limit - len(all_rows))
                if r["results"]:
                    all_rows.extend(r["results"])
                    searched.append(f"{f}(contains)")
                if len(all_rows) >= limit:
                    break

    seen, dedup = set(), []
    for row in all_rows:
        rid = row.get("id", "")
        if rid and rid in seen:
            continue
        if rid:
            seen.add(rid)
        dedup.append(row)

    out = {"query": q, "searched_fields": searched,
           "count": len(dedup[:limit]), "results": dedup[:limit]}
    _qcache.set(ck, out)
    return out


# ── Flask app ───────────────────────────────────────────────────────────────
app = Flask(__name__)

@app.after_request
def add_developer_credit(response):
    if response.content_type and "application/json" in response.content_type:
        try:
            data = response.get_json()
            if isinstance(data, dict):
                data["developer"] = "@cyberrax"
                response.set_data(json.dumps(data))
        except Exception:
            pass
    return response



@app.after_request
def _cors(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type"
    return resp


@app.route("/", methods=["GET"])
def root():
    return jsonify({
        "app": "Rajabets Search API",
        "source": CSV_URL,
        "source_type": "streaming-http-csv",
        "rows": len(store.rows),
        "ready": store.ready.is_set(),
        "fields": SEARCH_FIELDS,
        "endpoints": {
            "search": "/search?q=<phone|email|username|name>",
            "field_search": "/search?field=phone&q=123&mode=exact",
            "batch": "POST /search/parallel",
            "warm": "/warm",
            "health": "/health",
        },
    })


@app.route("/health", methods=["GET"])
def health():
    return jsonify({
        "status": "ok",
        "ready": store.ready.is_set(),
        "rows": len(store.rows),
        "query_cache": _qcache.stats(),
    })


@app.route("/warm", methods=["GET"])
def warm():
    store.load_stream()
    return jsonify({"ok": True, "rows": len(store.rows)})


@app.route("/search", methods=["GET"])
def search():
    q_val = (request.args.get("q") or request.args.get("mobile") or "").strip()
    if not q_val:
        return jsonify({"error": "provide q or mobile"}), 422

    field = request.args.get("field")
    mode = request.args.get("mode", "exact")
    try:
        limit = int(request.args.get("limit", 20))
    except ValueError:
        limit = 20
    limit = max(1, min(200, limit))
    pretty = request.args.get("pretty") == "true"

    if not store.ready.is_set():
        store.load_stream()

    if field:
        try:
            data = _run_field_search(field, q_val, mode, limit)
        except ValueError as e:
            return jsonify({"error": str(e)}), 400
    else:
        data = _unified_search(q_val, limit)

    result = {"success": bool(data["count"]), **data,
              "number": q_val, "total": data["count"]}
    body = json.dumps(result, indent=2 if pretty else None, ensure_ascii=False)
    return Response(
        body,
        mimetype="application/json",
        headers={"Cache-Control": "public, max-age=120"},
    )


@app.route("/search/parallel", methods=["POST", "OPTIONS"])
def search_parallel():
    if request.method == "OPTIONS":
        return ("", 204)
    payload = request.get_json(silent=True) or {}
    queries = payload.get("queries") or []
    if not isinstance(queries, list) or not queries:
        return jsonify({"error": "queries must not be empty"}), 400
    if len(queries) > 100:
        return jsonify({"error": "max 100 queries per batch"}), 400
    default_limit = int(payload.get("limit", 20))

    if not store.ready.is_set():
        store.load_stream()

    results = []
    for item in queries:
        f = item.get("field", "phone")
        v = item.get("value", "")
        m = item.get("mode", "exact")
        l = int(item.get("limit", default_limit))
        try:
            results.append(_run_field_search(f, v, m, l))
        except Exception as e:
            results.append({"field": f, "value": v, "error": str(e), "count": 0, "results": []})

    return jsonify({"searches": len(queries), "results": results})


# ── Boot ────────────────────────────────────────────────────────────────────
def _bg_load():
    try:
        store.load_stream()
    except Exception as e:
        print(f"[stream] failed: {e}")


if __name__ == "__main__":
    threading.Thread(target=_bg_load, daemon=True).start()
    print(f"[boot] Flask on http://{HOST}:{HTTP_PORT}")
    app.run(host=HOST, port=HTTP_PORT, threaded=True, debug=False, use_reloader=False)