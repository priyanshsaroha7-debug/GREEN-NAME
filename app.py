#!/usr/bin/env python3
""
import os
import sys
import json
import time
import tempfile
import threading
import collections
import secrets
import sqlite3
from flask import send_from_directory
import subprocess
from pathlib import Path

from flask import Flask, request, session, jsonify
from werkzeug.security import generate_password_hash, check_password_hash

BASE = Path(__file__).resolve().parent
DB_PATH = BASE / "users.db"

app = Flask(__name__)
app.secret_key = os.environ.get("CRAFT_WEB_SECRET") or secrets.token_hex(32)
app.config["PERMANENT_SESSION_LIFETIME"] = 60 * 60 * 24 * 7
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"

STATUS_PREFIX  = "<<<STATUS>>>"
MAX_LOG_LINES  = int(os.environ.get("MAX_LOG_LINES", "10000"))


# ============================================================
# DATABASE
# ============================================================
def _db():
    cx = sqlite3.connect(DB_PATH)
    cx.row_factory = sqlite3.Row
    return cx


def init_db():
    with _db() as cx:
        cx.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                username      TEXT UNIQUE NOT NULL,
                password_hash TEXT NOT NULL,
                created_at    REAL NOT NULL
            )
        """)
        cx.execute("PRAGMA journal_mode=WAL")
        cx.commit()


def get_user(username):
    with _db() as cx:
        return cx.execute(
            "SELECT * FROM users WHERE username=?", (username,)
        ).fetchone()


def create_user(username, password):
    with _db() as cx:
        cx.execute(
            "INSERT INTO users (username, password_hash, created_at) VALUES (?, ?, ?)",
            (username, generate_password_hash(password), time.time()),
        )
        cx.commit()


# ============================================================
# BULK RUNNER
# ============================================================
class BulkRunner:
    def __init__(self):
        self.proc = None
        self.lines = collections.deque(maxlen=MAX_LOG_LINES)
        self.total = 0
        self.lock = threading.Lock()
        self.accounts_path = None
        self.started_at = None
        self.map_code = None
        self.state = "idle"        # idle | running | stopping | exited
        self.last_error = None
        self.counters = self._empty_counters()

    # ── counters ────────────────────────────────────────
    def _empty_counters(self, accounts=None):
        per = {}
        if accounts:
            for a in accounts:
                name = a.get("name") or a.get("uid") or "?"
                per[name] = {"attempts": 0, "joined": 0,
                             "playing": 0, "finished": 0}
        return {
            "attempts": 0, "joined": 0, "playing": 0, "finished": 0,
            "per_account": per,
        }

    def _account_stats(self, name):
        per = self.counters["per_account"]
        if name not in per:
            per[name] = {"attempts": 0, "joined": 0, "playing": 0, "finished": 0}
        return per[name]

    def _handle_event(self, evt):
        """Apply a parsed <<<STATUS>>> event to the counters. Caller holds lock."""
        event = evt.get("event")
        acct  = evt.get("account", "?")
        stats = self._account_stats(acct)

        if event == "attempt":
            stats["attempts"] += 1
            self.counters["attempts"] += 1
        elif event == "joined":
            stats["joined"] += 1
            stats["playing"] += 1
            self.counters["joined"] += 1
            self.counters["playing"] += 1
        elif event == "finished":
            if stats["playing"] > 0:
                stats["playing"] -= 1
            if self.counters["playing"] > 0:
                self.counters["playing"] -= 1
            stats["finished"] += 1
            self.counters["finished"] += 1

    def _humanize_event(self, evt):
        event = evt.get("event")
        acct  = evt.get("account", "?")
        attempt = evt.get("attempt", 0)
        if event == "attempt":
            return f"[i] [{acct}] attempt #{attempt}"
        if event == "joined":
            return f"[i] [{acct}] ✔ joined (playing → {self.counters['playing']})"
        if event == "finished":
            reason = evt.get("reason", "")
            return f"[i] [{acct}] ✔ finished ({reason}, " \
                   f"playing → {self.counters['playing']})"
        return f"[i] [{acct}] {event}"

    # ── start ────────────────────────────────────────────
    def start(self, accounts, map_code):
        # kill any previous run cleanly
        if self.proc and self.proc.poll() is None:
            try: self.stop()
            except Exception: pass

        fd, path = tempfile.mkstemp(prefix="craft_acc_", suffix=".json")
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(accounts, f)
        self.accounts_path = path
        self.map_code = map_code
        self.started_at = time.time()
        self.last_error = None
        self.state = "running"

        with self.lock:
            self.lines.clear()
            self.total = 0
            self.counters = self._empty_counters(accounts)

        cmd = [
            sys.executable, "-u", str(BASE / "craftland_bulk.py"),
            "--accounts", path,
            "--map", map_code,
            "--yes",
            "--no-traffic-print",
        ]
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"

        try:
            self.proc = subprocess.Popen(
                cmd, cwd=str(BASE),
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                env=env, bufsize=1, text=True,
            )
        except Exception as e:
            self.state = "exited"
            self.last_error = str(e)
            raise

        threading.Thread(target=self._reader, daemon=True).start()
        return len(accounts)

    # ── reader thread ────────────────────────────────────
    def _reader(self):
        try:
            assert self.proc and self.proc.stdout
            for raw in self.proc.stdout:
                line = raw.rstrip("\n")

                if line.startswith(STATUS_PREFIX):
                    try:
                        evt = json.loads(line[len(STATUS_PREFIX):])
                    except json.JSONDecodeError:
                        evt = None
                    if evt:
                        with self.lock:
                            self._handle_event(evt)
                            self.lines.append(self._humanize_event(evt))
                            self.total += 1
                        continue
                    # fall through: bad json → show raw

                with self.lock:
                    self.lines.append(line)
                    self.total += 1
        except Exception as e:
            with self.lock:
                self.lines.append(f"[!] reader error: {e}")
                self.total += 1
        finally:
            with self.lock:
                self.state = "exited"
                if self.proc and self.proc.returncode not in (0, None) \
                        and not self.last_error:
                    self.last_error = f"exited with code {self.proc.returncode}"
                # all UDP tasks died with the process → 0 playing
                self.counters["playing"] = 0
                for s in self.counters["per_account"].values():
                    s["playing"] = 0

    # ── stop ─────────────────────────────────────────────
    def stop(self):
        if not self.proc or self.proc.poll() is not None:
            self.state = "exited"
            self._cleanup()
            return
        self.state = "stopping"
        try:
            self.proc.terminate()
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            try: self.proc.wait(timeout=5)
            except Exception: pass
        self.state = "exited"
        self._cleanup()

    def _cleanup(self):
        if self.accounts_path:
            try: os.unlink(self.accounts_path)
            except Exception: pass
            self.accounts_path = None

    # ── status / poll ────────────────────────────────────
    def status(self, since=0):
        with self.lock:
            total = self.total
            buf_len = len(self.lines)
            oldest  = total - buf_len

            if since >= total:
                new_lines = []
            elif since < oldest:
                new_lines = list(self.lines)
            else:
                new_lines = list(self.lines)[since - oldest:]

            counters = {
                "attempts": self.counters["attempts"],
                "joined":   self.counters["joined"],
                "playing":  self.counters["playing"],
                "finished": self.counters["finished"],
                "per_account": {
                    k: dict(v) for k, v in self.counters["per_account"].items()
                },
            }
            return {
                "state":      self.state,
                "running":    bool(self.proc and self.proc.poll() is None),
                "started_at": self.started_at,
                "uptime":     (time.time() - self.started_at) if self.started_at else 0,
                "map_code":   self.map_code,
                "last_error": self.last_error,
                "total_lines": total,
                "lines":      new_lines,
                "counters":   counters,
            }

    def counters_only(self):
        with self.lock:
            return {
                "attempts": self.counters["attempts"],
                "joined":   self.counters["joined"],
                "playing":  self.counters["playing"],
                "finished": self.counters["finished"],
                "per_account": {
                    k: dict(v) for k, v in self.counters["per_account"].items()
                },
            }


runners = {}
runners_lock = threading.Lock()


def get_runner():
    user = session.get("user")
    if not user:
        return None
    with runners_lock:
        if user not in runners:
            runners[user] = BulkRunner()
        return runners[user]


# ============================================================
# AUTH
# ============================================================
def _payload():
    """Accept JSON body, form data, or query — whichever has data."""
    if request.is_json:
        return request.get_json(silent=True) or {}
    if request.form:
        return request.form.to_dict()
    return request.args.to_dict()


import re
_USER_RE = re.compile(r"^[A-Za-z0-9_\-]{3,32}$")
@app.route("/")
def RishuxHoMe():
    return send_from_directory(BASE, "rishu_craftland_dashboard.html")

@app.route("/register", methods=["POST"])
def register():
    d = _payload()
    username = (d.get("username") or "").strip()
    password = d.get("password") or ""

    if not username or not password:
        return jsonify(error="username and password required"), 400
    if not _USER_RE.fullmatch(username):
        return jsonify(error="username must be 3–32 chars [A-Za-z0-9_-]"), 400
    if len(password) < 4:
        return jsonify(error="password must be at least 4 chars"), 400
    if get_user(username):
        return jsonify(error="username already taken"), 409

    create_user(username, password)
    session.permanent = True
    session["user"] = username
    return jsonify(ok=True, username=username)


@app.route("/login", methods=["POST"])
def login():
    d = _payload()
    username = (d.get("username") or "").strip()
    password = d.get("password") or ""

    user = get_user(username)
    if not user or not check_password_hash(user["password_hash"], password):
        return jsonify(error="invalid username or password"), 401

    session.permanent = True
    session["user"] = username
    return jsonify(ok=True, username=username)


@app.route("/logout", methods=["POST"])
def logout():
    session.pop("user", None)
    return jsonify(ok=True)


@app.route("/api/me")
def me():
    user = session.get("user")
    if not user:
        return jsonify(error="not logged in"), 401
    return jsonify(username=user)


# ============================================================
# RUNNER API
# ============================================================
def _require_user():
    return session.get("user")


def _normalize_map(raw):
    code = re.sub(r"(?i)^#?FREEFIRE", "", raw or "").split("/")[0].strip()
    return code


@app.route("/api/start", methods=["POST"])
def api_start():
    if not _require_user():
        return jsonify(error="not logged in"), 401

    d = _payload()
    accounts = d.get("accounts")
    map_code = _normalize_map(d.get("map_code", ""))

    if len(map_code) != 36:
        return jsonify(error="map_code must be 36 chars after #FREEFIRE"), 400
    if not isinstance(accounts, list) or not accounts:
        return jsonify(error="accounts must be a non-empty array"), 400

    norm = []
    for a in accounts:
        if not isinstance(a, dict):
            continue
        uid = a.get("uid") or a.get("user") or a.get("id")
        pw  = a.get("password") or a.get("pass") or a.get("pw")
        if not uid or not pw:
            continue
        norm.append({
            "uid":      str(uid),
            "password": str(pw),
            "name":     a.get("name") or str(uid),
        })
    if not norm:
        return jsonify(error="no valid {uid, password} entries"), 400

    try:
        count = get_runner().start(norm, map_code)
    except Exception as e:
        return jsonify(error=str(e)), 400
    return jsonify(ok=True, count=count, map_code=map_code)


@app.route("/api/stop", methods=["POST"])
def api_stop():
    if not _require_user():
        return jsonify(error="not logged in"), 401
    get_runner().stop()
    return jsonify(ok=True)


@app.route("/api/status")
def api_status():
    if not _require_user():
        return jsonify(error="not logged in"), 401
    try:
        since = int(request.args.get("since", 0))
    except ValueError:
        since = 0
    return jsonify(get_runner().status(since))


@app.route("/api/counters")
def api_counters():
    if not _require_user():
        return jsonify(error="not logged in"), 401
    return jsonify(get_runner().counters_only())


# ============================================================
# MAIN
# ============================================================
if __name__ == "__main__":
    init_db()
    print("=" * 64)
    print("  Craftland Bulk — Backend API")
    print("  http://localhost:8080")
    print("=" * 64)
    app.run(host="0.0.0.0", port=5002, threaded=True, debug=False)