#!/usr/bin/env python3
"""
Auto-Poster Bot (batch edition) - a menu-driven Telegram bot built on the official Bot API.

How it works
  1. You (the owner) type /post in the private chat, then send or forward posts: photo +
     caption, video, GIF, file or text. They are saved in a library (hundreds are fine).
     Type /done to stop. Nothing is saved unless /post was typed first
     (or you reply to a message with /post to save just that one).
  2. You add the bot to your channel (as admin with "Post messages") or to a group you
     administer. From then on it posts in BATCHES: by default 10 posts in one go, 3 times a
     day, at random times. Every post is picked at random from the library (no repeats in a
     chat until all posts were used, and never the same post twice in one batch).
  3. Menu -> "Send 10 to ALL chats now": one tap sends 10 posts to every active chat.
     Menu -> "Choose chats & send now": tick the groups/channels you want and send a batch.
  4. If sending fails it retries automatically and carries on from where the batch stopped.
     Problems that retrying cannot fix (bot removed, no permission) pause that chat and tell you.

Only the owner(s) listed in OWNER_IDS can use the menu and fill the library. Anyone can add
the bot to their group or channel and it starts posting there from the owner's library
(Settings -> "Anyone can add me" switches this off; then it leaves chats added by others).

Setup:  pip install requests tzdata
        set BOT_TOKEN=...   and   set OWNER_IDS=your_telegram_id     (see the chat message)
        python autoposter_bot.py
"""
import hashlib
import html
import json
import os
import random
import sqlite3
import sys
import threading
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import requests

# ------------------------------------------------------------------ settings
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
OWNER_IDS_RAW = os.environ.get("OWNER_IDS", "")        # e.g. "123456789" or "123,456"
TZ = ZoneInfo(os.environ.get("TIMEZONE", "Asia/Kolkata"))
DB_FILE = os.environ.get("DB_FILE", "autoposter_batch.db")
API_BASE = os.environ.get("TELEGRAM_API_BASE", "https://api.telegram.org")
SEND_SPACING = float(os.environ.get("SEND_SPACING", "1.0"))        # pause between two batches
MAX_LATE_SECONDS = int(os.environ.get("MAX_LATE_MINUTES", "120")) * 60
GIVE_UP_SECONDS = int(os.environ.get("RETRY_GIVE_UP_HOURS", "6")) * 3600
ACK_QUIET = 3.0                                         # wait this long after the last upload before confirming
BACKOFF = [10, 30, 60, 120, 300, 600, 900]              # retry delays in seconds (the last one repeats)

# Changeable from the Settings menu; these are the first-run defaults.
DEFAULTS = {
    "start_hour": 8,       # earliest hour for automatic batches
    "end_hour": 22,        # automatic batches start before this hour
    "min_gap": 180,        # minimum minutes between two automatic batches in one chat
    "batches": 3,          # automatic batches per day (for newly added chats)
    "batch_size": 10,      # posts per batch (for newly added chats)
    "post_gap": 4,         # seconds between posts inside a batch (keeps Telegram's rate limits happy)
    "manual_size": 10,     # posts per "Send batch now"
    "paused": 0,
    "open_mode": 1,        # 1 = anyone who adds the bot to a group/channel starts getting posts
}

OWNER_IDS = set()
db = None
db_lock = threading.RLock()
ack_lock = threading.Lock()
acks = {}   # owner id -> [saved, duplicates, last_upload_time]


def log(*args):
    print(f"[{datetime.now(TZ):%Y-%m-%d %H:%M:%S}]", *args, flush=True)


# ------------------------------------------------------------------ database
SCHEMA = """
CREATE TABLE IF NOT EXISTS posts(
    id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, file_id TEXT, text TEXT,
    entities TEXT, uniq TEXT UNIQUE, active INTEGER NOT NULL DEFAULT 1, added_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS chats(
    chat_id INTEGER PRIMARY KEY, title TEXT, type TEXT, status TEXT NOT NULL, pause_reason TEXT,
    role TEXT NOT NULL DEFAULT 'target', batches INTEGER NOT NULL, batch_size INTEGER NOT NULL,
    sel INTEGER NOT NULL DEFAULT 1, planned_date TEXT, added_by INTEGER, added_at INTEGER);
CREATE TABLE IF NOT EXISTS schedule(
    id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, local_date TEXT NOT NULL,
    planned_at INTEGER NOT NULL, run_at INTEGER NOT NULL, size INTEGER NOT NULL,
    sent INTEGER NOT NULL DEFAULT 0, source TEXT NOT NULL DEFAULT 'auto',
    status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT, done_at INTEGER);
CREATE INDEX IF NOT EXISTS idx_sched ON schedule(status, run_at);
CREATE TABLE IF NOT EXISTS used(chat_id INTEGER, post_id INTEGER, PRIMARY KEY(chat_id, post_id));
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS kv(key TEXT PRIMARY KEY, value TEXT);
"""


def init_db():
    global db
    db = sqlite3.connect(DB_FILE, check_same_thread=False)
    db.row_factory = sqlite3.Row
    with db_lock:
        db.executescript(SCHEMA)
        db.commit()


def rows(sql, args=()):
    with db_lock:
        return db.execute(sql, args).fetchall()


def one(sql, args=()):
    r = rows(sql, args)
    return r[0] if r else None


def count(sql, args=()):
    return rows(sql, args)[0][0]


def exe(sql, args=()):
    with db_lock:
        cur = db.execute(sql, args)
        db.commit()
        return cur.rowcount


def get_setting(key):
    r = one("SELECT value FROM settings WHERE key=?", (key,))
    return int(r["value"]) if r else DEFAULTS[key]


def set_setting(key, value):
    exe("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, str(value)))


def kv_get(key):
    r = one("SELECT value FROM kv WHERE key=?", (key,))
    return r["value"] if r else None


def kv_set(key, value):
    exe("INSERT INTO kv(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, str(value)))


# ------------------------------------------------------------------ Telegram API
class TgError(Exception):
    def __init__(self, code, description, params=None):
        super().__init__(f"{code}: {description}")
        self.code = code
        self.description = description or ""
        self.params = params or {}


class TgNetworkError(Exception):
    pass


def api(method, payload=None, timeout=40):
    url = f"{API_BASE}/bot{BOT_TOKEN}/{method}"
    try:
        r = requests.post(url, json=payload or {}, timeout=timeout)
        body = r.json()
    except (requests.RequestException, ValueError) as e:
        # Only the error type is kept: the full message would contain the bot token.
        raise TgNetworkError(type(e).__name__)
    if body.get("ok"):
        return body.get("result")
    raise TgError(body.get("error_code", r.status_code), body.get("description", ""),
                  body.get("parameters") or {})


def esc(s):
    return html.escape(str(s if s is not None else ""), quote=False)


def btn(text, data):
    return {"text": text, "callback_data": data}


def kb(*button_rows):
    return {"inline_keyboard": [list(r) for r in button_rows]}


def send_text(chat_id, text, markup=None):
    p = {"chat_id": chat_id, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True}
    if markup:
        p["reply_markup"] = markup
    return api("sendMessage", p)


def show(chat_id, message_id, text, markup=None):
    """Edit the menu message in place; send a new one if it can't be edited."""
    p = {"chat_id": chat_id, "message_id": message_id, "text": text, "parse_mode": "HTML",
         "disable_web_page_preview": True}
    if markup:
        p["reply_markup"] = markup
    try:
        api("editMessageText", p)
    except TgError as e:
        if "not modified" in e.description.lower():
            return
        send_text(chat_id, text, markup)


def notify(text, markup=None):
    for uid in OWNER_IDS:
        try:
            send_text(uid, text, markup)
        except (TgError, TgNetworkError):
            pass


def notify_throttled(key, seconds, text):
    last = kv_get("n:" + key)
    if last and time.time() - float(last) < seconds:
        return
    kv_set("n:" + key, time.time())
    notify(text)


def send_post(chat_id, post, markup=None):
    """Send one library post to a chat."""
    p = {"chat_id": chat_id}
    if markup:
        p["reply_markup"] = markup
    ents = json.loads(post["entities"]) if post["entities"] else None
    kind = post["kind"]
    if kind == "text":
        p["text"] = post["text"] or ""
        if ents:
            p["entities"] = ents
        return api("sendMessage", p)
    method, field = {"photo": ("sendPhoto", "photo"), "video": ("sendVideo", "video"),
                     "animation": ("sendAnimation", "animation"),
                     "document": ("sendDocument", "document")}[kind]
    p[field] = post["file_id"]
    if post["text"]:
        p["caption"] = post["text"]
        if ents:
            p["caption_entities"] = ents
    return api(method, p)


# ------------------------------------------------------------------ library
def extract_post(m):
    """Turn a Telegram message into a library entry (or None if the type isn't supported)."""
    has_caption = m.get("caption") is not None
    text = (m.get("caption") if has_caption else m.get("text")) or ""
    ents = m.get("caption_entities") if has_caption else m.get("entities")
    f = None
    if "photo" in m:
        kind, f = "photo", m["photo"][-1]
    elif "video" in m:
        kind, f = "video", m["video"]
    elif "animation" in m:
        kind, f = "animation", m["animation"]
    elif "document" in m:
        kind, f = "document", m["document"]
    elif m.get("text"):
        kind = "text"
    else:
        return None
    unique = (f or {}).get("file_unique_id", "")
    return {
        "kind": kind,
        "file_id": f["file_id"] if f else None,
        "text": text,
        "entities": json.dumps(ents) if ents else None,
        "uniq": hashlib.sha1(f"{kind}|{unique}|{text}".encode("utf-8")).hexdigest(),
    }


def save_post(post):
    """Returns True if saved, False if it was a duplicate."""
    return exe("INSERT OR IGNORE INTO posts(kind,file_id,text,entities,uniq,added_at) VALUES(?,?,?,?,?,?)",
               (post["kind"], post["file_id"], post["text"], post["entities"], post["uniq"],
                int(time.time()))) > 0


def lib_count():
    return count("SELECT COUNT(*) FROM posts WHERE active=1")


def save_mode(uid):
    """True while the owner is in 'adding posts' mode (started with /post)."""
    return kv_get(f"savemode:{uid}") == "1"


def set_save_mode(uid, on):
    kv_set(f"savemode:{uid}", "1" if on else "0")


def hint_throttled(uid):
    """Tell the owner (at most every 30 s) that a message was NOT saved."""
    last = kv_get(f"hint:{uid}")
    if last and time.time() - float(last) < 30:
        return
    kv_set(f"hint:{uid}", time.time())
    try:
        send_text(uid, "ℹ️ Not saved. Type /post first, then send your posts "
                       "(or reply to a message with /post to save just that one).")
    except (TgError, TgNetworkError):
        pass


def pick_post(chat_id, exclude=()):
    """Random post for this chat. Each post is used once before any repeats, and never
    twice inside the same batch (exclude)."""
    ex = set(exclude)
    ids = [r["id"] for r in rows(
        "SELECT id FROM posts WHERE active=1 AND id NOT IN (SELECT post_id FROM used WHERE chat_id=?)",
        (chat_id,)) if r["id"] not in ex]
    if not ids:
        exe("DELETE FROM used WHERE chat_id=?", (chat_id,))
        ids = [r["id"] for r in rows("SELECT id FROM posts WHERE active=1") if r["id"] not in ex]
    if not ids:
        return None
    return one("SELECT * FROM posts WHERE id=?", (random.choice(ids),))


def queue_ack(uid, saved):
    with ack_lock:
        a = acks.setdefault(uid, [0, 0, 0.0])
        a[0 if saved else 1] += 1
        a[2] = time.time()


def flush_acks():
    """One confirmation per upload burst, so sending 200 posts doesn't trigger 200 replies."""
    ready = []
    with ack_lock:
        for uid, a in list(acks.items()):
            if time.time() - a[2] >= ACK_QUIET:
                ready.append((uid, a[0], a[1]))
                del acks[uid]
    for uid, saved, dupes in ready:
        text = f"✅ Saved <b>{saved}</b> new post(s)."
        if dupes:
            text += f" Skipped {dupes} duplicate(s)."
        text += f"\n📚 Library now has <b>{lib_count()}</b> posts."
        try:
            send_text(uid, text, kb([btn("🏠 Menu", "home")]))
        except (TgError, TgNetworkError):
            pass


# ------------------------------------------------------------------ planning
def make_times(now, n):
    """n random batch start times for the rest of today inside the active window,
    never closer together than min_gap minutes."""
    now_dt = datetime.fromtimestamp(now, TZ)
    midnight = now_dt.replace(hour=0, minute=0, second=0, microsecond=0)
    w_start = midnight + timedelta(hours=get_setting("start_hour"))
    w_end = midnight + timedelta(hours=get_setting("end_hour"))
    start = max(w_start, now_dt + timedelta(minutes=1))
    span = (w_end - start).total_seconds()
    gap = get_setting("min_gap") * 60
    if n <= 0 or span <= 0:
        return []
    n = min(n, int(span // gap) + 1)              # fewer batches if little of the day is left
    spare = span - (n - 1) * gap
    points = sorted(random.uniform(0, spare) for _ in range(n))
    return [int(start.timestamp() + points[i] + i * gap) for i in range(n)]


def plan_chat(chat_id, now):
    """(Re)build today's remaining automatic batches for one chat."""
    c = one("SELECT * FROM chats WHERE chat_id=?", (chat_id,))
    if not c or c["status"] != "active" or c["role"] != "target":
        return
    today = datetime.fromtimestamp(now, TZ).date().isoformat()
    exe("DELETE FROM schedule WHERE chat_id=? AND source='auto' AND status='pending' "
        "AND attempts=0 AND sent=0", (chat_id,))
    done = count("SELECT COUNT(*) FROM schedule WHERE chat_id=? AND source='auto' AND local_date=? "
                 "AND status='done'", (chat_id, today))
    unfinished = count("SELECT COUNT(*) FROM schedule WHERE chat_id=? AND source='auto' AND status='pending'",
                       (chat_id,))
    for ts in make_times(now, max(0, c["batches"] - done - unfinished)):
        exe("INSERT INTO schedule(chat_id,local_date,planned_at,run_at,size) VALUES(?,?,?,?,?)",
            (chat_id, today, ts, ts, c["batch_size"]))
    exe("UPDATE chats SET planned_date=? WHERE chat_id=?", (today, chat_id))


def replan_all(now):
    for c in rows("SELECT chat_id FROM chats WHERE status='active' AND role='target'"):
        plan_chat(c["chat_id"], now)


def queue_manual(chat_rows, now, size=None):
    """Queue an immediate batch for each chat. Returns (queued titles, already-queued titles)."""
    size = size or get_setting("manual_size")
    today = datetime.fromtimestamp(now, TZ).date().isoformat()
    queued, skipped = [], []
    for c in chat_rows:
        title = c["title"] or str(c["chat_id"])
        if count("SELECT COUNT(*) FROM schedule WHERE chat_id=? AND source='manual' AND status='pending'",
                 (c["chat_id"],)):
            skipped.append(title)
            continue
        exe("INSERT INTO schedule(chat_id,local_date,planned_at,run_at,size,source) VALUES(?,?,?,?,?,'manual')",
            (c["chat_id"], today, now, now, size))
        queued.append(title)
    return queued, skipped


# ------------------------------------------------------------------ sending with retries
def classify(e):
    """Decide what a Telegram error means: wait / transient / post / chat / migrate / fatal."""
    d = e.description.lower()
    if e.params.get("migrate_to_chat_id"):
        return "migrate", e.params["migrate_to_chat_id"]
    if e.code == 429:
        return "wait", int(e.params.get("retry_after", 5)) + 1
    if e.code == 401:
        return "fatal", e.description
    if e.code >= 500:
        return "transient", None
    post_markers = ("wrong file identifier", "wrong remote file", "failed to get http url",
                    "wrong type of the web page", "photo_invalid", "caption is too long",
                    "message is too long", "can't parse entities", "file reference", "document_invalid")
    if e.code == 400 and any(k in d for k in post_markers):
        return "post", e.description
    chat_markers = ("kicked", "not a member", "chat not found", "no rights", "not enough rights",
                    "administrator rights", "write_forbidden", "chat_admin_required", "forbidden",
                    "can't send messages", "channel_private", "deactivated")
    if e.code in (400, 403) and (e.code == 403 or any(k in d for k in chat_markers)):
        return "chat", e.description
    return "transient", None


def chat_title(chat_id):
    c = one("SELECT title FROM chats WHERE chat_id=?", (chat_id,))
    return (c["title"] if c and c["title"] else str(chat_id))


def pause_chat(chat_id, reason):
    exe("UPDATE chats SET status='paused', pause_reason=? WHERE chat_id=?", (reason[:200], chat_id))
    exe("DELETE FROM schedule WHERE chat_id=? AND status='pending'", (chat_id,))
    notify(f"⚠️ <b>Paused posting in {esc(chat_title(chat_id))}</b>\nReason: {esc(reason)}\n\n"
           "Retrying wouldn't help here. Fix it (in a channel the bot must be an admin with "
           "'Post messages'), then open Menu → My chats → Resume.", kb([btn("💬 My chats", "chats")]))


def migrate_chat(old_id, new_id):
    """A group was upgraded to a supergroup: follow it to its new id."""
    if one("SELECT 1 FROM chats WHERE chat_id=?", (new_id,)):
        return
    exe("UPDATE chats SET chat_id=? WHERE chat_id=?", (new_id, old_id))
    exe("UPDATE schedule SET chat_id=? WHERE chat_id=?", (new_id, old_id))
    exe("UPDATE used SET chat_id=? WHERE chat_id=?", (new_id, old_id))
    log(f"Chat {old_id} migrated to {new_id}")


def fatal(msg):
    log("FATAL:", msg)
    os._exit(1)


def retry_later(job, now, err, delay=None):
    """Keep the batch (and how far it got) and try again later."""
    t = max(now, int(time.time()))
    attempts = job["attempts"] + 1
    if t - job["planned_at"] > GIVE_UP_SECONDS:
        exe("UPDATE schedule SET status='failed', attempts=?, last_error=? WHERE id=?",
            (attempts, err[:200], job["id"]))
        done = one("SELECT sent, size FROM schedule WHERE id=?", (job["id"],))
        notify(f"❌ Gave up on a batch in <b>{esc(chat_title(job['chat_id']))}</b> after {attempts} tries over "
               f"{GIVE_UP_SECONDS // 3600}h ({done['sent']} of {done['size']} posts were sent).\n"
               f"Last error: {esc(err)}")
        return
    delay = delay or BACKOFF[min(attempts - 1, len(BACKOFF) - 1)]
    exe("UPDATE schedule SET attempts=?, last_error=?, run_at=? WHERE id=?",
        (attempts, err[:200], t + delay, job["id"]))
    log(f"Send failed for chat {job['chat_id']} ({err}). Retry #{attempts} in {delay}s")


def run_job(job, now):
    """Send one batch: up to job['size'] random posts, one after another."""
    chat_id = job["chat_id"]
    if job["source"] == "auto" and job["attempts"] == 0 and job["sent"] == 0 \
            and now - job["planned_at"] > MAX_LATE_SECONDS:
        exe("UPDATE schedule SET status='skipped', last_error='too late (bot was off?)' WHERE id=?",
            (job["id"],))
        return
    library = lib_count()
    if library == 0:
        exe("UPDATE schedule SET status='skipped', last_error='library empty' WHERE id=?", (job["id"],))
        notify_throttled("empty", 6 * 3600, "📭 The library is empty, so nothing could be posted. "
                                            "Send me some posts!")
        return
    target = min(job["size"], library)   # never repeat a post inside one batch
    sent = job["sent"]
    batch_ids = set()
    rejected = 0
    while sent < target:
        post = pick_post(chat_id, exclude=batch_ids)
        if post is None:
            break
        try:
            send_post(chat_id, post)
        except TgNetworkError:
            return retry_later(job, now, "network error")
        except TgError as e:
            kind, info = classify(e)
            if kind == "post":
                exe("UPDATE posts SET active=0 WHERE id=?", (post["id"],))
                notify(f"⚠️ Post #{post['id']} was rejected by Telegram ({esc(e.description)}). "
                       "I disabled it and used another one. You can delete broken posts in Menu → Library.")
                rejected += 1
                if rejected >= 5:
                    return retry_later(job, now, "several posts in a row were rejected")
                continue
            if kind == "migrate":
                return migrate_chat(chat_id, info)
            if kind == "chat":
                return pause_chat(chat_id, e.description or "Telegram refused to send")
            if kind == "fatal":
                fatal("Telegram rejected the bot token. Check BOT_TOKEN.")
            if kind == "wait":
                return retry_later(job, now, e.description, delay=info)
            return retry_later(job, now, e.description or str(e.code))
        sent += 1
        rejected = 0
        batch_ids.add(post["id"])
        exe("UPDATE schedule SET sent=? WHERE id=?", (sent, job["id"]))      # progress survives a crash
        exe("INSERT OR IGNORE INTO used(chat_id,post_id) VALUES(?,?)", (chat_id, post["id"]))
        if sent < target:
            time.sleep(get_setting("post_gap"))
    if sent == 0:
        exe("UPDATE schedule SET status='skipped', last_error='nothing to send' WHERE id=?", (job["id"],))
        return
    exe("UPDATE schedule SET status='done', done_at=?, last_error=NULL WHERE id=?",
        (max(now, int(time.time())), job["id"]))
    log(f"Batch of {sent} posts sent to {chat_title(chat_id)} ({job['source']})")
    if job["source"] == "manual":
        text = f"✅ Sent <b>{sent}</b> post(s) to <b>{esc(chat_title(chat_id))}</b>."
        if sent < job["size"]:
            text += f"\n(The library only has {library} posts, so the batch was shortened.)"
        notify(text)


def scheduler_tick(now=None):
    now = int(now if now is not None else time.time())
    flush_acks()
    today = datetime.fromtimestamp(now, TZ).date().isoformat()
    for c in rows("SELECT chat_id FROM chats WHERE status='active' AND role='target' "
                  "AND (planned_date IS NULL OR planned_date != ?)", (today,)):
        plan_chat(c["chat_id"], now)
    paused = get_setting("paused")
    # "Pause all" stops the automatic batches; a batch you start by hand still goes out.
    due = rows("SELECT s.* FROM schedule s JOIN chats c ON c.chat_id=s.chat_id "
               "WHERE s.status='pending' AND s.run_at<=? AND c.status='active' AND c.role='target' "
               "AND (s.source='manual' OR ?=0) ORDER BY s.run_at LIMIT 10", (now, paused))
    for job in due:
        run_job(job, now)
        time.sleep(SEND_SPACING)


def scheduler_loop():
    while True:
        try:
            scheduler_tick()
        except Exception as e:   # never let the scheduler thread die
            log(f"Scheduler error: {type(e).__name__}: {e}")
        time.sleep(3)


# ------------------------------------------------------------------ menu views
def icon(c):
    return "📢" if c["type"] == "channel" else "👥"


def state_icon(c):
    if c["status"] == "removed":
        return "❌"
    if c["status"] == "paused":
        return "⏸"
    return "📥" if c["role"] == "source" else "✅"


def hhmm(ts):
    return datetime.fromtimestamp(ts, TZ).strftime("%H:%M")


def view_home():
    n = lib_count()
    active = count("SELECT COUNT(*) FROM chats WHERE status='active' AND role='target'")
    paused = get_setting("paused")
    text = ("<b>🤖 Auto-Poster</b>\n\n"
            f"📚 Library: <b>{n}</b> posts\n"
            f"💬 Chats being posted to: <b>{active}</b>\n"
            f"⏯ Automatic batches: <b>{'PAUSED' if paused else 'running'}</b>\n\n"
            "Type /post, then send or forward posts to me (photo with caption, video, GIF, file or text) "
            "and I'll add them to the library. Nothing is saved unless you typed /post first. Add me to your channel or group and I post in batches by myself, "
            "or tap 🚀 to send a batch right now.")
    return text, kb(
        [btn(f"⚡ Send {ALL_SIZE} to ALL chats now", "sendall")],
        [btn("🎯 Choose chats & send now", "send")],
        [btn("➕ Add posts (/post)", "saveon")],
        [btn(f"📚 Library ({n})", "lib"), btn("💬 My chats", "chats")],
        [btn("📊 Status", "status"), btn("⚙️ Settings", "set")],
        [btn("▶️ Resume all" if paused else "⏸ Pause all", "pause"), btn("❓ Help", "help")])


def view_help():
    text = ("<b>❓ How it works</b>\n\n"
            "1️⃣ <b>Fill the library:</b> type /post, then send or forward posts to me. Many at once is fine. "
            "Type /done when finished. Nothing is saved without /post. "
            "Or reply to a single message with /post to save just that one.\n"
            "2️⃣ <b>Add me to a chat:</b> channel → add me as admin with <i>Post messages</i>; "
            "group → add me as a member (you must be an admin of that group).\n"
            "3️⃣ <b>Automatic batches:</b> by default 10 posts in one go, 3 times a day, at random times "
            "in your active hours. Every post is random; none repeats in a chat until all were used, and "
            "never twice in one batch.\n"
            "4️⃣ <b>🚀 Send batch now:</b> choose which chats get a batch immediately.\n"
            "5️⃣ <b>If sending fails</b> I retry automatically and continue the batch where it stopped. "
            "If retrying can't help (I was removed, no permission) I pause that chat and message you.\n"
            "6️⃣ <b>Manage everything</b> from 💬 My chats and ⚙️ Settings.\n\n"
            "Only you can use the menu. Anyone can add me to their group or channel and I start posting "
            "there (you can switch this off in ⚙️ Settings → Anyone can add me).")
    return text, kb([btn("⬅ Back", "home")])


def view_status():
    now = int(time.time())
    today = datetime.fromtimestamp(now, TZ).date().isoformat()
    posts_sent = count("SELECT COALESCE(SUM(sent),0) FROM schedule WHERE local_date=?", (today,))
    batches_done = count("SELECT COUNT(*) FROM schedule WHERE local_date=? AND status='done'", (today,))
    waiting = count("SELECT COUNT(*) FROM schedule WHERE status='pending' AND source='auto' AND run_at>?", (now,))
    manual = count("SELECT COUNT(*) FROM schedule WHERE status='pending' AND source='manual'")
    retrying = count("SELECT COUNT(*) FROM schedule WHERE status='pending' AND attempts>0")
    failed = count("SELECT COUNT(*) FROM schedule WHERE local_date=? AND status='failed'", (today,))
    nxt = one("SELECT run_at FROM schedule WHERE status='pending' AND source='auto' ORDER BY run_at LIMIT 1")
    text = ("<b>📊 Status</b>\n\n"
            f"✅ Posts sent today: <b>{posts_sent}</b> in <b>{batches_done}</b> batch(es)\n"
            f"⏳ Automatic batches still to come today: <b>{waiting}</b>\n"
            f"🚀 Manual batches queued or running: <b>{manual}</b>\n"
            f"🔁 Retrying right now: <b>{retrying}</b>\n"
            f"❌ Gave up today: <b>{failed}</b>\n"
            f"⏭ Next automatic batch: <b>{hhmm(nxt['run_at']) if nxt else '-'}</b>\n"
            f"📚 Library: <b>{lib_count()}</b> posts")
    return text, kb([btn("🔄 Refresh", "status"), btn("⬅ Back", "home")])


def view_lib():
    by = rows("SELECT kind, COUNT(*) AS n FROM posts WHERE active=1 GROUP BY kind")
    broken = count("SELECT COUNT(*) FROM posts WHERE active=0")
    kinds = ", ".join(f"{r['n']} {r['kind']}" for r in by) or "empty"
    text = f"<b>📚 Library</b>\n\n{lib_count()} usable posts ({kinds})"
    if broken:
        text += f"\n⚠️ {broken} broken post(s) are disabled."
    rows_ = [[btn("➕ How to add posts", "libhow"), btn("🎲 Preview random", "libprev")]]
    if broken:
        rows_.append([btn(f"🧹 Delete {broken} broken", "libclean")])
    rows_.append([btn("🗑 Delete ALL posts", "libdelall")])
    rows_.append([btn("⬅ Back", "home")])
    return text, kb(*rows_)


def view_lib_how():
    text = ("<b>➕ Adding posts</b>\n\nType <b>/post</b> (or tap ➕ Add posts), then send them to this chat. "
            "Type <b>/done</b> when finished. Messages sent without /post are NOT saved.\n"
            "Tip: reply to any message with /post to save only that one.\n\n"
            "• a photo with a caption\n• a video, GIF or file with a caption\n• plain text\n\n"
            "You can send or forward hundreds in one go; I confirm once when you stop. "
            "Duplicates are skipped. Albums are saved as separate posts.\n\n"
            "Only use content you have the right to repost.")
    return text, kb([btn("⬅ Back", "lib")])


def view_chats():
    cs = rows("SELECT * FROM chats WHERE status != 'removed' ORDER BY added_at")
    if not cs:
        text = ("<b>💬 My chats</b>\n\nNo chats yet. Add me to your channel (as admin with "
                "<i>Post messages</i>) or to a group you admin, and it will appear here.")
        button_rows = []
    else:
        text = "<b>💬 My chats</b>\n\nTap a chat to manage it. (3×10 = 3 batches a day of 10 posts)"
        button_rows = []
        for c in cs:
            extra = f"{c['batches']}×{c['batch_size']}" if c["role"] == "target" else "source"
            label = f"{state_icon(c)} {icon(c)} {(c['title'] or c['chat_id'])[:26]} · {extra}"
            button_rows.append([btn(label, f"chat:{c['chat_id']}")])
    button_rows.append([btn("⬅ Back", "home")])
    return text, kb(*button_rows)


def view_chat(chat_id):
    c = one("SELECT * FROM chats WHERE chat_id=?", (chat_id,))
    if not c:
        return view_chats()
    now = int(time.time())
    today = datetime.fromtimestamp(now, TZ).date().isoformat()
    done = count("SELECT COUNT(*) FROM schedule WHERE chat_id=? AND source='auto' AND local_date=? "
                 "AND status='done'", (chat_id, today))
    posts_sent = count("SELECT COALESCE(SUM(sent),0) FROM schedule WHERE chat_id=? AND local_date=?",
                       (chat_id, today))
    pend = rows("SELECT run_at FROM schedule WHERE chat_id=? AND source='auto' AND status='pending' "
                "ORDER BY run_at LIMIT 6", (chat_id,))
    if c["status"] == "paused":
        state = f"⏸ Paused ({esc(c['pause_reason'])})"
    elif c["role"] == "source":
        state = "📥 Source: new posts in this channel are saved to the library"
    else:
        state = "✅ Posting"
    lines = [f"<b>{icon(c)} {esc(c['title'])}</b>", f"Status: {state}"]
    if c["role"] == "target":
        lines.append(f"Automatic: <b>{c['batches']}</b> batches a day × <b>{c['batch_size']}</b> posts")
        lines.append(f"Today: {done} batch(es) done, {posts_sent} posts sent")
        lines.append("Next batches: " + (", ".join(hhmm(p["run_at"]) for p in pend) if pend else "none left today"))
        lines.append("\nFirst button row = batches per day, second row = posts per batch.")
    button_rows = []
    if c["status"] == "paused":
        button_rows.append([btn("▶️ Resume", f"cresume:{chat_id}")])
    elif c["role"] == "target":
        button_rows.append([btn("⏸ Pause", f"cpause:{chat_id}")])
    if c["role"] == "target":
        button_rows.append([btn(("✔ " if c["batches"] == n else "") + f"{n}×/day", f"cbat:{chat_id}:{n}")
                            for n in (1, 2, 3, 4)])
        button_rows.append([btn(("✔ " if c["batch_size"] == n else "") + f"{n} posts", f"csize:{chat_id}:{n}")
                            for n in (5, 10, 15, 20)])
        button_rows.append([btn("🚀 Send a batch now", f"cnow:{chat_id}")])
    if c["type"] == "channel":
        button_rows.append([btn("📥 Make it a source" if c["role"] == "target" else "📤 Make it a target",
                                f"csrc:{chat_id}")])
    button_rows.append([btn("🚪 Remove bot from chat", f"cleave:{chat_id}")])
    button_rows.append([btn("⬅ Back", "chats")])
    return "\n".join(lines), kb(*button_rows)


def send_targets():
    return rows("SELECT * FROM chats WHERE status='active' AND role='target' ORDER BY added_at")


def view_send():
    cs = send_targets()
    size = get_setting("manual_size")
    selected = [c for c in cs if c["sel"]]
    text = ("<b>🚀 Send a batch now</b>\n\n"
            "Tap chats to select or unselect them. Every selected chat gets the chosen number of random "
            f"posts, one after another (about {get_setting('post_gap')} s apart).\n")
    if not cs:
        text += "\nNo chats yet. Add me to a channel or group first."
    if lib_count() == 0:
        text += "\n📭 The library is empty. Send me some posts first."
    button_rows = [[btn(("✅ " if c["sel"] else "⬜ ") + f"{icon(c)} {(c['title'] or c['chat_id'])[:30]}",
                        f"sel:{c['chat_id']}")] for c in cs]
    if cs:
        button_rows.append([btn("☑️ Select all", "selall"), btn("⬜ Select none", "selnone")])
        button_rows.append([btn(("✔ " if size == n else "") + f"{n} posts", f"msz:{n}") for n in (5, 10, 15, 20)])
        if selected and lib_count():
            button_rows.append([btn(f"🚀 Send {size} posts to {len(selected)} chat(s)", "sendgo")])
    button_rows.append([btn("⬅ Back", "home")])
    return text, kb(*button_rows)


ALL_SIZE = 10   # posts sent by the "Send 10 to ALL chats" button


def view_sendall_confirm():
    cs = send_targets()
    names = "\n".join(f"• {esc(c['title'])}" for c in cs) or "(no chats)"
    text = (f"<b>⚡ Send {ALL_SIZE} posts to ALL chats now?</b>\n\n"
            f"Every active chat below will receive {ALL_SIZE} random posts:\n{names}\n\n"
            "Posts go out publicly right away.")
    if not cs or lib_count() == 0:
        text = "Nothing to send: " + ("no active chats yet." if not cs else "the library is empty.")
        return text, kb([btn("⬅ Back", "home")])
    return text, kb([btn(f"✅ Yes, send {ALL_SIZE} to all", "sendall:yes"), btn("Cancel", "home")])


def view_send_confirm():
    selected = [c for c in send_targets() if c["sel"]]
    size = get_setting("manual_size")
    names = "\n".join(f"• {esc(c['title'])}" for c in selected) or "(none)"
    text = (f"<b>Send {size} posts now?</b>\n\nThese chats will each receive {size} random posts:\n{names}\n\n"
            "Posts go out publicly right away.")
    return text, kb([btn("✅ Yes, send now", "sendgo:yes"), btn("Cancel", "send")])


def view_settings():
    text = ("<b>⚙️ Settings</b>\n\n"
            f"🕗 Active hours for automatic batches: <b>{get_setting('start_hour'):02d}:00 – "
            f"{get_setting('end_hour'):02d}:00</b> ({TZ.key})\n"
            f"↔️ Minimum gap between automatic batches: <b>{get_setting('min_gap')} min</b>\n"
            f"⏱ Delay between posts inside a batch: <b>{get_setting('post_gap')} s</b>\n"
            f"🆕 New chats start with: <b>{get_setting('batches')}</b> batches a day × "
            f"<b>{get_setting('batch_size')}</b> posts\n\n"
            "Batches start at random times inside the active hours. Changing hours or the gap re-plans "
            "today's remaining batches. A longer delay between posts is gentler on Telegram's rate limits.")
    nb, ns = get_setting("batches"), get_setting("batch_size")
    return text, kb(
        [btn("Start −1h", "setv:start_hour:-1"), btn("Start +1h", "setv:start_hour:1")],
        [btn("End −1h", "setv:end_hour:-1"), btn("End +1h", "setv:end_hour:1")],
        [btn("Gap −30 min", "setv:min_gap:-30"), btn("Gap +30 min", "setv:min_gap:30")],
        [btn("Post delay −1s", "setv:post_gap:-1"), btn("Post delay +1s", "setv:post_gap:1")],
        [btn("🌐 Anyone can add me: " + ("ON" if get_setting("open_mode") else "OFF"), "setopen")],
        [btn(("✔ " if nb == n else "") + f"{n}×/day", f"setb:{n}") for n in (1, 2, 3, 4)],
        [btn(("✔ " if ns == n else "") + f"{n} posts", f"sets:{n}") for n in (5, 10, 15, 20)],
        [btn("⬅ Back", "home")])


# ------------------------------------------------------------------ menu actions
def clamp_setting(key, delta):
    s, e = get_setting("start_hour"), get_setting("end_hour")
    if key == "start_hour":
        set_setting(key, max(0, min(e - 1, s + delta)))
    elif key == "end_hour":
        set_setting(key, max(s + 1, min(24, e + delta)))
    elif key == "min_gap":
        set_setting(key, max(30, min(720, get_setting(key) + delta)))
    elif key == "post_gap":
        set_setting(key, max(1, min(30, get_setting(key) + delta)))


def manual_result(queued, skipped, now, size=None):
    size = size or get_setting("manual_size")
    minutes = max(1, round(len(queued) * size * get_setting("post_gap") / 60))
    if queued:
        text = (f"🚀 <b>Queued {size} posts for {len(queued)} chat(s):</b>\n" +
                "\n".join(f"• {esc(t)}" for t in queued) +
                f"\n\nThis takes about {minutes} min. I'll message you when each chat is done.")
    else:
        text = "Nothing was queued."
    if skipped:
        text += "\n\n⏳ Already queued or running, so skipped:\n" + "\n".join(f"• {esc(t)}" for t in skipped)
    return text, kb([btn("📊 Status", "status"), btn("🏠 Menu", "home")])


def route(data, chat_id, mid):
    """Handle a menu button. Returns text for a small popup, or None."""
    parts = data.split(":")
    cmd = parts[0]
    now = int(time.time())
    if cmd == "home":
        show(chat_id, mid, *view_home())
    elif cmd == "homenew":
        send_text(chat_id, *view_home())
    elif cmd == "saveon":
        set_save_mode(chat_id, True)
        send_text(chat_id, "📥 <b>Adding posts is ON.</b>\nSend or forward your posts now. "
                           "Tap the button or type /done when you finish.",
                  kb([btn("✅ Done adding", "saveoff")]))
        return "Adding posts ON"
    elif cmd == "saveoff":
        set_save_mode(chat_id, False)
        show(chat_id, mid, "✅ Adding posts is OFF. Messages you send are no longer saved.",
             kb([btn("🏠 Menu", "home")]))
        return "Adding posts OFF"
    elif cmd == "help":
        show(chat_id, mid, *view_help())
    elif cmd == "status":
        show(chat_id, mid, *view_status())
    elif cmd == "pause":
        was_paused = get_setting("paused")
        set_setting("paused", 0 if was_paused else 1)
        if was_paused:
            replan_all(now)
        show(chat_id, mid, *view_home())
        return "Resumed ▶️" if was_paused else "Automatic batches paused ⏸ (manual sends still work)"
    # ---- send now
    elif cmd == "send":
        show(chat_id, mid, *view_send())
    elif cmd == "sel":
        exe("UPDATE chats SET sel=1-sel WHERE chat_id=?", (int(parts[1]),))
        show(chat_id, mid, *view_send())
    elif cmd == "selall":
        exe("UPDATE chats SET sel=1")
        show(chat_id, mid, *view_send())
    elif cmd == "selnone":
        exe("UPDATE chats SET sel=0")
        show(chat_id, mid, *view_send())
    elif cmd == "msz":
        set_setting("manual_size", int(parts[1]))
        show(chat_id, mid, *view_send())
    elif cmd == "sendall":
        if len(parts) == 1:
            show(chat_id, mid, *view_sendall_confirm())
        else:
            queued, skipped = queue_manual(send_targets(), now, size=ALL_SIZE)
            show(chat_id, mid, *manual_result(queued, skipped, now, size=ALL_SIZE))
            return f"Queued for {len(queued)} chat(s) ⚡"
    elif cmd == "sendgo":
        if len(parts) == 1:
            show(chat_id, mid, *view_send_confirm())
        else:
            queued, skipped = queue_manual([c for c in send_targets() if c["sel"]], now)
            show(chat_id, mid, *manual_result(queued, skipped, now))
            return f"Queued for {len(queued)} chat(s) 🚀"
    # ---- library
    elif cmd == "lib":
        show(chat_id, mid, *view_lib())
    elif cmd == "libhow":
        show(chat_id, mid, *view_lib_how())
    elif cmd == "libprev":
        post = pick_post(chat_id)   # uses the owner's own chat id, so it never touches a chat's history
        if post is None:
            return "The library is empty."
        send_post(chat_id, post, markup=kb(
            [btn("🗑 Delete this post", f"libdel:{post['id']}"), btn("🎲 Another", "libprev")],
            [btn("🏠 Menu", "homenew")]))
    elif cmd == "libdel":
        exe("DELETE FROM posts WHERE id=?", (int(parts[1]),))
        try:
            api("editMessageReplyMarkup", {"chat_id": chat_id, "message_id": mid, "reply_markup": kb(
                [btn("🎲 Another", "libprev"), btn("🏠 Menu", "homenew")])})
        except TgError:
            pass
        return "Deleted 🗑"
    elif cmd == "libclean":
        exe("DELETE FROM posts WHERE active=0")
        show(chat_id, mid, *view_lib())
        return "Broken posts deleted."
    elif cmd == "libdelall":
        if len(parts) == 1:
            show(chat_id, mid, f"⚠️ Delete all <b>{count('SELECT COUNT(*) FROM posts')}</b> posts from the "
                               "library? This cannot be undone.",
                 kb([btn("Yes, delete all", "libdelall:yes"), btn("Cancel", "lib")]))
        else:
            exe("DELETE FROM posts")
            exe("DELETE FROM used")
            show(chat_id, mid, *view_lib())
            return "Library cleared."
    # ---- chats
    elif cmd == "chats":
        show(chat_id, mid, *view_chats())
    elif cmd == "chat":
        show(chat_id, mid, *view_chat(int(parts[1])))
    elif cmd == "cpause":
        cid = int(parts[1])
        exe("UPDATE chats SET status='paused', pause_reason='Paused by you' WHERE chat_id=?", (cid,))
        exe("DELETE FROM schedule WHERE chat_id=? AND status='pending'", (cid,))
        show(chat_id, mid, *view_chat(cid))
        return "Paused ⏸"
    elif cmd == "cresume":
        cid = int(parts[1])
        exe("UPDATE chats SET status='active', pause_reason=NULL, planned_date=NULL WHERE chat_id=?", (cid,))
        plan_chat(cid, now)
        show(chat_id, mid, *view_chat(cid))
        return "Resumed ▶️"
    elif cmd in ("cbat", "csize"):
        cid, n = int(parts[1]), int(parts[2])
        exe(f"UPDATE chats SET {'batches' if cmd == 'cbat' else 'batch_size'}=? WHERE chat_id=?", (n, cid))
        plan_chat(cid, now)
        show(chat_id, mid, *view_chat(cid))
        return f"{n} batches a day" if cmd == "cbat" else f"{n} posts per batch"
    elif cmd == "cnow":
        cid = int(parts[1])
        if len(parts) == 2:
            size = get_setting("manual_size")
            show(chat_id, mid, f"<b>Send {size} posts now to {esc(chat_title(cid))}?</b>\n\n"
                               "They go out publicly right away. (Change the number under 🚀 Send batch now.)",
                 kb([btn("✅ Yes, send now", f"cnow:{cid}:yes"), btn("Cancel", f"chat:{cid}")]))
        else:
            c = one("SELECT * FROM chats WHERE chat_id=?", (cid,))
            queued, skipped = queue_manual([c] if c else [], now)
            show(chat_id, mid, *manual_result(queued, skipped, now))
            return "Queued 🚀" if queued else "Already queued."
    elif cmd == "csrc":
        cid = int(parts[1])
        c = one("SELECT * FROM chats WHERE chat_id=?", (cid,))
        if c and c["type"] == "channel":
            if c["role"] == "target":
                exe("UPDATE chats SET role='source' WHERE chat_id=?", (cid,))
                exe("DELETE FROM schedule WHERE chat_id=? AND status='pending'", (cid,))
            else:
                exe("UPDATE chats SET role='target', planned_date=NULL WHERE chat_id=?", (cid,))
                plan_chat(cid, now)
        show(chat_id, mid, *view_chat(cid))
    elif cmd == "cleave":
        cid = int(parts[1])
        if len(parts) == 2:
            show(chat_id, mid, f"Remove the bot from <b>{esc(chat_title(cid))}</b>? Posting there will stop.",
                 kb([btn("Yes, remove", f"cleave:{cid}:yes"), btn("Cancel", f"chat:{cid}")]))
        else:
            try:
                api("leaveChat", {"chat_id": cid})
            except (TgError, TgNetworkError):
                pass
            exe("UPDATE chats SET status='removed', pause_reason='Removed by you' WHERE chat_id=?", (cid,))
            exe("DELETE FROM schedule WHERE chat_id=? AND status='pending'", (cid,))
            show(chat_id, mid, *view_chats())
            return "Removed 🚪"
    # ---- settings
    elif cmd == "set":
        show(chat_id, mid, *view_settings())
    elif cmd == "setv":
        clamp_setting(parts[1], int(parts[2]))
        replan_all(now)
        show(chat_id, mid, *view_settings())
    elif cmd == "setopen":
        on = not get_setting("open_mode")
        set_setting("open_mode", 1 if on else 0)
        show(chat_id, mid, *view_settings())
        return "Anyone can add me: ON 🌐" if on else "Only you can add me now (chats already added keep working)"
    elif cmd in ("setb", "sets"):
        set_setting("batches" if cmd == "setb" else "batch_size", int(parts[1]))
        show(chat_id, mid, *view_settings())
        return "New chats will start with this."
    return None


# ------------------------------------------------------------------ incoming updates
def on_callback(cq):
    qid = cq["id"]
    if cq["from"]["id"] not in OWNER_IDS:
        api("answerCallbackQuery", {"callback_query_id": qid, "text": "Not allowed."})
        return
    msg = cq.get("message") or {}
    chat_id = (msg.get("chat") or {}).get("id", cq["from"]["id"])
    popup = None
    try:
        popup = route(cq.get("data", ""), chat_id, msg.get("message_id"))
    finally:
        try:
            payload = {"callback_query_id": qid}
            if popup:
                payload["text"] = popup
            api("answerCallbackQuery", payload)
        except (TgError, TgNetworkError):
            pass


def on_message(m):
    if m["chat"]["type"] != "private":
        return
    uid = m["from"]["id"]
    if uid not in OWNER_IDS:
        send_text(uid, f"🔒 This is a private bot.\nYour Telegram ID is <code>{uid}</code>.")
        return
    text = m.get("text") or ""
    if text.startswith("/"):
        cmd = text.split()[0].split("@")[0].lower()
        if cmd in ("/start", "/menu"):
            send_text(uid, *view_home())
        elif cmd == "/send":
            send_text(uid, *view_send())
        elif cmd == "/sendall":
            send_text(uid, *view_sendall_confirm())
        elif cmd == "/post":
            replied = m.get("reply_to_message")
            if replied:
                post = extract_post(replied)
                if post is None:
                    send_text(uid, "❌ I can't use that kind of message.")
                else:
                    queue_ack(uid, save_post(post))
            else:
                set_save_mode(uid, True)
                send_text(uid, "📥 <b>Adding posts is ON.</b>\nSend or forward your posts now and I'll save "
                               "them to the library. Tap the button or type /done when you finish.",
                          kb([btn("✅ Done adding", "saveoff")]))
        elif cmd in ("/done", "/stop"):
            set_save_mode(uid, False)
            send_text(uid, "✅ Adding posts is OFF. Messages you send are no longer saved.", kb([btn("🏠 Menu", "home")]))
        elif cmd == "/help":
            send_text(uid, *view_help())
        elif cmd == "/status":
            send_text(uid, *view_status())
        else:
            send_text(uid, "Unknown command. Use /menu.")
        return
    if not save_mode(uid):
        hint_throttled(uid)
        return
    post = extract_post(m)
    if post is None:
        send_text(uid, "❌ I can't use that kind of message. Send a photo, video, GIF, file or text.")
        return
    queue_ack(uid, save_post(post))


def on_channel_post(m):
    c = one("SELECT * FROM chats WHERE chat_id=?", (m["chat"]["id"],))
    if not c or c["status"] != "active" or c["role"] != "source":
        return
    post = extract_post(m)
    if post and save_post(post):
        for uid in OWNER_IDS:
            queue_ack(uid, True)


def safe_leave(chat_id):
    try:
        api("leaveChat", {"chat_id": chat_id})
    except (TgError, TgNetworkError):
        pass


def on_my_chat_member(u):
    chat, frm, new = u["chat"], u["from"], u["new_chat_member"]
    status, cid = new["status"], chat["id"]
    if chat["type"] == "private":
        return
    title = chat.get("title") or str(cid)
    now = int(time.time())
    c = one("SELECT * FROM chats WHERE chat_id=?", (cid,))

    if status in ("left", "kicked"):
        if c and c["status"] != "removed":
            exe("UPDATE chats SET status='removed', pause_reason='Bot was removed' WHERE chat_id=?", (cid,))
            exe("DELETE FROM schedule WHERE chat_id=? AND status='pending'", (cid,))
            notify(f"ℹ️ I was removed from <b>{esc(title)}</b>, so I stopped posting there.")
        return
    if status not in ("member", "administrator"):
        return

    # Who may add the bot: the owner always; anyone else only while "Anyone can add me" is ON.
    by_owner = frm["id"] in OWNER_IDS
    if not by_owner and not get_setting("open_mode"):
        safe_leave(cid)
        notify(f"🚫 {esc(frm.get('first_name', 'Someone'))} added me to <b>{esc(title)}</b>. "
               "Open mode is OFF, so I left. (Turn it on in ⚙️ Settings to let anyone add me.)")
        return
    if by_owner and chat["type"] != "channel":
        try:
            owner_status = api("getChatMember", {"chat_id": cid, "user_id": frm["id"]}).get("status")
        except (TgError, TgNetworkError):
            owner_status = None
        if owner_status not in ("creator", "administrator"):
            safe_leave(cid)
            notify(f"🚫 I left <b>{esc(title)}</b> because you are not an admin there. "
                   "I only post in chats you administer.")
            return

    if chat["type"] == "channel":
        ok = status == "administrator" and bool(new.get("can_post_messages"))
        reason = "Needs the 'Post messages' admin permission"
    else:
        ok, reason = True, ""

    if c is None:
        exe("INSERT INTO chats(chat_id,title,type,status,pause_reason,role,batches,batch_size,added_by,added_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (cid, title, chat["type"], "active" if ok else "paused", None if ok else reason,
             "target", get_setting("batches"), get_setting("batch_size"), frm["id"], now))
    else:
        exe("UPDATE chats SET title=?, type=? WHERE chat_id=?", (title, chat["type"], cid))
        if not ok:
            exe("UPDATE chats SET status='paused', pause_reason=? WHERE chat_id=?", (reason, cid))
        elif c["status"] == "removed" or (c["status"] == "paused" and (c["pause_reason"] or "").startswith("Needs")):
            exe("UPDATE chats SET status='active', pause_reason=NULL, planned_date=NULL WHERE chat_id=?", (cid,))

    c = one("SELECT * FROM chats WHERE chat_id=?", (cid,))
    if c["status"] == "active" and c["role"] == "target":
        plan_chat(cid, now)
        nxt = one("SELECT run_at FROM schedule WHERE chat_id=? AND status='pending' AND source='auto' "
                  "ORDER BY run_at LIMIT 1", (cid,))
        who = "" if by_owner else f" by {esc(frm.get('first_name', 'someone'))}" + (
            f" (@{esc(frm['username'])})" if frm.get("username") else "")
        text = (f"✅ <b>Added to {esc(title)}</b>{who}\nI'll post {c['batches']} batches a day, {c['batch_size']} posts "
                f"in one go each, at random times between {get_setting('start_hour'):02d}:00 and "
                f"{get_setting('end_hour'):02d}:00.\nFirst batch: <b>{hhmm(nxt['run_at']) if nxt else 'tomorrow'}</b>")
        if lib_count() == 0:
            text += "\n\n📭 The library is empty. Send me some posts!"
        notify(text, kb([btn("🚀 Send a batch now", f"cnow:{cid}")], [btn("⚙️ Manage this chat", f"chat:{cid}")]))
    elif c["status"] == "paused":
        notify(f"⚠️ I'm in <b>{esc(title)}</b> but can't post yet: {esc(c['pause_reason'])}.\n"
               "Fix that and I'll start automatically.", kb([btn("⚙️ Manage this chat", f"chat:{cid}")]))


def handle_update(u):
    if "callback_query" in u:
        on_callback(u["callback_query"])
    elif "my_chat_member" in u:
        on_my_chat_member(u["my_chat_member"])
    elif "channel_post" in u:
        on_channel_post(u["channel_post"])
    elif "message" in u:
        on_message(u["message"])


# ------------------------------------------------------------------ main
def poll_loop():
    offset = int(kv_get("offset") or 0)
    while True:
        try:
            updates = api("getUpdates", {"offset": offset, "timeout": 30,
                                         "allowed_updates": ["message", "callback_query",
                                                             "my_chat_member", "channel_post"]}, timeout=45)
        except TgNetworkError:
            time.sleep(5)
            continue
        except TgError as e:
            if e.code == 401:
                fatal("Telegram rejected the bot token. Check BOT_TOKEN.")
            log(f"getUpdates error: {e.description} (is another copy of the bot running?)")
            time.sleep(5)
            continue
        for u in updates:
            offset = u["update_id"] + 1
            try:
                handle_update(u)
            except Exception as e:   # one bad update must never stop the bot
                log(f"Error handling an update: {type(e).__name__}: {e}")
            kv_set("offset", offset)


def main():
    if not BOT_TOKEN:
        sys.exit("Set the BOT_TOKEN environment variable first (from @BotFather).")
    try:
        OWNER_IDS.update(int(x) for x in OWNER_IDS_RAW.replace(" ", "").split(",") if x)
    except ValueError:
        sys.exit("OWNER_IDS must be numbers separated by commas, e.g. 123456789")
    init_db()
    try:
        me = api("getMe")
        api("deleteWebhook")
    except (TgError, TgNetworkError) as e:
        sys.exit(f"Could not connect to Telegram: {e}. Check BOT_TOKEN and your internet connection.")
    log(f"Bot @{me['username']} is running.")
    if not OWNER_IDS:
        log("OWNER_IDS is empty: the bot will only tell people their Telegram ID. "
            "Message the bot, copy your ID, set OWNER_IDS and restart.")
    threading.Thread(target=scheduler_loop, daemon=True).start()
    poll_loop()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log("Stopped.")
