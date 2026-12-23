"""The sessions that sent a model request since a moment, read from the usage records.

Broca writes a usage record as each model attempt ends, also while the run goes on, and numbers the
records in the order it writes them. Reading them back from the newest finds the active sessions in
well under a second. The files of the session store hold the same answer only for someone who looks
at every session ever stored, which takes over a minute on a store in daily use.
"""
import json
import sqlite3

CHUNK = 2000
# What the runner calls the project of a session that has none.
UNSCOPED = "broca-unscoped-v1"


def session_address(project, harness, session):
    """The 16 hex digits that name a session's folders, hashed (FNV-1a, 64 bits) from its three names."""
    value = 0xCBF29CE484222325
    for byte in "\x1f".join((project, harness, session)).encode():
        value = (value ^ byte) * 0x100000001B3 % 2**64
    return f"{value:016x}"


def recent_sessions(state_root, after_ms):
    """Each session with a request sent since `after_ms`, by address: its (project root, harness,
    session) and the number of its newest such record, which changes when it sends another.

    Raises `sqlite3.Error` when the records can't be read, and `ValueError` when one names no
    session. The database is never created or changed."""
    sessions = {}
    # mode=ro refuses a missing database instead of creating it.
    db = sqlite3.connect((state_root / "run-index.db").resolve().as_uri() + "?mode=ro", timeout=1, uri=True)
    try:
        top = db.execute("SELECT MAX(export_seq) FROM export_facts").fetchone()[0] or 0
        while top > 0:
            recent = False
            for number, segment in db.execute(
                    "SELECT export_seq, segment_json FROM export_facts "
                    "WHERE export_seq > ? AND export_seq <= ? ORDER BY export_seq DESC", (top - CHUNK, top)):
                fact = json.loads(segment)
                sent = fact.get("sent_at_ms")
                if fact.get("kind") != "model_attempt" or not isinstance(sent, int) or sent < after_ms:
                    continue
                recent = True
                bind = fact.get("session") or {}
                names = (bind.get("project_root") or UNSCOPED, bind.get("harness"), bind.get("session"))
                if not all(isinstance(name, str) for name in names):
                    raise ValueError("a usage record names no session")
                sessions.setdefault(session_address(*names), (names, number))
            # A restart records the attempts it cut after newer ones, so a single older record
            # doesn't end the search; a whole chunk without a recent one does.
            if not recent:
                break
            top -= CHUNK
    finally:
        db.close()
    return sessions
