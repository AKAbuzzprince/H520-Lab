"""Private local append-only feed bundle archive. Never uploads data.
Development mode only until prospective protocol, permissions and warmup are approved.
Input is a separately validated local JSON bundle matching h520_feed_gate.py.
Synthetic unit tests require no provider connection or paid service.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest

from h520_feed_gate import gate, fixture

def canonical(x):
    return json.dumps(x, sort_keys=True, ensure_ascii=False, allow_nan=False,
                      separators=(",", ":")).encode("utf-8")

def sha(x):
    return hashlib.sha256(x).hexdigest()

def private_path(path):
    p = Path(path).expanduser().resolve()
    if any((parent / ".git").exists() for parent in (p.parent, *p.parent.parents)):
        raise ValueError("archive must be outside any Git working tree")
    p.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if os.name == "posix" and (p.parent.stat().st_mode & 0o077):
        raise ValueError("archive directory must be private (chmod 700)")
    if p.exists() and os.name == "posix" and (p.stat().st_mode & 0o077):
        raise ValueError("archive file must be private (chmod 600)")
    return p

def connect(path):
    p = private_path(path)
    old = os.umask(0o077)
    try:
        c = sqlite3.connect(p, timeout=15, isolation_level=None)
        c.execute("PRAGMA journal_mode=DELETE")
        c.execute("PRAGMA synchronous=FULL")
        c.execute("""CREATE TABLE IF NOT EXISTS attempts(
          seq INTEGER PRIMARY KEY, target_date TEXT NOT NULL,
          observed_at TEXT NOT NULL, raw_sha TEXT NOT NULL UNIQUE,
          previous_record_sha TEXT NOT NULL, record_sha TEXT NOT NULL UNIQUE,
          raw BLOB NOT NULL, receipt BLOB NOT NULL, accepted INTEGER NOT NULL,
          state BLOB NOT NULL)""")
        c.execute("""CREATE UNIQUE INDEX IF NOT EXISTS one_accepted_day
          ON attempts(target_date) WHERE accepted=1""")
        c.execute("""CREATE TRIGGER IF NOT EXISTS no_update BEFORE UPDATE ON attempts
          BEGIN SELECT RAISE(ABORT,'append only'); END""")
        c.execute("""CREATE TRIGGER IF NOT EXISTS no_delete BEFORE DELETE ON attempts
          BEGIN SELECT RAISE(ABORT,'append only'); END""")
        return c
    finally:
        os.umask(old)

def verify(c):
    last = "0"*64
    n = 0
    accepted = 0
    for row in c.execute("""SELECT target_date, observed_at, raw_sha,
      previous_record_sha, record_sha, raw, receipt, accepted, state
      FROM attempts ORDER BY seq"""):
        day, obs, raw_sha, prior, record, raw, receipt, ok, state = row
        if prior != last or sha(raw) != raw_sha:
            raise ValueError("archive chain or raw hash mismatch")
        if sha(canonical([day,obs,raw_sha,prior,sha(receipt),ok,sha(state)])) != record:
            raise ValueError("archive receipt/state hash mismatch")
        last = record
        n += 1
        accepted += ok
    return {"records":n,"accepted":accepted,"chain_head":last}

def append(c, raw):
    b = json.loads(raw)
    day = dt.date.fromisoformat(b["target_date"])
    # A future approved activation must be a separate commit. Do not use a
    # caller-supplied role/date to make a retrospectively captured day prospective.
    if not dt.date(2025,1,2) <= day <= dt.date(2026,9,24):
        raise ValueError("only declared development interval currently enabled")
    if b["allowed_end"] > "2026-09-24" or b["allowed_start"] < "2025-01-01":
        raise ValueError("unapproved bundle interval")
    raw_sha = sha(raw)
    c.execute("BEGIN IMMEDIATE")
    try:
        audit = verify(c)
        hit = c.execute("SELECT receipt FROM attempts WHERE raw_sha=?",(raw_sha,)).fetchone()
        if hit:
            c.execute("COMMIT")
            return {"status":"duplicate_exact","raw_sha256":raw_sha,
                    "receipt":json.loads(hit[0])}
        prior = c.execute("SELECT target_date,state FROM attempts WHERE accepted=1 ORDER BY seq DESC LIMIT 1").fetchone()
        receipt, state = gate(b)
        if prior:
            prev_day, prev_state = prior[0], json.loads(prior[1])
            if b["previous_session"] != prev_day or b["previous"] != prev_state:
                receipt["pass"] = False
                receipt["archive_hold"] = "previous accepted state mismatch or nonconsecutive session"
        else:
            receipt["seed_status"] = "caller supplied; initial identity, calendar and factor not independently verified by archive"
        if c.execute("SELECT 1 FROM attempts WHERE target_date=? AND accepted=1",(day.isoformat(),)).fetchone():
            receipt["pass"] = False
            receipt["archive_hold"] = "day already accepted; revision retained but not applied"
        ok = int(receipt["pass"])
        receipt["sample_role"] = "development"
        receipt["raw_sha256"] = raw_sha
        receipt["prospective"] = False
        rb, sb = canonical(receipt), canonical(state if ok else {})
        record = sha(canonical([day.isoformat(),b["observed_at"],raw_sha,
                                audit["chain_head"],sha(rb),ok,sha(sb)]))
        c.execute("""INSERT INTO attempts(target_date,observed_at,raw_sha,
          previous_record_sha,record_sha,raw,receipt,accepted,state)
          VALUES(?,?,?,?,?,?,?,?,?)""",
          (day.isoformat(),b["observed_at"],raw_sha,audit["chain_head"],record,raw,rb,ok,sb))
        c.execute("COMMIT")
        return {"status":"accepted" if ok else "hold","record_sha256":record,"receipt":receipt}
    except BaseException:
        c.execute("ROLLBACK")
        raise

class ArchiveTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.c = connect(Path(self.tmp.name)/"private"/"archive.sqlite")
    def tearDown(self):
        self.c.close()
        self.tmp.cleanup()
    def test_exact_duplicate(self):
        raw=canonical(fixture())
        self.assertEqual(append(self.c,raw)["status"],"accepted")
        self.assertEqual(append(self.c,raw)["status"],"duplicate_exact")
        self.assertEqual(verify(self.c)["records"],1)
    def test_revision_not_overwritten(self):
        b=fixture(); append(self.c,canonical(b))
        b["bars"][0]["amount"]="10001"
        self.assertEqual(append(self.c,canonical(b))["status"],"hold")
        self.assertEqual(verify(self.c)["accepted"],1)
        self.assertEqual(verify(self.c)["records"],2)
    def test_reject_future(self):
        b=fixture(); b["target_date"]="2026-12-10"
        with self.assertRaises(ValueError): append(self.c,canonical(b))
        self.assertEqual(verify(self.c)["records"],0)
    def test_missing_bar_archived_as_hold(self):
        b=fixture(); b["bars"].pop()
        self.assertEqual(append(self.c,canonical(b))["status"],"hold")
        self.assertEqual(verify(self.c)["accepted"],0)
    def test_no_mutation(self):
        append(self.c,canonical(fixture()))
        for sql in ("DELETE FROM attempts","UPDATE attempts SET accepted=0"):
            with self.assertRaises(sqlite3.IntegrityError): self.c.execute(sql)
        self.assertEqual(verify(self.c)["accepted"],1)
    def test_state_mismatch(self):
        b=fixture();b["target_date"]="2026-09-23";b["previous_session"]="2026-09-22"
        b["observed_at"]="2026-09-23T20:00:00+08:00"
        for r in b["bars"]: r["date"]="2026-09-23"
        for r in b["previous"].values():r["date"]="2026-09-22"
        self.assertEqual(append(self.c,canonical(b))["status"],"accepted")
        x=fixture(); x["previous"]["sh.600001"]["close"]=10.1
        self.assertEqual(append(self.c,canonical(x))["status"],"hold")
    def test_successive_sessions(self):
        b=fixture();b["target_date"]="2026-09-23";b["previous_session"]="2026-09-22"
        b["observed_at"]="2026-09-23T20:00:00+08:00"
        for r in b["bars"]:r["date"]="2026-09-23"
        for r in b["previous"].values():r["date"]="2026-09-22"
        _, state=gate(b)
        self.assertEqual(append(self.c,canonical(b))["status"],"accepted")
        x=fixture();x["previous"]=state
        self.assertEqual(append(self.c,canonical(x))["status"],"accepted")
        self.assertEqual(verify(self.c)["accepted"],2)
    def test_tampering_detected(self):
        append(self.c,canonical(fixture()))
        self.c.execute("DROP TRIGGER no_update")
        self.c.execute("UPDATE attempts SET raw=?",(b"{}",))
        with self.assertRaises(ValueError):verify(self.c)

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--self-test",action="store_true")
    p.add_argument("--archive")
    p.add_argument("--bundle")
    p.add_argument("--verify",action="store_true")
    a=p.parse_args()
    if a.self_test:
        unittest.main(argv=["archive"],verbosity=2)
    if not a.archive or bool(a.bundle)==bool(a.verify):
        p.error("provide --archive and exactly one of --bundle or --verify")
    c=connect(a.archive)
    try:
        x=verify(c) if a.verify else append(c,Path(a.bundle).read_bytes())
        print(json.dumps(x,ensure_ascii=False,sort_keys=True))
        if x.get("status")=="hold":raise SystemExit(2)
    finally:c.close()

if __name__=="__main__":main()
