import hashlib
import json
import sqlite3
import time
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS offsets(partition_id INTEGER PRIMARY KEY, last_offset INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS seen(event_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS windows(window_start INTEGER, merchant_id TEXT, count INTEGER NOT NULL,
  success_count INTEGER NOT NULL, amount_vnd INTEGER NOT NULL, PRIMARY KEY(window_start,merchant_id));
CREATE TABLE IF NOT EXISTS rejects(partition_id INTEGER, offset_id INTEGER, reason TEXT NOT NULL,
  payload TEXT NOT NULL, PRIMARY KEY(partition_id,offset_id));
CREATE TABLE IF NOT EXISTS counters(reason TEXT PRIMARY KEY, n INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS source_binding(id INTEGER PRIMARY KEY CHECK(id=1), identity TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS partition_clock(partition_id INTEGER PRIMARY KEY, max_event_time INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY, value INTEGER NOT NULL);
"""

def connect(path):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path)
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(SCHEMA)
    return db

def canonical(event):
    return json.dumps(event, sort_keys=True, separators=(",", ":"), ensure_ascii=False)

def validate(e):
    if not isinstance(e, dict): return "invalid_payload"
    for name in ("event_id", "merchant_id"):
        if not isinstance(e.get(name), str) or not e[name].strip(): return "invalid_"+name
    if type(e.get("event_time")) is not int or not 0 <= e["event_time"] <= 253402300799: return "invalid_time"
    if type(e.get("amount_vnd")) is not int or not 0 < e["amount_vnd"] <= 10**12: return "invalid_amount"
    if e.get("status") not in ("SUCCESS", "FAILED"): return "invalid_status"
    return None

class Processor:
    def __init__(self, db, window_seconds=60, allowed_lateness=120, *, source_id="file:default", expected_partitions=None, max_future_seconds=300):
        if window_seconds <= 0 or allowed_lateness < 0: raise ValueError("Invalid window configuration")
        self.db, self.window, self.lateness = db, window_seconds, allowed_lateness
        if expected_partitions is not None and expected_partitions < 1: raise ValueError("Invalid partition count")
        if max_future_seconds < 0 or not source_id: raise ValueError("Invalid source configuration")
        self.expected_partitions=expected_partitions
        self.max_future_seconds=max_future_seconds
        with db:
            if db.execute("SELECT count(*) FROM offsets").fetchone()[0] and not db.execute("SELECT 1 FROM source_binding").fetchone():
                raise ValueError("V1 state has no source identity; replay into a fresh V2 database")
            db.execute("INSERT OR IGNORE INTO source_binding VALUES(1,?)",(source_id,))
            if db.execute("SELECT identity FROM source_binding WHERE id=1").fetchone()[0]!=source_id:
                raise ValueError("State belongs to a different source; use a new database")
            for key, value in (("window_seconds",window_seconds),("allowed_lateness",allowed_lateness),("expected_partitions",expected_partitions or 0),("max_future_seconds",max_future_seconds)):
                db.execute("INSERT OR IGNORE INTO metadata VALUES (?,?)", (key,value))
                if self.get_meta(key) != value: raise ValueError("Use a fresh database to change window configuration")

    def get_meta(self, key, default=None):
        row = self.db.execute("SELECT value FROM metadata WHERE key=?",(key,)).fetchone()
        return row[0] if row else default

    def _count(self, reason):
        self.db.execute("INSERT INTO counters VALUES (?,1) ON CONFLICT(reason) DO UPDATE SET n=n+1",(reason,))

    def process(self, partition, offset, event, received_at=None):
        return self.process_batch([(partition,offset,event,received_at)])[0]

    def process_batch(self, records):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            return [self._process(*row) for row in records]

    def _process(self, partition, offset, event, received_at=None):
        if type(partition) is not int or partition < 0 or type(offset) is not int or offset < 0:
            raise ValueError("Invalid transport coordinates")
        if self.expected_partitions is not None and partition >= self.expected_partitions:
            raise ValueError("Partition not configured")
        last = self.db.execute("SELECT last_offset FROM offsets WHERE partition_id=?",(partition,)).fetchone()
        if last and offset <= last[0]: return "replay"
        reason = self._apply(event, partition, int(time.time()) if received_at is None else received_at)
        if reason not in ("accepted", "duplicate"):
            self.db.execute("INSERT INTO rejects VALUES (?,?,?,?)",(partition,offset,reason,canonical(event)))
        self._count(reason)
        self.db.execute("INSERT INTO offsets VALUES (?,?) ON CONFLICT(partition_id) DO UPDATE SET last_offset=excluded.last_offset",(partition,offset))
        return reason

    def watermark(self):
        clocks=[r[0] for r in self.db.execute("SELECT max_event_time FROM partition_clock")]
        if not clocks or (self.expected_partitions and len(clocks)<self.expected_partitions): return None
        return min(clocks)-self.lateness

    def _apply(self,event,partition,received_at):
        error = validate(event)
        if error: return error
        if event["event_time"] > received_at + self.max_future_seconds: return "future_event"
        fp=hashlib.sha256(canonical(event).encode()).hexdigest()
        previous=self.db.execute("SELECT fingerprint FROM seen WHERE event_id=?",(event["event_id"],)).fetchone()
        if previous: return "duplicate" if previous[0]==fp else "conflict"
        ts=event["event_time"]
        watermark=self.watermark()
        window_start=ts//self.window*self.window
        if watermark is not None and window_start+self.window <= watermark: return "late"
        self.db.execute("INSERT INTO seen VALUES (?,?)",(event["event_id"],fp))
        self.db.execute("INSERT INTO partition_clock VALUES (?,?) ON CONFLICT(partition_id) DO UPDATE SET max_event_time=MAX(max_event_time,excluded.max_event_time)",(partition,ts))
        success=int(event["status"]=="SUCCESS")
        self.db.execute("""INSERT INTO windows VALUES (?,?,1,?,?) ON CONFLICT(window_start,merchant_id)
            DO UPDATE SET count=count+1,success_count=success_count+excluded.success_count,
            amount_vnd=amount_vnd+excluded.amount_vnd""",(window_start,event["merchant_id"],success,event["amount_vnd"]*success))
        return "accepted"

    def report(self):
        watermark=self.watermark()
        windows=[]
        for start,merchant,count,success,amount in self.db.execute("SELECT * FROM windows ORDER BY window_start,merchant_id"):
            windows.append(dict(window_start=start,merchant_id=merchant,count=count,success_count=success,
                amount_vnd=amount,closed=watermark is not None and start+self.window<=watermark))
        return {"watermark":watermark,"counters":dict(self.db.execute("SELECT * FROM counters ORDER BY reason")),
                "offsets":dict(self.db.execute("SELECT * FROM offsets ORDER BY partition_id")),"windows":windows}
