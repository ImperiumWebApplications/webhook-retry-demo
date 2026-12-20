"""Local portfolio demonstration: signed intake and a leased SQLite work queue.

Python 3 standard library only. This is not a cloud deployment or a production
service. See README.md for the explicit operational boundaries.
"""
import hashlib
import hmac
import json
import sqlite3


def sign(secret, timestamp, body):
    return hmac.new(secret, str(timestamp).encode() + b"." + body, hashlib.sha256).hexdigest()


class Workflow:
    def __init__(self, filename):
        self.db = sqlite3.connect(filename, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("""CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY, payload TEXT NOT NULL, digest TEXT NOT NULL,
            status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
            due REAL NOT NULL, lease_until REAL, lease_token TEXT, last_error TEXT
        )""")

    def close(self):
        self.db.close()

    def accept(self, body, timestamp, signature, secret, now):
        if len(body) > 65536:
            raise ValueError("payload too large")
        if abs(now - timestamp) > 300:
            raise ValueError("signature timestamp outside window")
        if not hmac.compare_digest(sign(secret, timestamp, body), signature):
            raise ValueError("invalid signature")
        event = json.loads(body)
        if not isinstance(event, dict) or set(event) != {"id", "type", "data"}:
            raise ValueError("invalid event schema")
        if not isinstance(event["id"], str) or not 1 <= len(event["id"]) <= 128:
            raise ValueError("invalid event id")
        if event["type"] != "order.created" or not isinstance(event["data"], dict):
            raise ValueError("unsupported event")
        canonical = json.dumps(event, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(canonical.encode()).hexdigest()
        self.db.execute("BEGIN IMMEDIATE")
        try:
            existing = self.db.execute("SELECT digest FROM jobs WHERE id=?", (event["id"],)).fetchone()
            if existing:
                if existing["digest"] != digest:
                    raise ValueError("event id reused with different content")
                result = "duplicate"
            else:
                self.db.execute("INSERT INTO jobs(id,payload,digest,status,due) VALUES (?,?,?,'queued',?)",
                                (event["id"], canonical, digest, now))
                result = "accepted"
            self.db.execute("COMMIT")
            return result
        except Exception:
            self.db.execute("ROLLBACK")
            raise

    def run_one(self, now, handler, max_attempts=3, lease_seconds=30):
        import uuid
        token = uuid.uuid4().hex
        self.db.execute("BEGIN IMMEDIATE")
        try:
            # An expired lease is eligible for retry after an interrupted worker.
            self.db.execute("UPDATE jobs SET status='queued', due=?, lease_token=NULL WHERE status='processing' AND lease_until<=?", (now, now))
            self.db.execute("UPDATE jobs SET status='dead_letter' WHERE status='queued' AND attempts>=?", (max_attempts,))
            job = self.db.execute("SELECT * FROM jobs WHERE status='queued' AND due<=? ORDER BY due,id LIMIT 1", (now,)).fetchone()
            if not job:
                self.db.execute("COMMIT")
                return None
            attempt = job["attempts"] + 1
            self.db.execute("UPDATE jobs SET status='processing', attempts=?, lease_until=?, lease_token=? WHERE id=?",
                            (attempt, now + lease_seconds, token, job["id"]))
            self.db.execute("COMMIT")
        except Exception:
            self.db.execute("ROLLBACK")
            raise
        try:
            # The receiver must use this key to deduplicate external effects.
            handler(json.loads(job["payload"]), idempotency_key=job["id"])
        except Exception as error:
            status = "dead_letter" if attempt >= max_attempts else "queued"
            self.db.execute("UPDATE jobs SET status=?, due=?, lease_until=NULL, lease_token=NULL, last_error=? WHERE id=? AND lease_token=?",
                            (status, now + 2 ** attempt, type(error).__name__, job["id"], token))
        else:
            status = "delivered"
            self.db.execute("UPDATE jobs SET status='delivered', lease_until=NULL, lease_token=NULL, last_error=NULL WHERE id=? AND lease_token=?", (job["id"], token))
        return {"id": job["id"], "attempt": attempt, "outcome": status}

    def status(self, event_id):
        row = self.db.execute("SELECT id,status,attempts,last_error FROM jobs WHERE id=?", (event_id,)).fetchone()
        return dict(row) if row else None


if __name__ == "__main__":
    import tempfile
    from pathlib import Path
    secret = b"LOCAL-DEMO-ONLY-NOT-A-PRODUCTION-SECRET"
    body = json.dumps({"id": "demo-order-001", "type": "order.created", "data": {"sku": "sample-001"}}).encode()
    with tempfile.TemporaryDirectory() as folder:
        queue = Workflow(str(Path(folder) / "jobs.sqlite"))
        print("intake:", queue.accept(body, 1000, sign(secret, 1000, body), secret, 1000))
        print("repeat:", queue.accept(body, 1000, sign(secret, 1000, body), secret, 1000))
        calls = []
        def receiver(event, idempotency_key):
            calls.append(idempotency_key)
            if len(calls) == 1:
                raise TimeoutError("simulated receiver timeout")
        print("worker:", queue.run_one(1000, receiver))
        print("retry:", queue.run_one(1002, receiver))
        print("final:", json.dumps(queue.status("demo-order-001"), sort_keys=True))
        queue.close()
