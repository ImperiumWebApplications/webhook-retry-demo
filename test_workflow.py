import json
import tempfile
import unittest
from pathlib import Path
from workflow import Workflow, sign


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.filename = str(Path(self.tmp.name) / "queue.sqlite")
        self.queue = Workflow(self.filename)
        self.secret = b"test-only"
        self.body = json.dumps({"id": "order-1", "type": "order.created", "data": {"value": 1}}).encode()

    def tearDown(self):
        self.queue.close()
        self.tmp.cleanup()

    def accept(self, body=None):
        body = self.body if body is None else body
        return self.queue.accept(body, 1000, sign(self.secret, 1000, body), self.secret, 1000)

    def test_duplicate_survives_database_reopen(self):
        self.assertEqual(self.accept(), "accepted")
        self.queue.close()
        self.queue = Workflow(self.filename)
        self.assertEqual(self.accept(), "duplicate")

    def test_conflicting_event_id_is_rejected(self):
        self.accept()
        changed = json.dumps({"id": "order-1", "type": "order.created", "data": {"value": 2}}).encode()
        with self.assertRaisesRegex(ValueError, "different content"):
            self.accept(changed)

    def test_bad_signature_and_stale_request_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "invalid signature"):
            self.queue.accept(self.body, 1000, "invalid", self.secret, 1000)
        with self.assertRaisesRegex(ValueError, "outside window"):
            self.queue.accept(self.body, 1000, sign(self.secret, 1000, self.body), self.secret, 1301)
        self.assertIsNone(self.queue.status("order-1"))

    def test_retry_honors_delay_then_succeeds(self):
        self.accept()
        def fail(*args, **kwargs):
            raise TimeoutError()
        self.assertEqual(self.queue.run_one(1000, fail)["outcome"], "queued")
        self.assertIsNone(self.queue.run_one(1001, fail))
        keys = []
        self.queue.run_one(1002, lambda event, idempotency_key: keys.append(idempotency_key))
        self.assertEqual(keys, ["order-1"])
        self.assertEqual(self.queue.status("order-1")["status"], "delivered")

    def test_repeated_failures_reach_dead_letter(self):
        self.accept()
        def fail(*args, **kwargs):
            raise RuntimeError()
        for now in (1000, 1002, 1006):
            self.queue.run_one(now, fail)
        self.assertEqual(self.queue.status("order-1")["status"], "dead_letter")
        self.assertIsNone(self.queue.run_one(2000, fail))

    def test_expired_lease_is_recovered(self):
        self.accept()
        self.queue.db.execute("UPDATE jobs SET status='processing',attempts=1,lease_until=1001,lease_token='old'")
        self.assertIsNone(self.queue.run_one(1000, lambda *args, **kwargs: None))
        result = self.queue.run_one(1001, lambda *args, **kwargs: None)
        self.assertEqual(result["attempt"], 2)
        self.assertEqual(result["outcome"], "delivered")


if __name__ == "__main__":
    unittest.main(verbosity=2)
