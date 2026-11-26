from __future__ import annotations

import json
import threading
import unittest
import urllib.request
from http.server import ThreadingHTTPServer

from config_delivery.domain import evaluate_gate
from config_delivery.server import create_handler
from config_delivery.service import ConflictError, DeliveryService, ServiceError


class DeliveryServiceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.service = DeliveryService()
        self.source = {
            "ip": "10.0.0.1",
            "userAgent": "unittest-agent",
            "channel": "unit-test",
        }

    def _ack_and_advance_all(self) -> None:
        for _ in range(10):
            snapshot = self.service.snapshot()
            rollout = snapshot["rollout"]
            if rollout["status"] != "running":
                break
            self.service.acknowledge_current_batch(self.source)
            self.service.advance_batch()

    def test_happy_path_passes_capability_aware_gate(self) -> None:
        self.service.start_rollout()
        self._ack_and_advance_all()
        snapshot = self.service.snapshot()
        self.assertEqual(snapshot["rollout"]["status"], "awaiting_publish")
        self.assertTrue(snapshot["gate"]["safe"]["allowed"])

        published = self.service.publish()
        self.assertEqual(published["activeSafeVersion"], "v3")
        self.assertEqual(published["rollout"]["status"], "completed")

    def test_incompatible_future_instance_freezes_batches_and_selects_rollback(self) -> None:
        self.service.set_online("edge-2", False)
        self.service.start_rollout()

        # payment-2 is in a later batch; changing its declaration discovers the risk early.
        snapshot = self.service.update_declaration("payment-2", 1, [])
        rollout = snapshot["rollout"]

        self.assertEqual(rollout["status"], "frozen")
        self.assertEqual(rollout["rollbackVersion"], "v2")
        self.assertIn("v3", snapshot["revokedVersions"])
        self.assertEqual(rollout["batches"][0]["status"], "blocked")
        future_statuses = {batch["status"] for batch in rollout["batches"][1:]}
        self.assertIn("frozen", future_statuses)

        # A disconnected client returns and must receive v2, never revoked v3.
        decision = self.service.reconnect("edge-2")
        self.assertEqual(decision["configVersion"], "v2")
        self.assertEqual(decision["action"], "rollback")
        self.assertEqual(decision["notServedVersion"], "v3")

    def test_mid_batch_downgrade_freezes_and_rejects_late_acks(self) -> None:
        self.service.start_rollout()
        self.service.acknowledge_current_batch(self.source)
        self.service.advance_batch()

        snapshot = self.service.update_declaration("control-2", 2, ["routing-v1"])
        rollout = snapshot["rollout"]
        self.assertEqual(rollout["status"], "frozen")
        self.assertEqual(rollout["rollbackVersion"], "v2")
        self.assertEqual(rollout["batches"][1]["status"], "blocked")

        with self.assertRaises(ConflictError):
            self.service.acknowledge("control-1", self.source)

        decision = self.service.next_config("control-2")
        self.assertNotEqual(decision["configVersion"], "v3")
        self.assertEqual(decision["configVersion"], "v2")

    def test_ack_records_confirmation_source(self) -> None:
        self.service.start_rollout()
        ack = self.service.acknowledge(
            "canary-1",
            {"ip": "192.0.2.7", "userAgent": "agent/9.9", "channel": "agent-api"},
        )
        self.assertEqual(ack["source"]["ip"], "192.0.2.7")
        self.assertEqual(ack["source"]["userAgent"], "agent/9.9")
        self.assertEqual(ack["declaration"]["schemaVersion"], 3)

        snapshot = self.service.snapshot()
        sources = [item for item in snapshot["acks"] if item["clientId"] == "canary-1"]
        self.assertTrue(sources)
        self.assertEqual(sources[0]["source"]["channel"], "agent-api")

    def test_bulk_ack_skips_offline_delivered_instead_of_partial_409(self) -> None:
        self.service.start_rollout()
        self.service.set_online("canary-2", False)

        result = self.service.acknowledge_current_batch(self.source)

        self.assertEqual(result["created"], 1)
        self.assertEqual([item["clientId"] for item in result["skipped"]], ["canary-2"])
        snapshot = self.service.snapshot()
        batch = snapshot["rollout"]["batches"][0]
        self.assertEqual(batch["deliveries"]["canary-1"]["status"], "acked")
        self.assertEqual(batch["deliveries"]["canary-2"]["status"], "delivered")
        with self.assertRaises(ConflictError):
            self.service.advance_batch()

    def test_reconnect_idempotently_reserves_outstanding_and_acked_v3(self) -> None:
        self.service.start_rollout()
        self.service.acknowledge("canary-1", self.source)
        self.service.set_online("canary-1", False)
        self.service.set_online("canary-2", False)

        acked_decision = self.service.reconnect("canary-1")
        delivered_decision = self.service.reconnect("canary-2")

        self.assertEqual(acked_decision["configVersion"], "v3")
        self.assertEqual(acked_decision["action"], "already_confirmed")
        self.assertEqual(delivered_decision["configVersion"], "v3")
        self.assertEqual(delivered_decision["action"], "deliver")

    def test_failed_apply_is_audited_but_not_counted_as_confirmation(self) -> None:
        self.service.start_rollout()
        failed = self.service.acknowledge("canary-1", self.source, result="failed")
        self.assertEqual(failed["result"], "failed")

        snapshot = self.service.snapshot()
        self.assertEqual(snapshot["gate"]["acked"], 0)
        self.assertEqual(
            snapshot["rollout"]["batches"][0]["deliveries"]["canary-1"]["status"],
            "apply_failed",
        )
        with self.assertRaises(ConflictError):
            self.service.advance_batch()

        # A corrected agent may retry the same delivery and then confirm.
        ack = self.service.acknowledge("canary-1", self.source, result="applied")
        self.assertEqual(ack["result"], "applied")

    def test_gate_does_not_count_acks_from_previous_rollout(self) -> None:
        self.service.start_rollout()
        self._ack_and_advance_all()
        self.service.publish()

        self.service.start_rollout()
        gate = self.service.snapshot()["gate"]
        self.assertEqual(gate["acked"], 0)
        self.assertFalse(gate["safe"]["allowed"])

    def test_boolean_is_not_accepted_as_schema_version(self) -> None:
        with self.assertRaises(ServiceError):
            self.service.update_declaration("canary-1", True, [])  # type: ignore[arg-type]

    def test_capability_gap_blocks_even_with_many_acks(self) -> None:
        snapshot = self.service.reset("majority-trap")
        gate = snapshot["gate"]
        self.assertGreater(gate["acked"] / gate["total"], 0.5)
        self.assertFalse(gate["checks"]["allClientsCompatible"])
        self.assertFalse(gate["checks"]["capabilityCoverage"])
        self.assertFalse(gate["safe"]["allowed"])

    def test_majority_policy_would_release_critical_gap(self) -> None:
        snapshot = self.service.reset("majority-trap")
        majority = snapshot["gate"]["majority"]
        self.assertTrue(majority["passed"])
        self.assertTrue(majority["wouldMisrelease"])
        self.assertFalse(snapshot["gate"]["criticalFull"]["passed"])
        joined = " ".join(majority["misses"])
        self.assertIn("支付关键组", joined)
        self.assertIn("payment-2", joined)

    def test_critical_full_policy_still_misses_noncritical_capability_owners(self) -> None:
        snapshot = self.service.reset("critical-trap")
        gate = snapshot["gate"]

        self.assertFalse(gate["majority"]["passed"])  # 8/16 is exactly 50%, not strict majority
        self.assertTrue(gate["criticalFull"]["passed"])
        self.assertTrue(gate["criticalFull"]["wouldMisrelease"])
        self.assertFalse(gate["safe"]["allowed"])

        routing = next(cap for cap in gate["capabilities"] if cap["capability"] == "routing-v2")
        self.assertFalse(routing["passed"])
        self.assertIn("接入边缘", routing["missingOwnerGroups"])
        joined = " ".join(gate["criticalFull"]["misses"])
        self.assertIn("edge", joined)

    def test_domain_gate_with_empty_fleet_does_not_crash(self) -> None:
        config = {"version": "v3", "schemaVersion": 3, "requiredCapabilities": ["x"]}
        report = evaluate_gate([], [], config, None)
        self.assertEqual(report["total"], 0)
        self.assertFalse(report["safe"]["allowed"])


class HttpApiTests(unittest.TestCase):
    def setUp(self) -> None:
        self.service = DeliveryService()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), create_handler(self.service))
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)

    def _request(self, path: str, payload: dict | None = None, method: str = "GET"):
        data = None
        headers = {}
        if payload is not None:
            data = json.dumps(payload).encode()
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}",
            data=data,
            headers=headers,
            method=method if payload is not None else "GET",
        )
        with urllib.request.urlopen(request, timeout=5) as response:
            return response.status, json.loads(response.read().decode())

    def test_state_scenario_declaration_and_reconnect_api(self) -> None:
        status, state = self._request("/api/state")
        self.assertEqual(status, 200)
        self.assertEqual(len(state["clients"]), 16)

        status, _ = self._request("/api/scenarios/load", {"scenario": "mid-incident"}, "POST")
        self.assertEqual(status, 200)

        status, decision = self._request(
            "/api/clients/reporting-1/reconnect", {}, "POST"
        )
        self.assertEqual(status, 200)
        self.assertEqual(decision["configVersion"], "v2")

        # Static dashboard is served.
        with urllib.request.urlopen(f"http://127.0.0.1:{self.port}/", timeout=5) as response:
            self.assertEqual(response.status, 200)
            self.assertIn("text/html", response.headers["Content-Type"])


if __name__ == "__main__":
    unittest.main()
