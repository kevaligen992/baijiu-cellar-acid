from __future__ import annotations

import json
import threading
import unittest
from urllib.request import Request, urlopen

from baijiu_cellar_acid.cli import execute_cli
from baijiu_cellar_acid.http_api import CellarRequestRouter, build_http_server
from baijiu_cellar_acid.pipeline import CellarFermentPipeline


class TestApiAndCli(unittest.TestCase):
    def setUp(self) -> None:
        self.pipeline = CellarFermentPipeline(":memory:")
        self.router = CellarRequestRouter(self.pipeline)
        self.sample_readings = self.pipeline.load_sample_readings()

    def tearDown(self) -> None:
        self.pipeline.close()

    def test_healthz_and_routes_dispatch(self) -> None:
        st_h, body_h = self.router.dispatch("GET", "/healthz")
        self.assertEqual(st_h, 200)
        self.assertEqual(body_h["status"], "ok")

        st_r, body_r = self.router.dispatch("GET", "/routes")
        self.assertEqual(st_r, 200)
        paths = {item["path"] for item in body_r["routes"]}
        self.assertTrue(
            {"/healthz", "/routes", "/api/v1/cellar/commit", "/api/v1/cellar/epochs",
             "/api/v1/cellar/rollback", "/api/v1/cellar/retract"}.issubset(paths)
        )

    def test_http_commit_epochs_retract_and_rollback_lifecycle(self) -> None:
        body1 = json.dumps({
            "batch_key": "api-b1",
            "cutoff_day": 35,
            "readings": self.sample_readings[:6],
        }).encode("utf-8")
        st1, res1 = self.router.dispatch("POST", "/api/v1/cellar/commit", body1)
        self.assertEqual(st1, 200)
        self.assertEqual(res1["epoch_id"], 1)

        body2 = json.dumps({
            "batch_key": "api-b2",
            "cutoff_day": 35,
            "readings": self.sample_readings[6:],
        }).encode("utf-8")
        st2, res2 = self.router.dispatch("POST", "/api/v1/cellar/commit", body2)
        self.assertEqual(st2, 200)
        self.assertEqual(res2["epoch_id"], 2)

        first = self.sample_readings[0]
        ret_body = json.dumps({
            "cellar_row_id": first["cellar_row_id"],
            "pit_code": first["pit_code"],
            "ferment_day": first["ferment_day"],
            "sample_seq": first["sample_seq"],
            "retract_batch_key": "api-retract-1",
        }).encode("utf-8")
        st_ret, res_ret = self.router.dispatch("POST", "/api/v1/cellar/retract", ret_body)
        self.assertEqual(st_ret, 200)
        self.assertEqual(res_ret["new_epoch_id"], 3)

        rb_body = json.dumps({"target_epoch_id": 1}).encode("utf-8")
        st_rb, res_rb = self.router.dispatch("POST", "/api/v1/cellar/rollback", rb_body)
        self.assertEqual(st_rb, 200)
        self.assertEqual(res_rb["new_epoch_fence"], 1)

        st_ep, res_ep = self.router.dispatch("GET", "/api/v1/cellar/epochs?include_rolled_back=false")
        self.assertEqual(st_ep, 200)
        self.assertEqual(len(res_ep["epochs"]), 1)

    def test_http_error_status_codes(self) -> None:
        st_404, _ = self.router.dispatch("GET", "/api/v1/unknown")
        self.assertEqual(st_404, 404)

        st_400, _ = self.router.dispatch("POST", "/api/v1/cellar/commit", b"{}")
        self.assertEqual(st_400, 400)

        st_rb_404, _ = self.router.dispatch("POST", "/api/v1/cellar/rollback", b'{"target_epoch_id": 99}')
        self.assertEqual(st_rb_404, 404)

    def test_cli_demo_command(self) -> None:
        code, payload = execute_cli(["demo"])
        self.assertEqual(code, 0)
        self.assertTrue(payload["parity_summary"]["all_matched"])
        self.assertEqual(payload["demo_commit"]["epoch_id"], 1)

    def test_cli_bench_command(self) -> None:
        code, payload = execute_cli(["bench", "--items", "64", "--batches", "2"])
        self.assertEqual(code, 0)
        self.assertEqual(payload["items_processed"], 64)
        self.assertGreater(payload["throughput_items_per_sec"], 0.0)
        self.assertIn("p95_ms", payload)
        self.assertIn("peak_memory_kb", payload)

    def test_cli_fault_replay_command(self) -> None:
        code, payload = execute_cli(["fault-replay", "--items", "24"])
        self.assertEqual(code, 0)
        self.assertTrue(payload["all_faults_contained"])

    def test_ephemeral_localhost_http_server_smoke(self) -> None:
        server = build_http_server("127.0.0.1", 0, pipeline=self.pipeline)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        try:
            with urlopen(f"http://127.0.0.1:{port}/healthz", timeout=2.0) as resp:
                self.assertEqual(resp.status, 200)
                data = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(data["status"], "ok")

            req = Request(
                f"http://127.0.0.1:{port}/api/v1/cellar/commit",
                data=json.dumps({
                    "batch_key": "smoke-ep-1",
                    "cutoff_day": 35,
                    "readings": self.sample_readings[:4],
                }).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(req, timeout=2.0) as resp:
                self.assertEqual(resp.status, 200)
                committed = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(committed["epoch_id"], 1)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2.0)


if __name__ == "__main__":
    unittest.main()
