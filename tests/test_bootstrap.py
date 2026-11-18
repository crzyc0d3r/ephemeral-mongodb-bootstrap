from dataclasses import replace
import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError

from bootstrap import (ACCEPT, API, AtlasClient, AtlasTransport, BootstrapError,
                       CreatedCluster, DemoMongo, DemoTransport, NoRedirect,
                       demo, exercise_created_database, main, save_private_state)


class Clock:
    def __init__(self):
        self.now = 0

    def time(self):
        return self.now

    def sleep(self, duration):
        self.now += duration


class BootstrapTests(unittest.TestCase):
    def new(self):
        transport = DemoTransport()
        client = AtlasClient(transport)
        return client, client.create("DemoCluster"), transport

    def test_full_offline_flow_redacts_credentials(self):
        result = demo()
        self.assertEqual(result["cluster"]["status"], "ACTIVE")
        self.assertTrue(result["data"]["read_back"])
        self.assertEqual(result["data"]["inserted"], 1)
        self.assertEqual([c["method"] for c in result["calls"]], ["POST", "GET"])
        serialized = json.dumps(result)
        self.assertNotIn("demo:placeholder", serialized)
        self.assertNotIn("claimId=", serialized)

    def test_create_and_poll_native_request_contract(self):
        create = DemoTransport().request("POST", "unused")
        transport = AtlasTransport()
        responses = [io.BytesIO(json.dumps(create).encode()),
                     io.BytesIO(b'{"clusterId":"demo-cluster","status":"ACTIVE"}')]
        with patch.object(transport.opener, "open", side_effect=responses) as opened:
            client = AtlasClient(transport)
            created = client.create("Example")
            clock = Clock()
            client.wait(created, timeout=10, interval=1, clock=clock.time, sleep=clock.sleep)
        request = opened.call_args_list[0].args[0]
        self.assertEqual(request.full_url, API + ":create")
        self.assertEqual(request.get_header("Accept"), ACCEPT)
        self.assertEqual(json.loads(request.data), {"clusterName": "Example"})
        self.assertEqual(opened.call_args_list[1].args[0].full_url, API + "/demo-cluster")

    def test_timeout_has_no_poll_after_deadline(self):
        client, created, transport = self.new()
        transport.request = Mock(return_value={"status": "PROVISIONING", "clusterId": created.id})
        clock = Clock()
        with self.assertRaisesRegex(BootstrapError, "timeout"):
            client.wait(created, timeout=3, interval=1, clock=clock.time, sleep=clock.sleep)
        self.assertEqual(clock.now, 3)
        self.assertEqual(transport.request.call_count, 2)

    def test_initial_active_does_not_poll(self):
        client, created, transport = self.new()
        active = replace(created, status="ACTIVE")
        client.created[active.id] = active
        self.assertEqual(client.wait(active), "ACTIVE")
        self.assertEqual(len(transport.calls), 1)

    def test_paused_and_mismatched_status_fail(self):
        for response in ({"status": "PAUSED"}, {"clusterId": "another", "status": "ACTIVE"},
                         {"status": "unexpected"}, []):
            client, created, transport = self.new()
            transport.request = Mock(return_value=response)
            clock = Clock()
            with self.subTest(response=response), self.assertRaises(BootstrapError):
                client.wait(created, timeout=3, interval=1, clock=clock.time, sleep=clock.sleep)

    def test_http_errors_and_bad_json_suppress_response_text(self):
        for failure in (HTTPError(API, 429, "secret response", {}, None), URLError("secret response")):
            transport = AtlasTransport()
            with patch.object(transport.opener, "open", side_effect=failure):
                with self.assertRaises(BootstrapError) as result:
                    transport.request("POST", API, {})
                self.assertNotIn("secret response", str(result.exception))
        for raw in (b"bad-json", b"[]", b"x" * (1024 * 1024 + 1)):
            transport = AtlasTransport()
            with patch.object(transport.opener, "open", return_value=io.BytesIO(raw)):
                with self.assertRaises(BootstrapError):
                    transport.request("GET", API)

    def test_create_response_validation(self):
        source = DemoTransport().request("POST", "unused")
        for changes in ({"connectionString": "mongodb://localhost/"}, {"claimUrl": "https://evil.invalid/token"},
                        {"expiresAt": "not-a-date"}, {"expiresAt": "2099-01-01T00:00:00"},
                        {"clusterId": "../another"}, {"status": "FAILED"}):
            with self.subTest(changes=changes), self.assertRaises(BootstrapError):
                CreatedCluster.parse({**source, **changes})

    def test_data_ownership_and_forged_uri_rejected_before_driver(self):
        client, created, _ = self.new()
        for candidate in (replace(created, id="other"),
                          replace(created, connection_string="mongodb+srv://attacker:password@elsewhere.invalid/")):
            factory = Mock()
            with self.subTest(id=candidate.id), self.assertRaises(BootstrapError):
                exercise_created_database(client, candidate, mongo_factory=factory)
            factory.assert_not_called()

    def test_native_driver_uses_fresh_owned_database_and_expected_record(self):
        client, created, _ = self.new()
        mongo = DemoMongo()
        factory = Mock(return_value=mongo)
        result = exercise_created_database(client, created, mongo_factory=factory)
        self.assertTrue(result["database"].startswith("bootstrap_demo_"))
        self.assertEqual(mongo.find_one({"_id": "owned-example"})["message"], "temporary development data")
        self.assertEqual(factory.call_args.args, (created.connection_string,))
        self.assertEqual(factory.call_args.kwargs["serverSelectionTimeoutMS"], 5000)

    def test_driver_errors_do_not_expose_uri(self):
        client, created, _ = self.new()
        factory = Mock(side_effect=RuntimeError(created.connection_string))
        with self.assertRaises(BootstrapError) as result:
            exercise_created_database(client, created, mongo_factory=factory)
        self.assertNotIn("placeholder", str(result.exception))

    def test_state_is_exclusive_and_repr_redacted(self):
        _, created, _ = self.new()
        self.assertNotIn("placeholder", repr(created))
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "cluster.secret.json"
            save_private_state(created, path)
            before = path.read_bytes()
            with self.assertRaises(FileExistsError):
                save_private_state(created, path)
            self.assertEqual(path.read_bytes(), before)
            self.assertEqual(json.loads(before)["connectionString"], created.connection_string)

    def test_redirect_rejected(self):
        from urllib.request import Request
        with self.assertRaises(HTTPError):
            NoRedirect().redirect_request(Request(API), None, 302, "redirect", {}, "https://elsewhere.invalid")

    def test_invalid_live_poll_arguments_never_create_resource(self):
        with patch("bootstrap.AtlasTransport") as factory, contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(main(["--live", "--timeout-seconds", "0"]), 1)
        factory.assert_not_called()

    def test_cli_offline_is_network_free(self):
        stream = io.StringIO()
        with patch("bootstrap.AtlasTransport") as factory, contextlib.redirect_stdout(stream):
            self.assertEqual(main([]), 0)
        factory.assert_not_called()
        self.assertTrue(json.loads(stream.getvalue())["data"]["read_back"])


if __name__ == "__main__":
    unittest.main()
