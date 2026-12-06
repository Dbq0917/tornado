"""Contract tests for the soft-delete / recovery layer.

This is the "delete group" the task asks for: it watches the list and
the detail views agree, exercises restore (including repeated calls),
concurrency and two-instance convergence, legacy delete-marker
migration, event-log recovery, and a real subprocess server restart
with the same store directory.

The tests are plain ``unittest`` cases so they run under pytest,
``python -m unittest`` and ``python -m tornado.test.runtests``.
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import tornado.testing  # noqa: E402

from soft_delete import ItemStore, ItemNotFound, seed_demo_store  # noqa: E402
from soft_delete.demo import seed_legacy_system  # noqa: E402
from soft_delete.web import make_app  # noqa: E402

# ---------------------------------------------------------------------------
# HTTP helpers (used by the subprocess end-to-end tests)
# ---------------------------------------------------------------------------


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def http_request(
    method: str,
    url: str,
    body: dict[str, Any] | None = None,
    timeout: float = 5.0,
) -> tuple[int, Any]:
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read().decode("utf-8")
            return response.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as exc:
        with exc:
            raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, raw


def wait_for_health(port: int, timeout: float = 60.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            status, payload = http_request("GET", f"http://127.0.0.1:{port}/healthz", timeout=3)
            if status == 200 and isinstance(payload, dict) and payload.get("ok") is True:
                return payload
            last_error = f"health status {status}: {payload!r}"
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            last_error = repr(exc)
        time.sleep(0.25)
    raise AssertionError(f"server on port {port} never became healthy: {last_error}")


def server_environment() -> dict[str, str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    env["PYTHONIOENCODING"] = "utf-8"
    return env


def start_server(
    store_dir: Path, port: int, log_path: Path, *, seed: bool = True
) -> subprocess.Popen:
    log_handle = log_path.open("wb")
    command = [
        sys.executable,
        "-m",
        "soft_delete",
        "serve",
        "--store",
        str(store_dir),
        "--host",
        "127.0.0.1",
        "--port",
        str(port),
    ]
    if seed:
        command.append("--seed-demo")
    process = subprocess.Popen(  # noqa: S603 - controlled test subprocess
        command,
        cwd=str(REPO_ROOT),
        env=server_environment(),
        stdout=log_handle,
        stderr=subprocess.STDOUT,
    )
    # The child inherits its own duplicate of the log fd; the parent's
    # handle can be closed right after spawn.
    log_handle.close()
    return process


def stop_server(process: subprocess.Popen) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=10)


def log_tail(log_path: Path, bytes_limit: int = 4000) -> str:
    try:
        return log_path.read_text(encoding="utf-8", errors="replace")[-bytes_limit:]
    except OSError:
        return "<no log>"


# ---------------------------------------------------------------------------
# Store-level contract tests
# ---------------------------------------------------------------------------


class StoreContractTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.store_dir = self.tmp / "store"
        self.store = ItemStore(self.store_dir)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def reopen(self) -> ItemStore:
        """Simulate a process restart or a new instance on the same data."""
        self.store.close()
        self.store = ItemStore(self.store_dir)
        return self.store

    def test_delete_hides_from_list_and_detail_but_keeps_record(self) -> None:
        self.store.create_item({"title": "keep"}, item_id="keep")
        self.store.create_item({"title": "gone"}, item_id="gone")

        result = self.store.delete_item("gone", by="tester")
        self.assertTrue(result.changed)
        self.assertTrue(result.record["deleted"])

        self.assertEqual([item["id"] for item in self.store.list_items()], ["keep"])
        with self.assertRaises(ItemNotFound):
            self.store.get_item("gone")

        trash = self.store.list_trash()
        self.assertEqual([item["id"] for item in trash], ["gone"])
        self.assertEqual(trash[0]["title"], "gone")
        self.assertEqual(trash[0]["deleted_by"], "tester")

        raw = self.store.get_record_any("gone")
        self.assertIsNotNone(raw)
        self.assertTrue(raw["deleted"])
        self.assertEqual(raw["data"]["title"], "gone")

    def test_restore_returns_item_to_list_and_detail_immediately(self) -> None:
        self.store.create_item({"title": "draft"}, item_id="draft")
        self.store.delete_item("draft")

        result = self.store.restore_item("draft", by="undo")
        self.assertTrue(result.changed)
        self.assertFalse(result.record["deleted"])

        ids = [item["id"] for item in self.store.list_items()]
        self.assertIn("draft", ids)
        detail = self.store.get_item("draft")
        self.assertEqual(detail["title"], "draft")
        self.assertEqual(detail["deleted_at"], None)
        self.assertEqual(self.store.list_trash(), [])

    def test_restore_is_idempotent_and_targets_only_one_record(self) -> None:
        for item_id in ("a", "b", "c"):
            self.store.create_item({"name": item_id}, item_id=item_id)
        self.store.delete_item("b")
        self.store.delete_item("c")

        first = self.store.restore_item("b")
        second = self.store.restore_item("b")
        third = self.store.restore_item("b")
        self.assertTrue(first.changed)
        self.assertFalse(second.changed)
        self.assertFalse(third.changed)

        self.assertEqual([item["id"] for item in self.store.list_items()], ["a", "b"])
        self.assertEqual([item["id"] for item in self.store.list_trash()], ["c"])
        self.assertEqual(self.store.get_item("b")["name"], "b")

        # Restoring an already-active record is a no-op too.
        active_restore = self.store.restore_item("a")
        self.assertFalse(active_restore.changed)
        self.assertEqual([item["id"] for item in self.store.list_trash()], ["c"])

    def test_repeated_restore_never_toggles_again(self) -> None:
        self.store.create_item({"title": "x"}, item_id="x")
        self.store.delete_item("x")
        for _ in range(5):
            self.store.restore_item("x")
        self.assertFalse(self.store.get_record_any("x")["deleted"])
        self.assertIn("x", [item["id"] for item in self.store.list_items()])

        events = [
            event
            for event in self.store.event_log()
            if event.get("type") == "restored" and event.get("id") == "x"
        ]
        self.assertEqual(len(events), 1)

    def test_unknown_ids_raise_not_found_for_delete_and_restore(self) -> None:
        with self.assertRaises(ItemNotFound):
            self.store.delete_item("ghost")
        with self.assertRaises(ItemNotFound):
            self.store.restore_item("ghost")

    def test_duplicate_delete_converges_with_one_transition(self) -> None:
        self.store.create_item({"title": "same"}, item_id="same")
        first = self.store.delete_item("same")
        second = self.store.delete_item("same")
        self.assertTrue(first.changed)
        self.assertFalse(second.changed)
        self.assertTrue(self.store.get_record_any("same")["deleted"])

        delete_events = [
            event
            for event in self.store.event_log()
            if event.get("type") == "deleted" and event.get("id") == "same"
        ]
        self.assertEqual(len(delete_events), 1)

    def test_concurrent_same_id_delete_has_exactly_one_transition(self) -> None:
        self.store.create_item({"title": "race"}, item_id="race")
        barrier = threading.Barrier(8)
        outcomes: list[bool] = []
        errors: list[BaseException] = []

        def delete_worker() -> None:
            try:
                barrier.wait()
                outcomes.append(self.store.delete_item("race").changed)
            except BaseException as exc:  # noqa: BLE001 - collected for assertion
                errors.append(exc)

        threads = [threading.Thread(target=delete_worker) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=15)
        self.assertEqual(errors, [])
        self.assertEqual(sum(1 for changed in outcomes if changed), 1)
        self.assertTrue(self.store.get_record_any("race")["deleted"])
        events = [
            event
            for event in self.store.event_log()
            if event.get("type") == "deleted" and event.get("id") == "race"
        ]
        self.assertEqual(len(events), 1)

    def test_concurrent_restore_has_exactly_one_transition(self) -> None:
        self.store.create_item({"title": "comeback"}, item_id="comeback")
        self.store.delete_item("comeback")
        barrier = threading.Barrier(8)
        outcomes: list[bool] = []

        def restore_worker() -> None:
            barrier.wait()
            outcomes.append(self.store.restore_item("comeback").changed)

        threads = [threading.Thread(target=restore_worker) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=15)

        self.assertEqual(sum(1 for changed in outcomes if changed), 1)
        self.assertFalse(self.store.get_record_any("comeback")["deleted"])
        events = [
            event
            for event in self.store.event_log()
            if event.get("type") == "restored" and event.get("id") == "comeback"
        ]
        self.assertEqual(len(events), 1)

    def test_two_store_instances_on_same_directory_agree(self) -> None:
        other = ItemStore(self.store_dir)
        try:
            self.store.create_item({"title": "shared"}, item_id="shared")
            self.assertIn("shared", [item["id"] for item in other.list_items()])

            self.store.delete_item("shared")
            with self.assertRaises(ItemNotFound):
                other.get_item("shared")
            self.assertEqual([item["id"] for item in other.list_trash()], ["shared"])

            # The second instance restores through the same durable state.
            result = other.restore_item("shared")
            self.assertTrue(result.changed)
            self.assertIn("shared", [item["id"] for item in self.store.list_items()])
            self.assertEqual(self.store.get_item("shared")["title"], "shared")
        finally:
            other.close()

    def test_restart_preserves_delete_restore_and_legacy_state(self) -> None:
        self.store.create_item({"title": "alive"}, item_id="alive")
        self.store.create_item({"title": "stays-deleted"}, item_id="stays-deleted")
        self.store.create_item({"title": "was-deleted"}, item_id="was-deleted")
        self.store.delete_item("stays-deleted")
        self.store.delete_item("was-deleted")
        self.store.restore_item("was-deleted")

        restarted = self.reopen()
        try:
            self.assertEqual(
                [item["id"] for item in restarted.list_items()], ["alive", "was-deleted"]
            )
            with self.assertRaises(ItemNotFound):
                restarted.get_item("stays-deleted")
            self.assertEqual(restarted.get_item("was-deleted")["title"], "was-deleted")
            self.assertEqual([item["id"] for item in restarted.list_trash()], ["stays-deleted"])

            # A second restart stays stable.
            restarted.close()
            again = ItemStore(self.store_dir)
            try:
                self.assertEqual(
                    [item["id"] for item in again.list_items()], ["alive", "was-deleted"]
                )
                self.assertEqual([item["id"] for item in again.list_trash()], ["stays-deleted"])
            finally:
                again.close()
        finally:
            pass

    def test_legacy_marker_layout_from_demo_seed_is_migrated(self) -> None:
        legacy_dir = self.tmp / "legacy-standard"
        seed_legacy_system(legacy_dir)
        store = ItemStore(legacy_dir)
        try:
            active_ids = [item["id"] for item in store.list_items()]
            trash = store.list_trash()
            self.assertIn("legacy-active-1", active_ids)
            trash_ids = {item["id"] for item in trash}
            self.assertEqual(trash_ids, {"legacy-deleted-1", "legacy-ghost-2"})

            legacy_deleted = next(item for item in trash if item["id"] == "legacy-deleted-1")
            self.assertEqual(legacy_deleted["deleted_by"], "old-admin")
            self.assertTrue(str(legacy_deleted["deleted_at"]).startswith("2026-11-20T00:30:00"))

            with self.assertRaises(ItemNotFound):
                store.get_item("legacy-deleted-1")
            with self.assertRaises(ItemNotFound):
                store.get_item("legacy-ghost-2")

            ledger = store.migration_report()
            self.assertIsNotNone(ledger)
            self.assertIn("legacy-deleted-1", ledger["deleted_ids"])
            self.assertTrue((legacy_dir / "migration.json").is_file())
        finally:
            store.close()

    def test_legacy_migration_supports_all_marker_formats(self) -> None:
        cases = {
            "marker-empty": {
                "files": {
                    "items/live-1.json": json.dumps({"id": "live-1", "title": "live"}),
                    "items/a1.json": json.dumps({"title": "a1"}),
                    "deleted/a1.del": "",
                },
                "active": ["live-1"],
                "deleted": ["a1"],
            },
            "marker-json": {
                "files": {
                    "records/b2.json": json.dumps({"id": "b2", "title": "b2"}),
                    "deletion_markers/b2.marker": json.dumps(
                        {"deleted_at": "2026-02-03T04:05:06Z", "by": "ops"}
                    ),
                },
                "active": [],
                "deleted": ["b2"],
            },
            "record-flag": {
                "files": {
                    "data/c3.json": json.dumps(
                        {
                            "id": "c3",
                            "title": "c3",
                            "status": "deleted",
                            "deleted_at": "2026-03-04T00:00:00+00:00",
                        }
                    ),
                },
                "active": [],
                "deleted": ["c3"],
            },
            "id-list": {
                "files": {
                    "items/d4.json": json.dumps({"id": "d4", "title": "d4"}),
                    "items/e5.json": json.dumps({"id": "e5", "title": "e5"}),
                    "deleted_ids.txt": "d4\n e5 2026-05-06T07:08:09Z\n# a comment\n",
                },
                "active": [],
                "deleted": ["d4", "e5"],
            },
            "id-map": {
                "files": {
                    "deletions.json": json.dumps(
                        {"f6": {"deleted_at": "2026-06-07T00:00:00Z"}, "f7": "2026-07-08T00:00:00Z"}
                    ),
                },
                "active": [],
                "deleted": ["f6", "f7"],
            },
        }
        for name, case in cases.items():
            with self.subTest(format=name):
                root = self.tmp / f"legacy-{name}"
                for relative, content in case["files"].items():
                    path = root / relative
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text(content, encoding="utf-8")
                store = ItemStore(root)
                try:
                    active = sorted(item["id"] for item in store.list_items())
                    deleted = sorted(item["id"] for item in store.list_trash())
                    self.assertEqual(active, sorted(case["active"]))
                    self.assertEqual(deleted, sorted(case["deleted"]))
                finally:
                    store.close()

    def test_legacy_migration_runs_once_and_restore_survives_restart(self) -> None:
        legacy_dir = self.tmp / "legacy-once"
        seed_legacy_system(legacy_dir)
        store = ItemStore(legacy_dir)
        try:
            result = store.restore_item("legacy-deleted-1", by="upgrade-undo")
            self.assertTrue(result.changed)
        finally:
            store.close()

        restarted = ItemStore(legacy_dir)
        try:
            self.assertIn("legacy-deleted-1", [item["id"] for item in restarted.list_items()])
            restored_raw = restarted.get_record_any("legacy-deleted-1")
            self.assertFalse(restored_raw["deleted"])
            self.assertIsNone(restored_raw["deleted_at"])
            restore_events = [
                event
                for event in restarted.event_log()
                if event.get("type") == "restored" and event.get("id") == "legacy-deleted-1"
            ]
            self.assertEqual(len(restore_events), 1)
            self.assertEqual(restore_events[0].get("by"), "upgrade-undo")
            # The other historical deletes are still dead.
            self.assertEqual(
                {item["id"] for item in restarted.list_trash()},
                {"legacy-ghost-2"},
            )
            migration_events = [
                event for event in restarted.event_log() if event.get("type") == "legacy_migrated"
            ]
            self.assertEqual(len(migration_events), 1)
        finally:
            restarted.close()

    def test_damaged_snapshot_recovers_from_event_log(self) -> None:
        self.store.create_item({"title": "recover me"}, item_id="rec")
        self.store.delete_item("rec")
        self.store.close()

        state_path = self.store_dir / "state.json"
        state_path.write_text("{this is not json", encoding="utf-8")

        recovered = ItemStore(self.store_dir)
        try:
            self.assertEqual([item["id"] for item in recovered.list_items()], [])
            self.assertEqual([item["id"] for item in recovered.list_trash()], ["rec"])
            self.assertTrue(json.loads(state_path.read_text(encoding="utf-8"))["records"])
        finally:
            recovered.close()

    def test_seed_demo_store_is_idempotent(self) -> None:
        seed_demo_store(self.store)
        first_status = self.store.status()
        seed_demo_store(self.store)
        second_status = self.store.status()
        self.assertEqual(first_status["total"], second_status["total"])
        self.assertGreaterEqual(first_status["active"], 4)
        self.assertGreaterEqual(first_status["deleted"], 1)


# ---------------------------------------------------------------------------
# Tornado HTTP contract tests
# ---------------------------------------------------------------------------


class HttpApiTests(tornado.testing.AsyncHTTPTestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store_dir = Path(self._tmp.name) / "store"
        self.store = ItemStore(self.store_dir)
        self.store.create_item({"title": "Alpha", "body": "first"}, item_id="alpha")
        self.store.create_item({"title": "Beta", "body": "second"}, item_id="beta")
        self.store.create_item({"title": "Gone", "body": "deleted"}, item_id="gone")
        self.store.delete_item("gone", by="setup")
        super().setUp()

    def tearDown(self) -> None:
        try:
            super().tearDown()
        finally:
            self.store.close()
            self._tmp.cleanup()

    def get_app(self) -> tornado.web.Application:  # type: ignore[name-defined]
        return make_app(self.store)

    def fetch_json(self, path: str, method: str = "GET", body: dict[str, Any] | None = None):
        kwargs: dict[str, Any] = {"method": method, "raise_error": False}
        if body is not None:
            kwargs["body"] = json.dumps(body, ensure_ascii=False)
            kwargs["headers"] = {"Content-Type": "application/json"}
        response = self.fetch(path, **kwargs)
        try:
            payload = json.loads(response.body.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            payload = None
        return response.code, payload

    def test_index_and_health(self) -> None:
        code, payload = self.fetch_json("/")
        self.assertEqual(code, 200)
        self.assertEqual(payload["service"], "soft-delete")
        self.assertTrue(any(ep["path"] == "/api/items/<id>/restore" for ep in payload["endpoints"]))

        code, health = self.fetch_json("/healthz")
        self.assertEqual(code, 200)
        self.assertTrue(health["ok"])
        self.assertEqual(health["active"], 2)
        self.assertEqual(health["deleted"], 1)

    def test_list_and_detail_always_agree(self) -> None:
        code, listing = self.fetch_json("/api/items")
        self.assertEqual(code, 200)
        listed_ids = {item["id"] for item in listing["items"]}
        self.assertEqual(listed_ids, {"alpha", "beta"})

        for item_id in ("alpha", "beta"):
            code, detail = self.fetch_json(f"/api/items/{item_id}")
            self.assertEqual(code, 200)
            self.assertEqual(detail["item"]["id"], item_id)

        code, detail = self.fetch_json("/api/items/gone")
        self.assertEqual(code, 404)
        self.assertEqual(detail["error"], "not_found")

        code, trash = self.fetch_json("/api/trash")
        self.assertEqual(code, 200)
        self.assertEqual([item["id"] for item in trash["items"]], ["gone"])

    def test_full_http_delete_restore_cycle(self) -> None:
        response = self.fetch(
            "/api/items",
            method="POST",
            body=json.dumps({"title": "New", "body": "x"}),
            headers={"Content-Type": "application/json"},
            raise_error=False,
        )
        self.assertEqual(response.code, 201, response.body)
        created = json.loads(response.body)
        new_id = created["item"]["id"]
        self.assertTrue(new_id)

        code, listing = self.fetch_json("/api/items")
        self.assertIn(new_id, {item["id"] for item in listing["items"]})

        response = self.fetch(f"/api/items/{new_id}", method="DELETE", raise_error=False)
        self.assertEqual(response.code, 200, response.body)
        deleted = json.loads(response.body)
        self.assertTrue(deleted["changed"])
        self.assertTrue(deleted["item"]["deleted"])

        code, listing = self.fetch_json("/api/items")
        self.assertNotIn(new_id, {item["id"] for item in listing["items"]})
        code, detail = self.fetch_json(f"/api/items/{new_id}")
        self.assertEqual(code, 404)

        response = self.fetch(
            f"/api/items/{new_id}/restore",
            method="POST",
            body=json.dumps({}),
            headers={"Content-Type": "application/json"},
            raise_error=False,
        )
        self.assertEqual(response.code, 200, response.body)
        restored = json.loads(response.body)
        self.assertTrue(restored["restored"])

        code, detail = self.fetch_json(f"/api/items/{new_id}")
        self.assertEqual(code, 200)
        self.assertEqual(detail["item"]["id"], new_id)
        code, listing = self.fetch_json("/api/items")
        self.assertIn(new_id, {item["id"] for item in listing["items"]})

    def test_http_double_delete_and_double_restore_are_idempotent(self) -> None:
        first = self.fetch("/api/items/gone", method="DELETE", raise_error=False)
        self.assertEqual(first.code, 200)
        self.assertFalse(json.loads(first.body)["changed"])

        first_restore = self.fetch(
            "/api/items/gone/restore",
            method="POST",
            body=json.dumps({}),
            headers={"Content-Type": "application/json"},
            raise_error=False,
        )
        self.assertEqual(first_restore.code, 200)
        self.assertTrue(json.loads(first_restore.body)["restored"])

        second_restore = self.fetch(
            "/api/items/gone/restore",
            method="POST",
            body=json.dumps({}),
            headers={"Content-Type": "application/json"},
            raise_error=False,
        )
        self.assertEqual(second_restore.code, 200)
        self.assertFalse(json.loads(second_restore.body)["restored"])

        code, detail = self.fetch_json("/api/items/gone")
        self.assertEqual(code, 200)
        self.assertFalse(detail["item"]["deleted"])

        # Body alias restore on an already-active record is a no-op.
        response = self.fetch(
            "/api/restore",
            method="POST",
            body=json.dumps({"id": "beta"}),
            headers={"Content-Type": "application/json"},
            raise_error=False,
        )
        self.assertEqual(response.code, 200)
        self.assertFalse(json.loads(response.body)["restored"])

    def test_http_unknown_ids_and_bad_body(self) -> None:
        self.assertEqual(self.fetch_json("/api/items/missing")[0], 404)
        self.assertEqual(
            self.fetch("/api/items/missing", method="DELETE", raise_error=False).code, 404
        )
        self.assertEqual(
            self.fetch(
                "/api/items/missing/restore",
                method="POST",
                body=b"not-json",
                headers={"Content-Type": "application/json"},
                raise_error=False,
            ).code,
            400,
        )
        self.assertEqual(self.fetch_json("/api/unknown-route")[0], 404)


# ---------------------------------------------------------------------------
# CLI and real subprocess restart end-to-end
# ---------------------------------------------------------------------------


class CliCommandTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.store_dir = self.tmp / "cli-store"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def run_cli(self, *args: str) -> subprocess.CompletedProcess:
        return subprocess.run(  # noqa: S603 - controlled CLI invocation
            [sys.executable, "-m", "soft_delete", *args, "--store", str(self.store_dir)],
            cwd=str(REPO_ROOT),
            env=server_environment(),
            capture_output=True,
            text=True,
            timeout=90,
            check=False,
        )

    def test_cli_crud_lifecycle(self) -> None:
        created = self.run_cli("create", "--id", "cli-1", "--data", json.dumps({"title": "CLI"}))
        self.assertEqual(created.returncode, 0, created.stderr)
        self.assertEqual(json.loads(created.stdout)["item"]["id"], "cli-1")

        listed = self.run_cli("list")
        self.assertEqual(listed.returncode, 0, listed.stderr)
        self.assertIn("cli-1", [item["id"] for item in json.loads(listed.stdout)["items"]])

        deleted = self.run_cli("delete", "cli-1", "--by", "cli-test")
        self.assertEqual(deleted.returncode, 0, deleted.stderr)
        self.assertTrue(json.loads(deleted.stdout)["changed"])

        trash = self.run_cli("trash")
        self.assertEqual(trash.returncode, 0, trash.stderr)
        self.assertEqual([item["id"] for item in json.loads(trash.stdout)["items"]], ["cli-1"])

        restored = self.run_cli("restore", "cli-1")
        self.assertEqual(restored.returncode, 0, restored.stderr)
        self.assertTrue(json.loads(restored.stdout)["restored"])

        again = self.run_cli("restore", "cli-1")
        self.assertEqual(again.returncode, 0, again.stderr)
        self.assertFalse(json.loads(again.stdout)["restored"])

        state = self.run_cli("state")
        self.assertEqual(state.returncode, 0, state.stderr)
        status = json.loads(state.stdout)
        self.assertEqual(status["active"], 1)
        self.assertEqual(status["deleted"], 0)


class CliRestartEndToEndTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.store_dir = self.tmp / "e2e-store"
        self.port = free_port()
        self.log1 = self.tmp / "server1.log"
        self.log2 = self.tmp / "server2.log"
        self.process: subprocess.Popen | None = None

    def tearDown(self) -> None:
        if self.process is not None and self.process.poll() is None:
            stop_server(self.process)
        self._tmp.cleanup()

    def _start(self, log_path: Path, *, seed: bool = True) -> subprocess.Popen:
        self.process = start_server(self.store_dir, self.port, log_path, seed=seed)
        return self.process

    def test_delete_restore_list_and_restart_with_legacy_markers(self) -> None:
        try:
            first = self._start(self.log1)
            health = wait_for_health(self.port)
            self.assertEqual(health["total"], 8, health)
            self.assertEqual((health["active"], health["deleted"]), (5, 3), health)
            self.assertTrue(health["migrated_legacy"])

            base = f"http://127.0.0.1:{self.port}"
            code, trash = http_request("GET", f"{base}/api/trash")
            self.assertEqual(code, 200, trash)
            trash_ids = {item["id"] for item in trash["items"]}
            self.assertEqual(trash_ids, {"legacy-deleted-1", "legacy-ghost-2", "note-archived"})

            code, listing = http_request("GET", f"{base}/api/items")
            self.assertEqual(code, 200)
            active_ids = {item["id"] for item in listing["items"]}
            self.assertIn("legacy-active-1", active_ids)
            self.assertIn("note-welcome", active_ids)

            # Delete an active demo record: list and detail both hide it.
            code, result = http_request("DELETE", f"{base}/api/items/note-meeting")
            self.assertEqual(code, 200, result)
            self.assertTrue(result["changed"])
            code, detail = http_request("GET", f"{base}/api/items/note-meeting")
            self.assertEqual(code, 404)
            code, listing = http_request("GET", f"{base}/api/items")
            self.assertNotIn("note-meeting", {item["id"] for item in listing["items"]})

            # Delete then restore another record: it is immediately back.
            self.assertEqual(http_request("DELETE", f"{base}/api/items/note-backup")[0], 200)
            code, restored = http_request("POST", f"{base}/api/items/note-backup/restore", {})
            self.assertEqual(code, 200, restored)
            self.assertTrue(restored["restored"])
            code, detail = http_request("GET", f"{base}/api/items/note-backup")
            self.assertEqual(code, 200, detail)

            # The legacy delete marker is connected: restore the old
            # deleted record through the new API.
            code, restored_legacy = http_request(
                "POST", f"{base}/api/items/legacy-deleted-1/restore", {}
            )
            self.assertEqual(code, 200, restored_legacy)
            self.assertTrue(restored_legacy["restored"])
            code, detail = http_request("GET", f"{base}/api/items/legacy-deleted-1")
            self.assertEqual(code, 200, detail)

            # Repeated restore must stay idempotent and not change anything.
            code, again = http_request("POST", f"{base}/api/items/legacy-deleted-1/restore", {})
            self.assertEqual(code, 200, again)
            self.assertFalse(again["restored"])

            # CLI state agrees with the HTTP view while the server runs.
            state_proc = subprocess.run(  # noqa: S603
                [sys.executable, "-m", "soft_delete", "state", "--store", str(self.store_dir)],
                cwd=str(REPO_ROOT),
                env=server_environment(),
                capture_output=True,
                text=True,
                timeout=90,
                check=False,
            )
            self.assertEqual(state_proc.returncode, 0, state_proc.stderr)
            cli_status = json.loads(state_proc.stdout)
            self.assertEqual((cli_status["active"], cli_status["deleted"]), (5, 3), cli_status)

            # ---- Restart the service with the same store directory ----
            stop_server(first)
            self.process = None
            self._start(self.log2, seed=True)
            health2 = wait_for_health(self.port)
            self.assertEqual((health2["active"], health2["deleted"]), (5, 3), health2)

            code, detail = http_request("GET", f"{base}/api/items/note-meeting")
            self.assertEqual(code, 404, detail)
            code, detail = http_request("GET", f"{base}/api/items/note-archived")
            self.assertEqual(code, 404, detail)
            code, detail = http_request("GET", f"{base}/api/items/legacy-ghost-2")
            self.assertEqual(code, 404, detail)

            for restored_id in (
                "note-backup",
                "legacy-deleted-1",
                "note-welcome",
                "legacy-active-1",
            ):
                code, detail = http_request("GET", f"{base}/api/items/{restored_id}")
                self.assertEqual(code, 200, f"{restored_id}: {detail}")

            code, trash = http_request("GET", f"{base}/api/trash")
            self.assertEqual(code, 200)
            self.assertEqual(
                {item["id"] for item in trash["items"]},
                {"note-meeting", "note-archived", "legacy-ghost-2"},
            )

            # The restarted server still serves the idempotent restore contract.
            code, restored = http_request("POST", f"{base}/api/items/note-meeting/restore", {})
            self.assertEqual(code, 200, restored)
            self.assertTrue(restored["restored"])
            code, detail = http_request("GET", f"{base}/api/items/note-meeting")
            self.assertEqual(code, 200, detail)
        except AssertionError:
            for log_path in (self.log1, self.log2):
                if log_path.exists():
                    print(f"\n--- {log_path} tail ---\n{log_tail(log_path)}")
            raise
        finally:
            if self.process is not None and self.process.poll() is None:
                stop_server(self.process)
                self.process = None


if __name__ == "__main__":
    unittest.main(verbosity=2)
