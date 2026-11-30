import contextlib
import copy
import io
import json
import tempfile
import unittest
from importlib.resources import files
from pathlib import Path

import httpx

from automation_examples.curator_demo import run_demo
from automation_examples.fake_ticktick import FakeTickTick
from automation_examples.sync_support import Failure, SyncStore
from automation_examples.task_sync import TaskSync, same_dates
from automation_examples.ticktick_client import TickTick


class TaskSyncTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "sync.sqlite3"
        self.store = SyncStore(self.path)
        self.remote = FakeTickTick()
        self.http = httpx.AsyncClient(
            base_url="https://ticktick-demo.example/", transport=httpx.MockTransport(self.remote)
        )
        self.client = TickTick(self.http)
        self.cfg = {"ticktick": {"enabled": True, "project_id": "demo-project"}}
        self.sync = TaskSync(self.client, self.cfg, self.store)
        self.first, self.changed = json.loads(
            files("automation_examples").joinpath("fixtures/deadline-events.json").read_text()
        )

    async def asyncTearDown(self):
        await self.http.aclose()
        self.store.close()
        self.tmp.cleanup()

    def count(self, name):
        return sum(tool == name for tool, _ in self.remote.calls)

    async def create(self):
        result = await self.sync.upsert("first", self.first)
        return self.remote.tasks[result["task_id"]]

    async def test_create_replay_and_date_only(self):
        task = await self.create()
        result = await self.sync.upsert("same-source-again", self.first)
        self.assertEqual(result["status"], "already_done")
        self.assertEqual(result["task_id"], task["id"])
        self.assertEqual(self.count("create_task"), 1)
        self.assertTrue(task["isAllDay"])
        self.assertEqual(task["dueDate"], "2099-11-20T00:00:00+03:00")

    async def test_lost_create_reconciles_after_database_reopen(self):
        self.remote.lose_create = True
        with self.assertRaises(Failure) as raised:
            await self.sync.upsert("first", self.first)
        self.assertTrue(raised.exception.ambiguous)
        self.store.close()
        self.store = SyncStore(self.path)
        self.sync = TaskSync(TickTick(self.http), self.cfg, self.store)
        result = await self.sync.upsert("reopened", self.first)
        self.assertEqual(result["status"], "unchanged")
        self.assertEqual(self.count("create_task"), 1)
        self.assertEqual(len(self.remote.tasks), 1)

    async def test_unknown_create_requires_review_and_does_not_retry_write(self):
        self.remote.lose_create = True
        with self.assertRaises(Failure):
            await self.sync.upsert("first", self.first)
        self.remote.hide_tasks = True
        with self.assertRaisesRegex(Failure, "uncertain_create"):
            await self.sync.upsert("retry", self.first)
        self.assertEqual(self.count("create_task"), 1)

    async def test_lost_create_can_reconcile_a_task_already_closed_by_owner(self):
        self.remote.lose_create = True
        with self.assertRaises(Failure):
            await self.sync.upsert("first", self.first)
        task = next(iter(self.remote.tasks.values()))
        task["status"] = 2
        result = await self.sync.upsert("retry", self.first)
        self.assertEqual(result["status"], "kept_closed")
        self.assertEqual(self.count("create_task"), 1)
        self.assertEqual(self.count("update_task"), 0)

    async def test_deadline_change_preserves_owner_title_notes_and_priority(self):
        task = await self.create()
        task["title"] = "Моё название"
        task["content"] += "\nМоя заметка"
        task["priority"] = 5
        result = await self.sync.upsert("new-source", self.changed)
        self.assertEqual(result["status"], "updated")
        self.assertEqual(result["task_id"], task["id"])
        self.assertEqual(task["dueDate"], "2099-11-22T00:00:00+03:00")
        self.assertEqual(task["title"], "Моё название")
        self.assertIn("Моя заметка", task["content"])
        self.assertEqual(task["priority"], 5)

    async def test_manual_date_change_blocks_update(self):
        task = await self.create()
        task["dueDate"] = "2099-11-25T00:00:00+03:00"
        with self.assertRaisesRegex(Failure, "content_conflict"):
            await self.sync.upsert("new-source", self.changed)
        self.assertEqual(self.count("update_task"), 0)
        self.assertEqual(task["dueDate"], "2099-11-25T00:00:00+03:00")

    async def test_manually_changed_owned_block_is_not_overwritten(self):
        task = await self.create()
        task["content"] = "Переписано вручную"
        with self.assertRaisesRegex(Failure, "content_conflict"):
            await self.sync.upsert("new-source", self.changed)
        self.assertEqual(task["content"], "Переписано вручную")
        self.assertEqual(self.count("update_task"), 0)

    async def test_completed_task_is_not_reopened(self):
        task = await self.create()
        task["status"] = 2
        result = await self.sync.upsert("new-source", self.changed)
        self.assertEqual(result["status"], "kept_closed")
        self.assertEqual(task["status"], 2)
        self.assertEqual(self.count("update_task"), 0)

    async def test_lost_update_reconciles_and_old_source_does_not_rewind(self):
        task = await self.create()
        self.remote.lose_update = True
        with self.assertRaises(Failure):
            await self.sync.upsert("new-source", self.changed)
        self.assertEqual((await self.sync.upsert("retry", self.changed))["status"], "unchanged")
        older = dict(self.first, source_url="https://example.org/messages/103")
        self.assertEqual((await self.sync.upsert("old", older))["status"], "skipped_older_source")
        self.assertEqual(task["dueDate"], "2099-11-22T00:00:00+03:00")
        self.assertEqual(self.count("update_task"), 1)

    async def test_similar_existing_task_blocks_new_creation(self):
        self.remote.tasks["existing"] = {
            "id": "existing",
            "title": self.first["title"],
            "content": "User-created task",
            "status": 0,
            "projectId": "demo-project",
        }
        with self.assertRaisesRegex(Failure, "similar_existing_task"):
            await self.sync.upsert("first", self.first)
        self.assertEqual(self.count("create_task"), 0)

    async def test_multiple_candidates_require_review(self):
        self.remote.lose_create = True
        with self.assertRaises(Failure):
            await self.sync.upsert("first", self.first)
        task = copy.deepcopy(next(iter(self.remote.tasks.values())))
        task["id"] = "duplicate"
        self.remote.tasks["duplicate"] = task
        with self.assertRaisesRegex(Failure, "duplicate_candidates"):
            await self.sync.upsert("retry", self.first)
        self.assertEqual(self.count("create_task"), 1)

    async def test_changed_project_and_remote_scope_block_writes(self):
        task = await self.create()
        self.cfg["ticktick"]["project_id"] = "other-project"
        with self.assertRaisesRegex(Failure, "project_changed"):
            await self.sync.upsert("new-source", self.changed)
        self.cfg["ticktick"]["project_id"] = "demo-project"
        task["projectId"] = "other-project"
        with self.assertRaisesRegex(Failure, "task_scope_changed"):
            await self.sync.upsert("new-source", self.changed)
        self.assertEqual(self.count("update_task"), 0)

    async def test_invalid_disabled_and_past_inputs_do_not_write(self):
        for bad in [
            dict(self.first, sent_at="2099-11-10T09:00:00"),
            dict(self.first, due="2099-02-30"),
            dict(self.first, all_day="yes"),
            dict(self.first, title=""),
        ]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                await self.sync.upsert("bad", bad)
        self.assertEqual(
            (await self.sync.upsert("past", dict(self.first, due="2000-01-01")))["status"],
            "skipped_past",
        )
        self.cfg["ticktick"]["enabled"] = False
        self.assertEqual(
            (await self.sync.upsert("disabled", self.first))["status"], "skipped_policy"
        )
        self.assertEqual(self.remote.calls, [])

    async def test_same_instant_with_different_offset_is_equal(self):
        first = {"isAllDay": False, "dueDate": "2099-11-20T10:00:00+03:00"}
        other = {"isAllDay": False, "dueDate": "2099-11-20T07:00:00Z"}
        self.assertTrue(same_dates(first, other))
        self.assertFalse(same_dates(first, dict(other, isAllDay=True)))

    async def test_full_demo_emits_inspectable_artifacts(self):
        with contextlib.redirect_stdout(io.StringIO()):
            result = await run_demo(Path(self.tmp.name) / "demo")
        self.assertEqual(
            (result["task_count"], result["create_calls"], result["update_calls"]), (1, 1, 1)
        )
        self.assertTrue(result["manual_notes_preserved"])
        self.assertTrue(result["manual_title_preserved"])
        self.assertTrue(result["manual_deadline_preserved"])
        self.assertTrue(result["task_kept_closed"])
        self.assertEqual(len(result["steps"]), 7)
        self.assertEqual(len(list(Path(self.tmp.name).glob("demo/curator-sync-*/result.json"))), 1)


class TransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_session_reused_and_unapproved_tool_never_sent(self):
        remote = FakeTickTick()
        async with httpx.AsyncClient(
            base_url="https://ticktick-demo.example/", transport=httpx.MockTransport(remote)
        ) as http:
            client = TickTick(http)
            with self.assertRaisesRegex(Failure, "ticktick_tool_denied"):
                await client.call("delete_task")
            self.assertEqual(remote.requests, [])
            args = {"filter": {"projectIds": ["demo-project"], "status": [0, 2, -1]}}
            await client.call("filter_tasks", args)
            await client.call("filter_tasks", args)
        methods = [body["method"] for body, _ in remote.requests]
        self.assertEqual(methods.count("initialize"), 1)
        self.assertEqual(remote.requests[-1][1]["mcp-session-id"], "demo-session")

    async def test_sse_text_result_is_decoded(self):
        def respond(request):
            body = json.loads(request.content)
            answer = {
                "jsonrpc": "2.0",
                "id": body["id"],
                "result": {"content": [{"type": "text", "text": '{"result": []}'}]},
            }
            return httpx.Response(
                200,
                text="event: message\ndata: " + json.dumps(answer) + "\n\n",
                headers={"Content-Type": "text/event-stream"},
            )

        async with httpx.AsyncClient(
            base_url="https://ticktick-demo.example/", transport=httpx.MockTransport(respond)
        ) as http:
            client = TickTick(http)
            client.ready = True
            self.assertEqual(await client.call("filter_tasks", {}), {"result": []})

    async def test_bad_write_response_is_ambiguous_and_not_retried(self):
        calls = []

        def respond(request):
            calls.append(request)
            return httpx.Response(200, text="not JSON")

        async with httpx.AsyncClient(
            base_url="https://ticktick-demo.example/", transport=httpx.MockTransport(respond)
        ) as http:
            client = TickTick(http)
            client.ready = True
            with self.assertRaises(Failure) as raised:
                await client.call("create_task", {})
        self.assertTrue(raised.exception.ambiguous)
        self.assertEqual(len(calls), 1)


if __name__ == "__main__":
    unittest.main()
