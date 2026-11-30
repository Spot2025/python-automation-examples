"""Run the extracted task synchronizer against a local HTTP simulator."""

import argparse
import asyncio
import json
import tempfile
from collections import Counter
from importlib.resources import files
from pathlib import Path

import httpx

from .fake_ticktick import FakeTickTick
from .sync_support import Failure, SyncStore
from .task_sync import TaskSync
from .ticktick_client import TickTick


async def run_demo(output_dir: Path) -> dict:
    output_dir.mkdir(parents=True, exist_ok=True)
    run_dir = Path(tempfile.mkdtemp(prefix="curator-sync-", dir=output_dir))
    events = json.loads(
        files("automation_examples").joinpath("fixtures/deadline-events.json").read_text()
    )
    remote = FakeTickTick()
    cfg = {"ticktick": {"enabled": True, "project_id": "demo-project"}}
    store = SyncStore(run_dir / "sync.sqlite3")
    steps = []

    def record(stage, outcome):
        steps.append({"stage": stage, "outcome": outcome})
        print(f"{stage}: {outcome}")

    try:
        async with httpx.AsyncClient(
            base_url="https://ticktick-demo.example/",
            transport=httpx.MockTransport(remote),
            timeout=15,
            trust_env=False,
            headers={"Accept": "application/json, text/event-stream"},
        ) as http:
            sync = TaskSync(TickTick(http), cfg, store)
            remote.lose_create = True
            try:
                await sync.upsert("source-101", events[0])
            except Failure as error:
                if not error.ambiguous or error.code != "network":
                    raise
                record("lost_create_response", str(error))

            # The service keeps its state while the client journal is reopened.
            store.close()
            store = SyncStore(run_dir / "sync.sqlite3")
            sync = TaskSync(TickTick(http), cfg, store)
            result = await sync.upsert("source-101", events[0])
            record("after_database_reopen", result["status"])
            record("same_event_again", (await sync.upsert("replay-101", events[0]))["status"])

            task = remote.tasks[result["task_id"]]
            task["title"] = "Моё название отчёта"
            task["content"] += "\nМоя заметка: проверить итоговые суммы."
            task["priority"] = 5
            record("new_deadline", (await sync.upsert("source-102", events[1]))["status"])
            older = dict(events[0], source_url="https://example.org/messages/103")
            record("late_old_event", (await sync.upsert("source-103", older))["status"])

            task["dueDate"] = "2099-11-25T00:00:00+03:00"
            conflict = dict(events[1], due="2099-11-23", sent_at="2099-11-12T09:00:00+03:00")
            try:
                await sync.upsert("source-104", conflict)
            except Failure as error:
                if error.code != "content_conflict":
                    raise
                record("manual_deadline_change", str(error))

            task["status"] = 2
            closed_update = dict(events[1], due="2099-11-24", sent_at="2099-11-13T09:00:00+03:00")
            record("completed_task", (await sync.upsert("source-105", closed_update))["status"])
            counts = Counter(name for name, _ in remote.calls)
            summary = {
                "steps": steps,
                "source_events": events,
                "task_count": len(remote.tasks),
                "create_calls": counts["create_task"],
                "update_calls": counts["update_task"],
                "manual_notes_preserved": "Моя заметка:" in task["content"],
                "manual_title_preserved": task["title"] == "Моё название отчёта",
                "manual_deadline_preserved": task["dueDate"] == "2099-11-25T00:00:00+03:00",
                "task_kept_closed": task["status"] == 2,
                "tasks": list(remote.tasks.values()),
                "tool_calls": [
                    {"tool": name, "arguments": arguments} for name, arguments in remote.calls
                ],
            }
            (run_dir / "result.json").write_text(
                json.dumps(summary, ensure_ascii=False, indent=2) + "\n"
            )
            print(
                f"Tasks: {summary['task_count']}; create calls: {summary['create_calls']}; update calls: {summary['update_calls']}"
            )
            print(f"Result and journal: {run_dir}")
            return summary
    finally:
        store.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path("out"))
    args = parser.parse_args(argv)
    asyncio.run(run_demo(args.output_dir))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
