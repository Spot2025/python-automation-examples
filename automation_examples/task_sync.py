"""TaskSync extracted from a personal curator; see docs/curator-sync.md for adaptations."""

import json
import re
import time
import uuid
from datetime import datetime, date, time as day_time
from zoneinfo import ZoneInfo
from .sync_support import Failure, dumps

MOSCOW = ZoneInfo("Europe/Moscow")


def unwrap(data):
    return data["result"] if isinstance(data, dict) and "result" in data else data


def due_time(item):
    if item["all_day"]:
        return datetime.combine(date.fromisoformat(item["due"]), day_time(), MOSCOW)
    return datetime.fromisoformat(item["due"].replace("Z", "+00:00"))


def same_dates(task, desired):
    if bool(task.get("isAllDay")) != bool(desired.get("isAllDay")):
        return False
    for key in ("startDate", "dueDate"):
        a, b = task.get(key), desired.get(key)
        if not a or not b:
            if a != b:
                return False
        else:
            try:
                if datetime.fromisoformat(a.replace("Z", "+00:00")) != datetime.fromisoformat(
                    b.replace("Z", "+00:00")
                ):
                    return False
            except (ValueError, AttributeError):
                return False
    return True


def validate_item(item):
    """Only normalized, explicitly selected source records enter this example."""
    required = ("task_key", "title", "due", "source_url", "source_quote", "sent_at")
    if not isinstance(item, dict) or any(
        not isinstance(item.get(k), str) or not item[k].strip() for k in required
    ):
        raise ValueError("Expected non-empty normalized task fields")
    if type(item.get("all_day")) is not bool:
        raise ValueError("all_day must be a boolean")
    sent = datetime.fromisoformat(item["sent_at"].replace("Z", "+00:00"))
    if sent.tzinfo is None:
        raise ValueError("sent_at must include a timezone")
    if item["all_day"]:
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", item["due"]):
            raise ValueError("All-day deadline must be YYYY-MM-DD")
        date.fromisoformat(item["due"])
    else:
        due = datetime.fromisoformat(item["due"].replace("Z", "+00:00"))
        if due.tzinfo is None:
            raise ValueError("Timed deadline must include a timezone")


class TaskSync:
    def __init__(self, client, cfg, store):
        self.client, self.cfg, self.store = client, cfg, store

    def save(self, key, task_id, project, state, data):
        self.store.db.execute(
            "INSERT INTO task_links VALUES(?,?,?,?,?,?) ON CONFLICT(task_key) DO UPDATE SET task_id=excluded.task_id,project_id=excluded.project_id,state=excluded.state,data=excluded.data,updated=excluded.updated",
            (key, task_id, project, state, dumps(data), time.time()),
        )

    async def fetch(self, task_id):
        task = unwrap(await self.client.call("get_task_by_id", {"task_id": task_id}))
        if not isinstance(task, dict) or task.get("error") or task.get("id") != task_id:
            raise Failure("ticktick", "task_missing")
        return task

    async def upsert(self, job, item):
        validate_item(item)
        if not self.cfg.get("ticktick", {}).get("enabled"):
            return {"status": "skipped_policy"}
        project = self.cfg["ticktick"].get("project_id")
        if not project:
            raise Failure("ticktick", "project_not_configured")
        op = self.store.op(job, "ticktick", item)
        if op["status"] == "done":
            return {"status": "already_done", "task_id": op["remote_id"]}
        key = item["task_key"]
        row = self.store.db.execute("SELECT * FROM task_links WHERE task_key=?", (key,)).fetchone()
        previous = json.loads(row["data"]) if row else {}
        if row and row["project_id"] != project:
            raise Failure("ticktick", "project_changed")
        due = due_time(item)
        past = (
            due.date() < datetime.now(MOSCOW).date()
            if item["all_day"]
            else due < datetime.now(MOSCOW)
        )
        if not row and past:
            self.store.op_state(op["id"], "done")
            return {"status": "skipped_past"}
        if previous.get("sent_at") and datetime.fromisoformat(
            item["sent_at"].replace("Z", "+00:00")
        ) < datetime.fromisoformat(previous["sent_at"].replace("Z", "+00:00")):
            self.store.op_state(op["id"], "done", row["task_id"])
            return {"status": "skipped_older_source", "task_id": row["task_id"]}
        title = item["title"]
        block = (
            f"Срок: {item['due']}\nИсточник: {item['source_url']}\nЦитата: {item['source_quote']}"
        )
        desired = {
            "projectId": project,
            "startDate": due.isoformat(),
            "dueDate": due.isoformat(),
            "timeZone": "Europe/Moscow",
            "isAllDay": item["all_day"],
        }
        current = None
        if row and row["state"] == "linked":
            current = await self.fetch(row["task_id"])
        else:
            # Search both active and closed tasks before creation/reconciliation.
            data = unwrap(
                await self.client.call(
                    "filter_tasks", {"filter": {"projectIds": [project], "status": [0, 2, -1]}}
                )
            )
            if not isinstance(data, list) or len(data) > 3000:
                raise Failure("ticktick", "incomplete_task_list")
            candidates = [
                t
                for t in data
                if (row and t.get("id") == row["task_id"])
                or (t.get("title") == title and block in (t.get("content") or ""))
            ]
            if len(candidates) > 1:
                raise Failure("ticktick", "duplicate_candidates")
            if candidates:
                current = candidates[0]
            elif (row and row["state"] == "inflight") or op["status"] == "inflight":
                raise Failure("ticktick", "uncertain_create")
            elif any(
                re.sub(r"\W+", "", t.get("title", "").casefold())
                == re.sub(r"\W+", "", title.casefold())
                for t in data
            ):
                raise Failure("ticktick", "similar_existing_task")
        if current:
            if current.get("projectId") != project:
                raise Failure("ticktick", "task_scope_changed")
            if current.get("status") in (2, -1):
                self.save(key, current["id"], project, "linked", dict(previous, closed=True))
                self.store.op_state(op["id"], "done", current["id"])
                return {"status": "kept_closed", "task_id": current["id"]}
            if same_dates(current, desired) and block in (current.get("content") or ""):
                self.save(
                    key,
                    current["id"],
                    project,
                    "linked",
                    {"item": item, "snapshot": current, "block": block, "sent_at": item["sent_at"]},
                )
                self.store.op_state(op["id"], "done", current["id"])
                return {"status": "unchanged", "task_id": current["id"]}
            snapshot = previous.get("snapshot", {})
            old_block = previous.get("block", "")
            if (
                not snapshot
                or not same_dates(current, snapshot)
                or not old_block
                or (current.get("content") or "").count(old_block) != 1
            ):
                raise Failure("ticktick", "content_conflict")
            content = current["content"].replace(old_block, block, 1)
            update = dict(desired, id=current["id"], content=content)
            if current.get("etag"):
                update["etag"] = current["etag"]
            self.store.op_state(op["id"], "inflight")
            await self.client.call(
                "update_task",
                {"task_id": current["id"], "task": update, "client_timezone": "Europe/Moscow"},
            )
            task_id = current["id"]
            status = "updated"
        else:
            task_id = row["task_id"] if row else uuid.uuid4().hex[:24]
            self.save(key, task_id, project, "inflight", {"item": item})
            self.store.op_state(op["id"], "inflight")
            try:
                created = unwrap(
                    await self.client.call(
                        "create_task",
                        {
                            "task": dict(
                                desired, id=task_id, title=title, content=block, kind="TEXT"
                            ),
                            "client_timezone": "Europe/Moscow",
                        },
                    )
                )
            except Failure as error:
                if not error.ambiguous:
                    self.save(key, task_id, project, "planned", {"item": item})
                    self.store.op_state(op["id"], "planned")
                raise
            if not isinstance(created, dict) or not created.get("id"):
                raise Failure("ticktick", "write_not_verified", ambiguous=True)
            task_id = created["id"]
            status = "created"
            self.save(key, task_id, project, "inflight", {"item": item})
        verified = await self.fetch(task_id)
        if (
            verified.get("projectId") != project
            or not same_dates(verified, desired)
            or block not in (verified.get("content") or "")
        ):
            raise Failure("ticktick", "write_not_verified")
        self.save(
            key,
            task_id,
            project,
            "linked",
            {"item": item, "snapshot": verified, "block": block, "sent_at": item["sent_at"]},
        )
        self.store.op_state(op["id"], "done", task_id)
        return {"status": status, "task_id": task_id}
