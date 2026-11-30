"""Local HTTP simulator used by the demo and tests, never a real TickTick account."""

import copy
import json

import httpx


class FakeTickTick:
    def __init__(self):
        self.tasks = {}
        self.calls = []
        self.requests = []
        self.lose_create = False
        self.lose_update = False
        self.hide_tasks = False

    def __call__(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        self.requests.append((copy.deepcopy(body), dict(request.headers)))
        if body["method"] == "notifications/initialized":
            return httpx.Response(202)
        if body["method"] == "initialize":
            result = {
                "protocolVersion": "2025-03-26",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "local-simulator", "version": "1"},
            }
        elif body["method"] == "tools/call":
            name = body["params"]["name"]
            args = body["params"]["arguments"]
            self.calls.append((name, copy.deepcopy(args)))
            if name == "filter_tasks":
                filters = args["filter"]
                value = (
                    []
                    if self.hide_tasks
                    else [
                        copy.deepcopy(t)
                        for t in self.tasks.values()
                        if t["projectId"] in filters["projectIds"]
                        and t["status"] in filters["status"]
                    ]
                )
            elif name == "get_task_by_id":
                value = copy.deepcopy(self.tasks.get(args["task_id"], {"error": "not found"}))
            elif name == "create_task":
                value = copy.deepcopy(dict(args["task"], status=0))
                self.tasks[value["id"]] = value
                if self.lose_create:
                    self.lose_create = False
                    raise httpx.ReadTimeout("Simulated lost create response", request=request)
            elif name == "update_task":
                self.tasks[args["task_id"]].update(copy.deepcopy(args["task"]))
                value = self.tasks[args["task_id"]]
                if self.lose_update:
                    self.lose_update = False
                    raise httpx.ReadTimeout("Simulated lost update response", request=request)
            else:
                raise AssertionError("Unexpected tool in simulator: " + name)
            result = {"structuredContent": {"result": value}}
        else:
            raise AssertionError("Unexpected RPC method: " + body["method"])
        return httpx.Response(
            200,
            json={"jsonrpc": "2.0", "id": body["id"], "result": result},
            headers={"Mcp-Session-Id": "demo-session"},
        )
