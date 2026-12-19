"""Exercise direct and model-selected skill scripts through the real WASIX guest."""

import json
from tempfile import TemporaryDirectory

import test
from test_extensions import change, install, raw_rpc, write
from test_resume import session, start

TOOL = "run_skill_script"
LIST = "skills/scripts/list"
RUN = "skills/scripts/run"
ARGS = {"name": "docs:guide", "script": "echo.ts", "arguments": {"text": "hello"}}
PRIVATE = {"name": "private", "script": "hidden.js", "arguments": {}}


class ScriptModel(test.Mock):
    def respond(self, step):
        if step in (1, 2, 4, 6):
            item = test.call(f"script-{step}", "", TOOL)
            item["arguments"] = json.dumps(ARGS if step == 2 else PRIVATE)
        else:
            item = test.message("done")
        self.start()
        self.wfile.write(
            json.dumps(
                {"id": f"resp-{step}", "output": [dict(item, id=f"item-{step}")]}
            ).encode()
        )


def run_turn(client, tid, item):
    client.rpc("turn/start", {"threadId": tid, "input": [item]}, "TurnStartResponse")
    while True:
        event = client.receive()
        test.validator(test.NOTIFICATIONS[event["method"]]).validate(event["params"])
        if event["method"] == "turn/completed":
            turn = event["params"]["turn"]
            assert turn["status"] == "completed"
            return turn["items"]


def check(server, root):
    server.RequestHandlerClass = ScriptModel
    install(root)
    write(root, "skills/private/scripts/hidden.js", "console.log('explicit only')")
    write(root, "skills/demo/scripts/ignored.sh", "echo never")
    write(
        root,
        "plugins/docs/library/guide/scripts/echo.ts",
        """
        const text: string = skillArgs.text;
        const result = await mcp.callTool("host", "mcp__remote__echo", {text});
        console.log(JSON.stringify([result.content[0].text, typeof codex]));
        """,
    )
    for env in [{}, {"CODEX_QUICKJS": "0", "CODEX_SKILL_SCRIPTS": "1"}]:
        with test.host(server, extensions=root, extra_env=env) as url, session(url) as client:
            assert raw_rpc(client, LIST, {}) == {"scripts": {}}
            tid = start(client, expect_ephemeral=True)
            assert client.rpc(RUN, {"threadId": tid, **ARGS}) == -32602

    env = {"CODEX_SKILL_SCRIPTS": "1", "CODEX_EXTENSION_MANAGEMENT": "1"}
    with test.host(server, extensions=root, extra_env=env) as url:
        # Disabling the owning skill withdraws scripts on already-open sockets.
        with session(url) as client:
            tid = start(client, expect_ephemeral=True)
            assert "docs:guide" in raw_rpc(client, LIST, {})["scripts"]
            with session(url) as admin:
                edit = {"name": "docs:guide", "enabled": False}
                updated = change(admin, "skills/config/write", edit, "SkillsConfigWriteResponse")
                assert not updated["effectiveEnabled"]
            assert "docs:guide" not in raw_rpc(client, LIST, {})["scripts"]
            assert client.rpc(RUN, {"threadId": tid, **ARGS}) == -32602

    env = {"CODEX_SKILL_SCRIPTS": "1", "CODEX_QUICKJS_PIPE": "1"}
    with test.host(server, extensions=root, extra_env=env) as url, session(url) as client:
        assert raw_rpc(client, LIST, {}) == {
            "scripts": {"docs:guide": ["echo.ts"], "private": ["hidden.js"]}
        }
        assert client.rpc(RUN, {"threadId": "unknown", **ARGS}) == -32602
        tid = start(client, expect_ephemeral=True)
        values = {"threadId": tid, **ARGS}
        for invalid in [
            {"script": "../echo.ts"},
            {"script": "/data/file.js"},
            {"name": "demo", "script": "ignored.sh"},
            {"arguments": []},
            {"code": "console.log(1)"},
        ]:
            assert client.rpc(RUN, {**values, **invalid}) == -32602
        private = raw_rpc(client, RUN, {"threadId": tid, **PRIVATE})
        assert private["output"].strip() == "explicit only"
        data = {"text": '"); throw Error("unquoted"); //\n` ${1} " 🍀'}
        result = raw_rpc(client, RUN, {**values, "arguments": data})
        assert json.loads(result["output"]) == [data["text"], "undefined"]
        oversized = raw_rpc(client, RUN, {**values, "arguments": {"text": "x" * 33000}})
        assert "32 KiB" in oversized["error"]
        assert not server.samples

        prompt = {"type": "text", "text": "Use the script"}
        items = run_turn(client, tid, prompt)
        host = [item for item in items if item["type"] == "dynamicToolCall"]
        assert [(i["tool"], i["success"]) for i in host] == [(TOOL, False), (TOOL, True)]
        (nested,) = [i for i in items if i["type"] == "mcpToolCall"]
        assert nested["arguments"] == ARGS["arguments"] and nested["status"] == "completed"
        first, denied, invoked = server.samples
        (spec,) = [tool for tool in first["tools"] if tool["name"] == TOOL]
        assert "echo.ts" in spec["description"] and "private" not in json.dumps(spec)
        assert "explicit only" not in json.dumps(denied)
        output = json.loads(invoked["input"][-1]["output"])["output"]
        assert json.loads(output) == ["hello", "undefined"]
        explicit = {
            "type": "skill",
            "name": "private",
            "path": "/extensions/skills/private/SKILL.md",
        }
        run_turn(client, tid, explicit)
        run_turn(client, tid, prompt)
        selected, success, following, denied = server.samples[3:]
        assert "hidden.js" in json.dumps(selected["tools"])
        assert "explicit only" in success["input"][-1]["output"]
        assert "hidden.js" not in json.dumps(following["tools"])
        assert "error" in json.loads(denied["input"][-1]["output"])
        assert [
            req["params"]["arguments"]
            for req in server.mcp_requests
            if req["method"] == "tools/call"
        ] == [data, ARGS["arguments"]]


if __name__ == "__main__":
    with test.fixture() as server, TemporaryDirectory() as root:
        check(server, root)
    print("WASIX executable skills, MCP bridge, explicit-only access and script limits passed")
