"""Exercise the mounted skill and plugin catalog with a synthetic Responses provider."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory, TemporaryFile

import test
from test_resume import session, start


class SkillModel(test.Mock):
    def respond(self, step):
        # Deliberately try the explicit-only skill before loading a visible plugin skill.
        if step in (1, 2):
            item = test.call(f"read-{step}", "", "load_skill")
            name = "private" if step == 1 else "docs:guide"
            item["arguments"] = json.dumps({"name": name})
        else:
            item = test.message("ok")
        self.start()
        self.wfile.write(
            json.dumps({"id": f"resp-{step}", "output": [dict(item, id=f"item-{step}")]}).encode()
        )


def write(root, path, data):
    target = Path(root, path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(data)


def install(root):
    write(
        root,
        "skills/demo/SKILL.md",
        "---\nname: demo\ndescription: Describe: demo actions\n---\nDemo body",
    )
    write(
        root, "skills/private/SKILL.md", "---\ndescription: Explicit only\n---\nExplicit-only body"
    )
    write(
        root, "skills/private/agents/openai.yaml", "policy:\n  allow_implicit_invocation: false\n"
    )
    write(
        root,
        "plugins/docs/.codex-plugin/plugin.json",
        json.dumps(
            {
                "name": "docs",
                "description": "Documentation",
                "version": "1.2.0",
                "skills": ["./library/"],
                "mcpServers": "./ignored.json",
            }
        ),
    )
    write(
        root,
        "plugins/docs/library/guide/SKILL.md",
        "---\nname: guide\ndescription: >\n  Look up\n  docs\n---\nPlugin body",
    )


def catalog(client):
    (row,) = client.rpc("skills/list", {}, "SkillsListResponse")["data"]
    skills = {s["name"]: s for s in row["skills"]}
    assert set(skills) == {"demo", "docs:guide", "private"}
    assert skills["demo"]["description"] == "Describe: demo actions"
    assert skills["docs:guide"]["description"] == "Look up docs"
    assert skills["docs:guide"]["pluginId"] == "docs@wasix"
    result = client.rpc("plugin/list", {}, "PluginListResponse")
    (marketplace,) = result["marketplaces"]
    (plugin,) = marketplace["plugins"]
    assert plugin["id"] == "docs@wasix" and plugin["enabled"] and plugin["installed"]
    assert plugin["localVersion"] == "1.2.0"
    assert client.rpc("plugin/installed", {}, "PluginInstalledResponse")["marketplaces"] == [
        marketplace
    ]
    query = {"marketplacePath": marketplace["path"], "pluginName": "docs"}
    detail = client.rpc("plugin/read", query, "PluginReadResponse")["plugin"]
    assert detail["summary"] == plugin and detail["skills"][0]["name"] == "docs:guide"
    assert detail["mcpServers"] == [] and detail["hooks"] == []
    assert "Plugin body" not in json.dumps(detail)
    assert client.rpc("plugin/read", {**query, "marketplacePath": "/data"}) == -32602
    return skills


def check(server, root, volume, trace):
    server.RequestHandlerClass = SkillModel
    with (
        test.host(server, volume, extensions=root, hook_trace=trace) as url,
        session(url) as client,
    ):
        skills = catalog(client)
        tid = start(client)
        explicit = {"type": "skill", "name": "private", "path": skills["private"]["path"]}
        plugin = {"type": "mention", "name": "docs", "path": "plugin://docs@wasix"}
        for invalid in [
            {**explicit, "path": "/data/record"},
            {**explicit, "name": "demo"},
            {**plugin, "path": "plugin://docs@other"},
        ]:
            assert client.rpc("turn/start", {"threadId": tid, "input": [invalid]}) == -32602
        assert not server.samples
        parts = [{"type": "text", "text": "Read the guide", "text_elements": []}, plugin]
        client.rpc("turn/start", {"threadId": tid, "input": parts}, "TurnStartResponse")
        while True:
            event = client.receive()
            test.validator(test.NOTIFICATIONS[event["method"]]).validate(event["params"])
            if event["method"] == "turn/completed":
                assert event["params"]["turn"]["status"] == "completed"
                break
        first, denied, loaded = server.samples
        (tool,) = [t for t in first["tools"] if t["name"] == "load_skill"]
        assert tool["parameters"]["properties"]["name"]["enum"] == ["demo", "docs:guide"]
        assert "docs@wasix" in json.dumps(first["input"])
        assert "Explicit-only body" not in json.dumps(denied)
        assert "Plugin body" not in json.dumps(denied)
        assert "Plugin body" in json.dumps(loaded["input"][-1])
        # Catalog is immutable for the lifetime of this process.
        write(root, "skills/private/SKILL.md", "replacement")
        client.rpc("turn/start", {"threadId": tid, "input": [explicit]}, "TurnStartResponse")
        while True:
            event = client.receive()
            if event["method"] == "turn/completed":
                assert event["params"]["turn"]["status"] == "completed"
                break
        assert "Explicit-only body" in json.dumps(server.samples[-1]["input"][-1])
        assert all(m["method"] != "tools/call" for m in server.mcp_requests)
    with test.host(server, volume) as url, session(url) as client:
        assert client.rpc("skills/list", {}, "SkillsListResponse")["data"][0]["skills"] == []
        turns = client.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")["thread"][
            "turns"
        ]
        assert turns[0]["items"][0]["content"] == parts
        assert turns[1]["items"][0]["content"] == [explicit]
        assert "Explicit-only body" not in json.dumps(turns)
    trace.seek(0)
    assert b"Explicit-only body" not in trace.read()


if __name__ == "__main__":
    with (
        test.fixture() as server,
        TemporaryDirectory() as root,
        TemporaryDirectory() as volume,
        TemporaryFile() as trace,
    ):
        install(root)
        check(server, root, volume, trace)
    print("Wasmer mounted plugins, skill loading, explicit policy and restart checks passed")
