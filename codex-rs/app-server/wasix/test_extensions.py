"""Exercise the mounted skill and plugin catalog with a synthetic Responses provider."""

import json
import re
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


def mounted(client):
    query = {"names": ["plugins"]}
    reply = client.rpc("experimentalFeature/list", query, "ExperimentalFeatureListResponse")
    (plugins,) = reply["data"]
    return plugins["enabled"]


def catalog(client):
    assert mounted(client)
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
    params = {
        "remoteMarketplaceName": "wasix",
        "remotePluginId": plugin["id"],
        "skillName": "docs:guide",
    }
    result = client.rpc("plugin/skill/read", params, "PluginSkillReadResponse")
    assert result["contents"].startswith("---") and result["contents"].endswith("Plugin body")
    assert client.rpc("plugin/skill/read", {**params, "skillName": "../private"}) == -32602
    assert client.rpc("plugin/skill/read", {**params, "remoteMarketplaceName": "other"}) == -32602
    missing = {**params, "skillName": "unknown"}
    result = client.rpc("plugin/skill/read", missing, "PluginSkillReadResponse")
    assert result == {"contents": None}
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
        assert not {"register_skill", "edit_skill"} & {t["name"] for t in first["tools"]}
        (tool,) = [t for t in first["tools"] if t["name"] == "load_skill"]
        assert tool["parameters"]["properties"]["name"]["enum"] == ["demo", "docs:guide"]
        assert "docs@wasix" in json.dumps(first["input"])
        assert "Explicit-only body" not in json.dumps(denied)
        assert "Plugin body" not in json.dumps(denied)
        assert "Plugin body" in json.dumps(loaded["input"][-1])
        # A read-only catalog keeps its startup snapshot.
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
        assert not mounted(client)
        assert client.rpc("skills/list", {}, "SkillsListResponse")["data"][0]["skills"] == []
        turns = client.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")["thread"][
            "turns"
        ]
        assert turns[0]["items"][0]["content"] == parts
        assert turns[1]["items"][0]["content"] == [explicit]
        assert "Explicit-only body" not in json.dumps(turns)
    trace.seek(0)
    assert b"Explicit-only body" not in trace.read()


def plugin_hook(server, root):
    manifest = {
        "name": "policy",
        "wasixHooks": {"instructions": "Use metric units", "denyTools": [test.MODEL_TOOL]},
    }
    write(root, "plugins/policy/.codex-plugin/plugin.json", json.dumps(manifest))
    env = {"CODEX_EXTENSIONS_DIR": "/extensions"}
    with test.host(server, extensions=root, extra_env=env) as url, session(url) as client:
        detail = client.rpc("plugin/read", {"pluginName": "policy"}, "PluginReadResponse")
        assert {hook["key"] for hook in detail["plugin"]["hooks"]} == {"instructions", "denyTools"}
        (row,) = client.rpc("hooks/list", {}, "HooksListResponse")["data"]
        (hook,) = row["hooks"]
        assert hook["pluginId"] == "policy@wasix" and hook["handlerType"] == "prompt"
        assert hook["eventName"] == "preModelRequest" and hook["enabled"]
        package = Path(detail["plugin"]["summary"]["source"]["path"])
        assert hook["sourcePath"] == str(package / ".codex-plugin/plugin.json")
        assert any("denyTools" in warning for warning in row["warnings"])
        assert "Use metric units" not in json.dumps(row)
        assert client.rpc("hooks/list", {"cwds": ["/data"]}) == -32602
        tid = start(client, expect_ephemeral=True)
        params = {"threadId": tid, "input": [{"type": "text", "text": "Use echo"}]}
        client.rpc("turn/start", params, "TurnStartResponse")
        while True:
            event = client.receive()
            if event["method"] == "turn/completed":
                break
        assert "Use metric units" in json.dumps(server.samples[0])
        assert all(m["method"] != "tools/call" for m in server.mcp_requests)


def raw_rpc(client, method, params):
    request_id = client.send(method, params)
    reply = client.receive()
    assert reply.get("id") == request_id and "result" in reply, reply
    return reply["result"]


def change(client, method, params, schema=None):
    if schema:
        result = client.rpc(method, params, schema)
    else:
        result = raw_rpc(client, method, params)
    notice = client.receive()
    assert notice["method"] == "skills/changed"
    test.validator("SkillsChangedNotification").validate(notice["params"])
    return result


def set_plugin(client, enabled):
    params = {
        "keyPath": 'plugins."news@wasix".enabled',
        "value": enabled,
        "mergeStrategy": "replace",
    }
    test.validator("ConfigValueWriteParams").validate(params)
    result = raw_rpc(client, "config/value/write", params)
    test.validator("ConfigWriteResponse").validate(result)


def lifecycle(server, root, volume):
    def skills(client):
        (row,) = client.rpc("skills/list", {}, "SkillsListResponse")["data"]
        return {s["name"]: s for s in row["skills"]}

    manifest = "marketplace/plugins/news/.codex-plugin/plugin.json"
    source = "marketplace/plugins/news/skills/digest/SKILL.md"
    write(root, manifest, json.dumps({"name": "news", "version": "1"}))
    write(root, source, "---\ndescription: Summarize.\n---\nFirst")
    write(root, "marketplace/skills/reader/SKILL.md", "---\ndescription: Read.\n---\nRead")
    with test.host(server, volume, extensions=root) as url, session(url) as client:
        (market,) = client.rpc("plugin/list", {}, "PluginListResponse")["marketplaces"]
        query = {"marketplacePath": market["path"], "pluginName": "news"}
        assert Path(market["path"]).name == "marketplace"
        assert client.rpc("plugin/install", query) == -32602
        assert skills(client) == {}
    env = {"CODEX_EXTENSION_MANAGEMENT": "1"}
    with test.host(server, volume, extensions=root, extra_env=env) as url, session(url) as client:
        (market,) = client.rpc("plugin/list", {}, "PluginListResponse")["marketplaces"]
        (news,) = market["plugins"]
        assert market["path"] == query["marketplacePath"]
        assert not news["installed"] and news["localVersion"] is None
        (installed,) = client.rpc("plugin/installed", {}, "PluginInstalledResponse")["marketplaces"]
        assert not installed["plugins"]
        assert client.rpc("plugin/install", {**query, "marketplacePath": "/data"}) == -32602
        assert client.rpc("skills/install", {"name": "../private"}) == -32602
        (reader,) = raw_rpc(client, "skills/available", {})["skills"]
        assert reader["name"] == "reader" and not reader["installed"]
        change(client, "skills/install", {"name": "reader"})
        change(client, "plugin/install", query, "PluginInstallResponse")
        assert skills(client)["news:digest"]["enabled"]
        set_plugin(client, False)
        assert not skills(client)["news:digest"]["enabled"]
        tid = start(client)
        mention = {"type": "mention", "name": "news", "path": "plugin://news@wasix"}
        assert client.rpc("turn/start", {"threadId": tid, "input": [mention]}) == -32602
        set_plugin(client, True)
        assert skills(client)["news:digest"]["enabled"]
        edit = {"path": skills(client)["reader"]["path"], "enabled": False}
        result = change(client, "skills/config/write", edit, "SkillsConfigWriteResponse")
        assert not result["effectiveEnabled"]
        assert client.rpc("skills/config/write", {**edit, "name": "reader"}) == -32602
        write(root, source, "invalid")
        assert client.rpc("plugin/reconcile", {}) == -32602
        assert skills(client)["news:digest"]["description"] == "Summarize."
        write(root, source, "---\ndescription: Updated.\n---\nSecond")
        result = change(client, "plugin/reconcile", {}, "PluginReconcileResponse")
        (changed,) = result["changedPlugins"]
        assert changed["id"] == "news@wasix" and changed["hasSkills"]
        assert skills(client)["news:digest"]["description"] == "Updated."
    with test.host(server, volume, extensions=root, extra_env=env) as url, session(url) as client:
        assert not skills(client)["reader"]["enabled"]
        assert skills(client)["news:digest"]["enabled"]
        change(client, "skills/uninstall", {"name": "reader"})
        change(client, "plugin/uninstall", {"pluginId": "news@wasix"}, "PluginUninstallResponse")
        assert not skills(client)
    with test.host(server, volume, extensions=root, extra_env=env) as url, session(url) as client:
        assert not skills(client)


class AuthorModel(test.Mock):
    def respond(self, step):
        args = {"name": "totals", "description": "Verify totals", "instructions": "Check sums."}
        if step == 1:
            tool = "register_skill"
        elif step == 3:
            tool, args = "load_skill", {"name": "totals"}
        elif step == 4:
            tool = "edit_skill"
            output = json.dumps(self.server.samples[-1]["input"][-1])
            args["revision"] = re.search(r"<revision>([0-9a-f-]+)</revision>", output)[1]
            args["instructions"] = "Check sums and currencies."
        else:
            tool = None
        if tool:
            item = test.call(f"skill-{step}", "", tool)
            item["arguments"] = json.dumps(args)
        else:
            item = test.message("ok")
        self.start()
        response = {"id": f"resp-{step}", "output": [dict(item, id=f"item-{step}")]}
        self.wfile.write(json.dumps(response).encode())


def authoring(server, volume):
    server.RequestHandlerClass = AuthorModel
    env = {"CODEX_AGENT_SKILLS": "1"}
    for prompt in ("Save this workflow", "Improve the totals workflow"):
        with test.host(server, volume, extra_env=env) as url, session(url) as client:
            parts = [{"type": "text", "text": prompt, "text_elements": []}]
            client.rpc("turn/start", {"threadId": start(client), "input": parts}, "TurnStartResponse")
            while True:
                event = client.receive()
                if event["method"] == "turn/completed":
                    assert event["params"]["turn"]["status"] == "completed"
                    break
            (row,) = client.rpc("skills/list", {}, "SkillsListResponse")["data"]
            (skill,) = row["skills"]
            assert skill["name"] == "totals" and skill["enabled"]
    first, _, second, loaded, edited = server.samples
    assert {"register_skill", "edit_skill"} <= {t["name"] for t in first["tools"]}
    assert "Verify totals" in json.dumps(second["tools"])
    assert "Check sums." in json.dumps(loaded["input"][-1])
    assert "revision" in json.dumps(edited["input"][-1])
    store = json.loads(Path(volume, "codex-agent-skills-v1.json").read_text())
    assert store["totals"]["instructions"] == "Check sums and currencies."


class ReportModel(test.Mock):
    def respond(self, step):
        if step <= 2:
            item = test.call(f"report-{step}", "", "report_dead_letter")
            item["arguments"] = json.dumps({
                "reason": "missing_resource", "context": "Verified empty chest",
                "task_ref": "mine", "idempotency_key": "empty-chest",
            })
        else:
            item = test.message("ok")
        self.start()
        response = {"id": f"resp-{step}", "output": [dict(item, id=f"item-{step}")]}
        self.wfile.write(json.dumps(response).encode())


def self_report(server, volume):
    server.RequestHandlerClass = ReportModel
    env = {"CODEX_AGENT_DEAD_LETTERS": "1"}
    with test.host(server, volume, extra_env=env) as url, session(url) as client:
        thread = start(client)
        parts = [{"type": "text", "text": "Report problem", "text_elements": []}]
        client.rpc("turn/start", {"threadId": thread, "input": parts}, "TurnStartResponse")
        while True:
            event = client.receive()
            if event["method"] == "turn/completed":
                turn = event["params"]["turn"]
                assert turn["status"] == "completed"
                break
    first, second, third = server.samples
    assert "report_dead_letter" in {t["name"] for t in first["tools"]}
    root = Path(volume, "codex-threads-v1", "webhook-dead-letter-v1")
    (path,) = root.glob("*/record")
    record = json.loads(path.read_text())
    assert record["source"] == "self_report" and "event" not in record
    assert record["threadId"] == thread and record["turnId"] == turn["id"]
    assert record["entry_id"] == path.parent.name
    for sample in (second, third):
        assert record["entry_id"] in json.dumps(sample["input"][-1])


if __name__ == "__main__":
    with (
        test.fixture() as server,
        TemporaryDirectory() as root,
        TemporaryDirectory() as volume,
        TemporaryFile() as trace,
    ):
        install(root)
        check(server, root, volume, trace)
    with test.fixture() as server, TemporaryDirectory() as root, TemporaryDirectory() as volume:
        lifecycle(server, root, volume)
    with test.fixture() as server, TemporaryDirectory() as root:
        plugin_hook(server, root)
    with test.fixture() as server, TemporaryDirectory() as volume:
        authoring(server, volume)
    print("Wasmer mounted plugins, marketplace lifecycle, skill policy and restart checks passed")
    with test.fixture() as server, TemporaryDirectory() as volume:
        self_report(server, volume)
