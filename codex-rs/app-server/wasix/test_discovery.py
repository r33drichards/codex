"""Validate the deployment catalog and safe settings against native v2 schemas."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

import test
from test_resume import session

EFFORT = "model_reasoning_effort"


def raw(client, method, params, response):
    request = client.send(method, params)
    message = client.receive()
    assert message.get("id") == request and "result" in message, message
    test.validator(response).validate(message["result"])
    return message["result"]


def catalog(client):
    account = client.rpc("account/read", {}, "GetAccountResponse")
    assert account["account"] == {"type": "apiKey"}
    providers = client.rpc("modelProvider/list", {}, "ModelProviderListResponse")
    (provider,) = providers["data"]
    assert provider["id"] == providers["defaultProviderId"] == "openai"
    assert not provider["canEdit"] and provider["baseUrl"] is None
    assert provider["settings"]["type"] == "customGateway"
    caps = client.rpc(
        "modelProvider/capabilities/read", {}, "ModelProviderCapabilitiesReadResponse"
    )
    assert caps == {"webSearch": False, "imageGeneration": False}
    page = client.rpc("model/list", {"modelProvider": "openai", "limit": 1}, "ModelListResponse")
    (model,) = page["data"]
    assert model["id"] == model["model"] == "fixture" and model["isDefault"]
    # Optional Rust fields can be required nullable fields in generated TypeScript.
    fields = test.validator("ModelListResponse").schema["definitions"]["Model"]["properties"]
    assert fields.keys() <= model.keys()
    assert page["nextCursor"] is None and model["inputModalities"] == ["text"]
    for params in ({"modelProvider": "missing"}, {"cursor": "-1"}, {"cursor": "2"}):
        assert client.rpc("model/list", params) == -32602
    method = "experimentalFeature/list"
    schema = "ExperimentalFeatureListResponse"
    first = client.rpc(method, {"limit": 1}, schema)
    rest = client.rpc(method, {"compact": True, "cursor": first["nextCursor"]}, schema)
    assert len(first["data"]) == 1 and rest["data"] == [] and rest["nextCursor"] is None
    assert rest["states"] == [
        ["multi_agent", "deprecated", True, True],
        ["plugins", "stable", False, False],
        ["apps", "stable", False, False],
    ]
    profiles = client.rpc("permissionProfile/list", {"cwd": "/"}, "PermissionProfileListResponse")
    (profile,) = profiles["data"]
    assert profile["id"] == ":read-only" and profile["allowed"]
    assert profiles["nextCursor"] is None
    assert client.rpc("permissionProfile/list", {"cursor": "2"}) == -32602
    assert client.rpc("app/list", {"forceRefetch": True}, "AppsListResponse") == {
        "data": [], "nextCursor": None
    }
    assert client.rpc("app/installed", {"forceRefresh": True}, "AppsInstalledResponse") == {
        "apps": []
    }
    assert client.rpc("app/installed", {"threadId": "invalid"}) == -32602
    assert client.rpc("app/list", {"forceRefetch": 1}) == -32602
    (entry,) = client.rpc(method, {"names": ["code_mode", "unknown"]}, schema)["data"]
    assert entry == first["data"][0] and entry["enabled"]
    read = client.rpc("config/read", {"includeLayers": True}, "ConfigReadResponse")
    assert read["config"]["model"] == model["id"]
    fields = test.validator("ConfigReadResponse").schema["definitions"]["Config"]["properties"]
    assert fields.keys() <= read["config"].keys()
    assert read["origins"]["model"]["version"] == read["layers"][0]["version"]
    assert not client.rpc("config/read", {"excludeOrigins": True}, "ConfigReadResponse")["origins"]
    wire = json.dumps([providers, account, read])
    for private in ("model-test", "mcp-test", "127.0.0.1", "private instructions"):
        assert private not in wire
    requirements = raw(client, "configRequirements/read", None, "ConfigRequirementsReadResponse")
    assert requirements["requirements"] is None
    assert client.rpc("config/value/write", edit("medium")) == -32602


def edit(value, key=EFFORT):
    return {"keyPath": key, "mergeStrategy": "replace", "value": value}


def write(client, params, *, batch=False):
    test.validator("ConfigBatchWriteParams" if batch else "ConfigValueWriteParams").validate(params)
    method = "config/batchWrite" if batch else "config/value/write"
    result = raw(client, method, params, "ConfigWriteResponse")
    assert result["status"] == "ok"
    return result


def preferences(client):
    (model,) = client.rpc("model/list", {}, "ModelListResponse")["data"]
    assert model["model"] == "gpt-6.3-astra"
    assert model["inputModalities"] == ["text", "image", "audio"]
    assert "persistent" in [e["reasoningEffort"] for e in model["supportedReasoningEfforts"]]
    for invalid in (
        edit("disabled"), edit("file", "model_provider"), dict(edit("low"), filePath="/secret")
    ):
        assert client.rpc("config/value/write", invalid) == -32602
    first = write(client, edit("high"))
    read = client.rpc("config/read", {"includeLayers": True}, "ConfigReadResponse")
    assert read["config"][EFFORT] == "high"
    assert read["origins"][EFFORT]["version"] == first["version"]
    batch = {"edits": [edit("medium"), edit("low", "model")]}
    assert client.rpc("config/batchWrite", batch) == -32602
    batch.update(edits=[edit("medium")], expectedVersion=first["version"], filePath=first["filePath"])
    next_write = write(client, batch, batch=True)
    assert next_write["version"] != first["version"]
    assert client.rpc("config/batchWrite", batch) == -32602
    assert client.rpc("config/read", {}, "ConfigReadResponse")["config"][EFFORT] == "medium"


def plugin_settings(server, volume, root):
    for name in ("docs", "news"):
        path = Path(root, "plugins", name, ".codex-plugin", "plugin.json")
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps({"name": name, "version": "1.0"}))
    env = {
        "CODEX_EXTENSION_MANAGEMENT": "1", "CODEX_CONFIG_WRITES": "1", "CODEX_SUBAGENTS": "0"
    }

    def read(client):
        return client.rpc("config/read", {"includeLayers": True}, "ConfigReadResponse")

    with test.host(server, volume, extensions=root, extra_env=env) as url, session(url) as client:
        flags = client.rpc(
            "experimentalFeature/list", {"names": ["multi_agent", "plugins"], "compact": True},
            "ExperimentalFeatureListResponse",
        )
        assert flags["states"] == [
            ["multi_agent", "deprecated", False, True], ["plugins", "stable", True, False]
        ]
        original = read(client)
        params = {
            "edits": [
                edit(False, 'plugins."docs@wasix".enabled'),
                edit(False, "plugins.news@wasix.enabled"),
            ],
            "expectedVersion": original["origins"]["plugins"]["version"],
        }
        reply = write(client, params, batch=True)
        assert client.rpc("config/batchWrite", params) == -32602
        after = read(client)
        assert after["origins"]["plugins"]["version"] == reply["version"]
        assert all(not p["enabled"] for p in after["config"]["plugins"].values())
        for other in (edit("medium"), edit(True, "plugins.other@wasix.enabled")):
            invalid = {"edits": [edit(True, "plugins.news@wasix.enabled"), other]}
            assert client.rpc("config/batchWrite", invalid) == -32602
    with test.host(server, volume, extensions=root, extra_env=env) as url, session(url) as client:
        assert read(client) == after


if __name__ == "__main__":
    env = {"CODEX_OPERATOR_INSTRUCTIONS": "private instructions"}
    with test.fixture() as server, TemporaryDirectory() as volume:
        with test.host(server, extra_env=env) as url, session(url) as client:
            catalog(client)
        env.update(OPENAI_MODEL="gpt-6.3-astra", CODEX_CONFIG_WRITES="1", CODEX_REASONING_EFFORT="low")
        with test.host(server, volume, extra_env=env) as url, session(url) as client:
            preferences(client)
        with test.host(server, volume, extra_env=env) as url, session(url) as client:
            opened = client.rpc("thread/start", {}, "ThreadStartResponse")
            assert opened["reasoningEffort"] == "medium"
            write(client, edit(None))
            assert client.rpc("config/read", {}, "ConfigReadResponse")["config"][EFFORT] == "low"
        with TemporaryDirectory() as root:
            plugin_settings(server, volume, root)
    print("Model discovery, feature pagination, configuration and restart checks passed")
