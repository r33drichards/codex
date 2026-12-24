"""Refresh or verify the source inventory in COMPATIBILITY.md (Python 3.10+)."""

import argparse
import ast
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROTOCOL = HERE.parents[1] / "app-server-protocol"
SDK = HERE.parents[2] / "sdk/python/src/openai_codex"
REPORT = HERE / "COMPATIBILITY.md"
MARKER = "<!-- Generated below by protocol_inventory.py -->\n"


def methods(kind, schema):
    # The checked-in schema includes legacy/renamed wire names but omits
    # experimental methods. Merge it with the protocol macro's explicit names.
    doc = json.loads((PROTOCOL / f"schema/json/{schema}.json").read_text())
    names = {entry["properties"]["method"]["enum"][0] for entry in doc["oneOf"]}
    source = (PROTOCOL / "src/protocol/common.rs").read_text()
    definitions = source.split(f"{kind}_definitions! {{", 1)[1].split("\n}", 1)[0]
    explicit = re.findall(r'^    \w+ => "([^"]+)"', definitions, re.MULTILINE)
    if definitions.count("=>") != len(explicit):
        raise ValueError(f"check {kind} declaration syntax")
    return names.union(explicit)


def sdk_requests():
    client = ast.parse((SDK / "client.py").read_text())
    for method in ast.walk(client):
        if not isinstance(method, ast.FunctionDef):
            continue
        for call in ast.walk(method):
            if (
                isinstance(call, ast.Call)
                and isinstance(call.func, ast.Attribute)
                and call.func.attr == "request"
                and call.args
                and isinstance(call.args[0], ast.Constant)
            ):
                yield call.args[0].value, method.name


def formatted(names):
    return ", ".join(f"`{name}`" for name in sorted(names)) or "None"


# Reviewed subsets of native JSON-schema fields with meaningful guest behavior.
# Keep this explicit: the same key (e.g. cwd) can be honored by one RPC, checked
# against a fixed default by another and ignored by a third.
SUPPORTED_FIELDS = {
    "ThreadStartParams": "config ephemeral model",
    "ThreadResumeParams": "threadId excludeTurns",
    "ThreadForkParams": "threadId lastTurnId ephemeral excludeTurns threadSource",
    "ThreadListParams": (
        "archived cursor cwd excludedThreadIds includedThreadIds limit modelProviders "
        "searchTerm sectionId sortDirection sortKey sourceKinds"
    ),
    "TurnStartParams": "threadId input model effort outputSchema clientUserMessageId",
    "TurnSteerParams": "threadId input expectedTurnId",
    "McpServerOauthLoginParams": "name timeoutSecs",
    "McpResourceReadParams": "server uri",
    "McpServerToolCallParams": "threadId server tool arguments",
    "ThreadResumeResponse": (
        "approvalPolicy approvalsReviewer cwd disabledPluginIds instructionSources "
        "itemsBackwardsCursor itemsRevision model modelProvider reasoningEffort sandbox "
        "serviceTier thread turnsBackwardsCursor"
    ),
    "McpResourceReadResponse": "contents",
}


def field_gaps():
    for schema, fields in SUPPORTED_FIELDS.items():
        path = PROTOCOL / f"schema/json/v2/{schema}.json"
        native = set(json.loads(path.read_text())["properties"])
        supported = set(fields.split())
        if stale := supported - native:
            raise ValueError(f"review {schema} against the current schema: {stale}")
        url = f"../../app-server-protocol/schema/json/v2/{schema}.json"
        yield f"| [`{schema}`]({url}) | {formatted(native - supported)} |"


def by_family(names, references):
    """Keep the native methods next to their closest alternatives."""
    groups = {}
    for method in sorted(names):
        first, slash, _ = method.partition("/")
        groups.setdefault(first if slash else "other", set()).add(method)
    yield "| Family | Referenced | No reference |"
    yield "| --- | --- | --- |"
    for family, group in sorted(groups.items()):
        yield f"| {family} | {formatted(group & references)} | {formatted(group - references)} |"


def report():
    src = "\n".join(
        re.split(r"#\[cfg\(test\)\]\s+mod tests\b", path.read_text(), maxsplit=1)[0]
        for path in sorted((HERE / "src").rglob("*.rs"))
    )
    literals = set(re.findall(r'"([A-Za-z][A-Za-z0-9/]*)"', src))
    # "error" alone occurs as a response key in every implementation.
    if not re.search(r'"method"\s*:\s*"error"', src):
        literals.discard("error")
    lines = [
        "",
        "## Selected field gaps",
        "",
        "These are top-level keys from the checked-in JSON schemas outside the",
        "reviewed WASIX subsets. A request field can be ignored, rejected or",
        "restricted to a deployment default. A response field can be absent.",
        "",
        "| Native type | Fields requiring attention |",
        "| --- | --- |",
        *field_gaps(),
        "",
        "## Native wire names",
        "",
    ]
    for kind, schema in [
        ("client_request", "ClientRequest"),
        ("server_request", "ServerRequest"),
        ("client_notification", "ClientNotification"),
        ("server_notification", "ServerNotification"),
    ]:
        native = methods(kind, schema)
        lines += [
            f"### {schema}",
            "",
            f"The scan found {len(native & literals)} of {len(native)} native names.",
            "",
            *by_family(native, literals),
            "",
        ]

    lines += [
        "## Typed Python client",
        "",
        "| RPC | CodexClient call site | WASIX reference |",
        "| --- | --- | --- |",
    ]
    for rpc, method in sorted(sdk_requests()):
        status = "Yes" if rpc in literals else "Missing"
        lines.append(f"| `{rpc}` | `{method}` | {status} |")

    errors = (HERE.parent / "src/error_code.rs").read_text()
    native = set(re.findall(r"_ERROR_CODE: i64 = (-\d+);", errors))
    guest = set(re.findall(r"-32\d{3}\b", src))
    lines += [
        "",
        "## JSON-RPC error codes",
        "",
        f"Native constants in [error_code.rs](../src/error_code.rs) include {formatted(native)}.",
        "",
        f"Numeric literals in the WASIX server include {formatted(guest)}.",
        "",
    ]
    return "\n".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true", help="fail on inventory drift")
    mode.add_argument("--write", action="store_true", help="refresh generated sections")
    args = parser.parse_args()
    old = REPORT.read_text()
    intro, marker, _ = old.partition(MARKER)
    if not marker:
        raise SystemExit(f"missing inventory marker in {REPORT}")
    refreshed = intro + marker + report()
    if args.check:
        if refreshed != old:
            raise SystemExit(
                "Inventory changed. Run python protocol_inventory.py --write and review."
            )
        print("WASIX inventory matches this checkout")
    elif args.write:
        REPORT.write_text(refreshed)
    else:
        print(refreshed, end="")
