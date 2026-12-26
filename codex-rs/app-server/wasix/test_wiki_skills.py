"""Check the pinned wiki archive offline, optionally exercising two WASIX processes."""

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from install_wiki_skills import SKILLS, install


def check_install(archive, root):
    install(archive, root)
    folders = root / "skills"
    assert sorted(p.name for p in folders.iterdir()) == sorted(SKILLS)
    assert sum(p.is_file() for p in folders.rglob("*")) == 82
    assert (folders / "minecraft-portal-inventory/assets/datasette-template/.gitignore").is_file()
    assert (folders / "chunkminer/quarry.lua").is_file()
    for name in SKILLS:
        data = (folders / name / "SKILL.md").read_bytes()
        assert len(data) <= 65536 and f"name: {name}" in data.decode().splitlines(), name

    try:
        install(archive, root)
    except FileExistsError:
        pass
    else:
        raise AssertionError("reused existing mount")
    bad = root.parent / "bad.tgz"
    bad.write_bytes(archive.read_bytes() + b"!")
    try:
        install(bad, root.parent / "invalid")
    except ValueError:
        assert not (root.parent / "invalid").exists()
    else:
        raise AssertionError("accepted modified archive")


def check_server(root):
    import test
    from test_resume import session, start

    class WikiModel(test.Mock):
        def respond(self, step):
            if step % 2:
                item = test.call(f"read-{step}", "", "load_skill")
                item["arguments"] = json.dumps({"name": SKILLS[step // 2]})
            else:
                item = test.message("ok")
            self.start()
            reply = {"id": f"resp-{step}", "output": [dict(item, id=f"item-{step}")]}
            self.wfile.write(json.dumps(reply).encode())

    with test.fixture() as server:
        server.RequestHandlerClass = WikiModel
        with test.host(server, extensions=root) as url, session(url) as client:
            (row,) = client.rpc("skills/list", {}, "SkillsListResponse")["data"]
            skills = {s["name"]: s for s in row["skills"]}
            assert set(skills) == set(SKILLS)
            for name in SKILLS:
                path = f"skills/{name}/SKILL.md"
                assert skills[name]["enabled"] and skills[name]["path"] == f"/extensions/{path}"
                parts = [{"type": "text", "text": "Read instructions only", "text_elements": []}]
                client.rpc("turn/start", {"threadId": start(client), "input": parts}, "TurnStartResponse")
                while True:
                    event = client.receive()
                    if event["method"] == "turn/completed":
                        assert event["params"]["turn"]["status"] == "completed", name
                        break
                first, loaded = server.samples[-2:]
                (tool,) = [t for t in first["tools"] if t["name"] == "load_skill"]
                assert name in tool["parameters"]["properties"]["name"]["enum"]
                heading = next(s for s in (root / path).read_text().splitlines() if s.startswith("# "))
                assert heading in json.dumps(loaded["input"][-1], ensure_ascii=False), name
            assert not any(m["method"] == "tools/call" for m in server.mcp_requests)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--wasix", action="store_true")
    args = parser.parse_args()
    with TemporaryDirectory() as directory:
        root = Path(directory, "extensions")
        check_install(args.archive, root)
        if args.wasix:
            check_server(root)
            check_server(root)
