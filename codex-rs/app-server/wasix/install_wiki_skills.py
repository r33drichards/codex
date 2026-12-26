"""Stage the reviewed RCC wiki folders in a new WASIX extensions mount."""

import argparse
import hashlib
import io
import tarfile
from pathlib import Path

REVISION = "f261fd99ebc908f8b6b787cce9408ed87f5897f5"
SHA256 = "8d82e097c02dbadeabad95c0529015570f45444d68d5f8c2d5d9057bac5fba1f"
PRIMARY = ("minecraft-fabric-mod-bridge", "minecraft-portal-inventory")
SKILLS = PRIMARY + (
    "cc-tweaked", "craftos-sim", "bookrun", "poll-ccraft-lua",
    "turtle-farm-harvester", "turtle-crafter-compressor", "turtle-sorter",
    "chunkminer", "picat", "rpc-conventions", "calibrated-walking",
    "chest-and-crafting", "pickaxe-lifecycle", "lighting-gate",
    "lava-and-water", "strip-mine-pattern", "eating-kelp", "building-command-highways",
)


def install(archive, destination):
    data = archive.read_bytes()
    if hashlib.sha256(data).hexdigest() != SHA256:
        raise ValueError(f"expected RCC wiki codeload archive at {REVISION}")

    prefix = f"rcc-agent-wiki-{REVISION}/skills/"
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as bundle:
        files = {}
        for member in bundle:
            if not member.name.startswith(prefix) or member.isdir():
                continue
            path = Path(member.name.removeprefix(prefix))
            if path.parts[0] not in SKILLS:
                continue
            if not member.isfile() or ".." in path.parts or path in files:
                raise ValueError(f"unexpected archive entry: {path}")
            files[path] = member

        for name in SKILLS:
            if Path(name, "SKILL.md") not in files:
                raise ValueError(f"missing skill: {name}")

        destination.mkdir()  # Refuse even an empty pre-existing mount.
        for path, member in files.items():
            target = destination / "skills" / path
            target.parent.mkdir(parents=True, exist_ok=True)
            with bundle.extractfile(member) as source, target.open("xb") as output:
                output.write(source.read())
            target.chmod(member.mode & 0o755)
    print(f"Staged {len(SKILLS)} skills ({len(files)} files) in {destination}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    install(args.archive, args.destination)
