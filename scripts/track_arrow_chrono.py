"""Check published Arrow candidates for RustSec advisory RUSTSEC-2026-0543."""

import json
import re
import sys
import tomllib
from pathlib import Path


def version(text):
    return tuple(map(int, text.split(".")))


def requires_chrono(package):
    return any(
        (dep.get("package") or dep["name"]) == "chrono"
        and dep["kind"] != "dev"
        and not dep["optional"]
        for dep in package["deps"]
    )


def main():
    lock = tomllib.loads(Path("Cargo.lock").read_text())
    pinned, = (p["version"] for p in lock["package"] if p["name"] == "arrow-array")
    releases = {
        p["vers"]: p
        for p in map(json.loads, sys.stdin)
        if not p["yanked"] and re.fullmatch(r"\d+\.\d+\.\d+", p["vers"])
    }
    if pinned not in releases:
        sys.exit(f"Check the index and locked arrow-array {pinned} release")
    candidates = [
        v for v, p in releases.items()
        if version(v) >= version(pinned) and not requires_chrono(p)
    ]
    if candidates:
        print(f"::warning::Review arrow-array {max(candidates, key=version)} for "
              "RUSTSEC-2026-0543. Check features, the full dependency tree and IPC tests.")
    else:
        print(f"arrow-array {pinned} through {max(releases, key=version)} still require chrono.")
    print("https://github.com/apache/arrow-rs/issues/9183")


if __name__ == "__main__":
    main()
