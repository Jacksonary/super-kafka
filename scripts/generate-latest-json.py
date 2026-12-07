#!/usr/bin/env python3
"""Generate the Tauri updater manifest from the bundles of one release.

The build matrix uploads its bundles in parallel, then this script runs exactly
once in the downstream publish job. Keeping all `latest.json` writes in a single
job avoids the read-modify-write race tauri-action would otherwise hit when each
matrix leg updates the shared manifest.

Expects these files in the working directory:
  assets.txt  - one release asset name per line (from `gh release view`)
  sigs/       - every `<asset>.sig` file (from `gh release download`)

Environment:
  TAG       - release tag, e.g. "v0.1.3"
  REPO      - "owner/name"
  PUB_DATE  - ISO-8601 timestamp used as the manifest's pub_date
"""

from __future__ import annotations

import json
import os
import pathlib
import sys


def require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        sys.exit(f"missing env var: {name}")
    return value


def main() -> None:
    tag = require_env("TAG")
    repo = require_env("REPO")
    pub_date = require_env("PUB_DATE")
    version = tag[1:] if tag.startswith("v") else tag

    assets = [
        line.strip()
        for line in pathlib.Path("assets.txt").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    sig_dir = pathlib.Path("sigs")
    base_url = f"https://github.com/{repo}/releases/download/{tag}"

    def find(suffix: str) -> str:
        matches = [asset for asset in assets if asset.endswith(suffix)]
        if len(matches) != 1:
            sys.exit(f"expected exactly one '{suffix}' asset, got: {matches}")
        return matches[0]

    def entry(asset: str) -> dict[str, str]:
        sig_path = sig_dir / f"{asset}.sig"
        if not sig_path.is_file():
            sys.exit(f"missing signature: {sig_path}")
        return {
            "signature": sig_path.read_text(encoding="utf-8").strip(),
            "url": f"{base_url}/{asset}",
        }

    app = find(".app.tar.gz")
    appimage = find(".AppImage")
    deb = find(".deb")
    rpm = find(".rpm")
    exe = find(".exe")

    latest = {
        "version": version,
        "notes": "See the assets to download the installer for your platform.",
        "pub_date": pub_date,
        "platforms": {
            "darwin-aarch64": entry(app),
            "darwin-aarch64-app": entry(app),
            "linux-x86_64": entry(appimage),
            "linux-x86_64-appimage": entry(appimage),
            "linux-x86_64-deb": entry(deb),
            "linux-x86_64-rpm": entry(rpm),
            "windows-x86_64": entry(exe),
            "windows-x86_64-nsis": entry(exe),
        },
    }

    pathlib.Path("latest.json").write_text(
        json.dumps(latest, indent=2) + "\n", encoding="utf-8"
    )
    print(json.dumps(latest, indent=2))


if __name__ == "__main__":
    main()
