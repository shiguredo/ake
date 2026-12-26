"""ake と @shiguredo/ake の canary バージョンを同時に上げ、コミット、タグ付け、プッシュを行う。

ake (crates.io) と @shiguredo/ake (npm) は、常に同じバージョンでリリースする。
バージョンは次のファイルに書かれており、このスクリプトはすべてを同じ値に更新する。

- Cargo.toml の [workspace.package] の version
- js/package.json の version
- skills/ake-js/SKILL.md と skills/ake-rs/SKILL.md のバージョン表

使い方:

    python3 canary.py
    python3 canary.py --dry-run
"""

import argparse
import re
import subprocess
from pathlib import Path

# リポジトリのルート。どのディレクトリから実行しても同じファイルを更新する
ROOT: Path = Path(__file__).resolve().parent

CARGO_TOML: Path = ROOT / "Cargo.toml"
PACKAGE_JSON: Path = ROOT / "js" / "package.json"

# バージョンの更新に伴って書き換えるスキル
SKILL_FILES: list[str] = [
    "skills/ake-js/SKILL.md",
    "skills/ake-rs/SKILL.md",
]

# バージョンの更新に伴って書き換わるファイル。コミットに含める
VERSION_FILES: list[str] = [
    "Cargo.toml",
    "Cargo.lock",
    "fuzz/Cargo.lock",
    "js/package.json",
    *SKILL_FILES,
]

# スキルのバージョン表の行 (例: | バージョン | 2026.1.0-canary.3 |)
SKILL_VERSION_PATTERN: re.Pattern[str] = re.compile(
    r"^(\| バージョン \| )([^|]+)( \|)$", re.MULTILINE
)

# Cargo.toml の [workspace.package] から、次のセクションの手前までを取り出す
WORKSPACE_PACKAGE_PATTERN: re.Pattern[str] = re.compile(
    r"^\[workspace\.package\]\n(?:(?!\[).*\n)*", re.MULTILINE
)

# Cargo.toml の version の行
CARGO_VERSION_PATTERN: re.Pattern[str] = re.compile(
    r'^(version\s*=\s*")([^"]+)(")', re.MULTILINE
)

# package.json の version の行
PACKAGE_VERSION_PATTERN: re.Pattern[str] = re.compile(
    r'^(\s*"version"\s*:\s*")([^"]+)(")', re.MULTILINE
)

# canary のバージョン (例: 2026.1.0-canary.3)
CANARY_PATTERN: re.Pattern[str] = re.compile(r"^(\d+\.\d+\.\d+-canary\.)(\d+)$")

# 正式なバージョン (例: 2026.1.0)
RELEASE_PATTERN: re.Pattern[str] = re.compile(r"^(\d+)\.(\d+)\.(\d+)$")


def next_canary_version(current: str) -> str:
    """次の canary バージョンを返す。

    canary のバージョンは、末尾の番号を 1 つ上げる (2026.1.0-canary.3 -> 2026.1.0-canary.4)。
    正式なバージョンは、マイナーバージョンを 1 つ上げて canary.0 にする
    (2026.1.0 -> 2026.2.0-canary.0)。
    """
    canary = CANARY_PATTERN.match(current)
    if canary is not None:
        return f"{canary.group(1)}{int(canary.group(2)) + 1}"
    release = RELEASE_PATTERN.match(current)
    if release is not None:
        return f"{release.group(1)}.{int(release.group(2)) + 1}.0-canary.0"
    raise ValueError(
        f"unsupported version format: expected X.Y.Z or X.Y.Z-canary.N, actual={current}"
    )


def read_cargo_version(content: str) -> str:
    """Cargo.toml の [workspace.package] の version を返す。"""
    section = WORKSPACE_PACKAGE_PATTERN.search(content)
    if section is None:
        raise ValueError("[workspace.package] section not found in Cargo.toml")
    version = CARGO_VERSION_PATTERN.search(section.group(0))
    if version is None:
        raise ValueError("version not found in [workspace.package] of Cargo.toml")
    return version.group(2)


def replace_cargo_version(content: str, new_version: str) -> str:
    """Cargo.toml の [workspace.package] の version だけを書き換えた内容を返す。"""
    section = WORKSPACE_PACKAGE_PATTERN.search(content)
    if section is None:
        raise ValueError("[workspace.package] section not found in Cargo.toml")
    updated, count = CARGO_VERSION_PATTERN.subn(
        lambda match: f"{match.group(1)}{new_version}{match.group(3)}",
        section.group(0),
        count=1,
    )
    if count != 1:
        raise ValueError("version not found in [workspace.package] of Cargo.toml")
    return content[: section.start()] + updated + content[section.end() :]


def read_package_version(content: str) -> str:
    """package.json の version を返す。"""
    version = PACKAGE_VERSION_PATTERN.search(content)
    if version is None:
        raise ValueError("version not found in js/package.json")
    return version.group(2)


def replace_package_version(content: str, new_version: str) -> str:
    """package.json の version だけを書き換えた内容を返す。"""
    updated, count = PACKAGE_VERSION_PATTERN.subn(
        lambda match: f"{match.group(1)}{new_version}{match.group(3)}",
        content,
        count=1,
    )
    if count != 1:
        raise ValueError("version not found in js/package.json")
    return updated


def read_skill_version(content: str, name: str) -> str:
    """SKILL.md のバージョン表のバージョンを返す。"""
    versions = SKILL_VERSION_PATTERN.findall(content)
    if len(versions) != 1:
        raise ValueError(
            f"expected exactly one version row: file={name}, actual={len(versions)}"
        )
    return versions[0][1].strip()


def replace_skill_version(content: str, new_version: str, name: str) -> str:
    """SKILL.md のバージョン表のバージョンだけを書き換えた内容を返す。"""
    updated, count = SKILL_VERSION_PATTERN.subn(
        lambda match: f"{match.group(1)}{new_version}{match.group(3)}",
        content,
    )
    if count != 1:
        raise ValueError(
            f"expected exactly one version row: file={name}, actual={count}"
        )
    return updated


def ensure_clean_worktree() -> None:
    """作業ツリーに未コミットの変更がないことを確かめる。"""
    result = subprocess.run(
        ["git", "status", "--porcelain"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    if result.stdout != "":
        raise ValueError(
            "working tree is not clean: commit or stash changes before running"
        )


def ensure_tag_absent(version: str) -> None:
    """同じ名前のタグがローカルにもリモートにもないことを確かめる。"""
    local = subprocess.run(
        ["git", "tag", "--list", version],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    if local.stdout.strip() != "":
        raise ValueError(f"tag already exists locally: {version}")
    remote = subprocess.run(
        ["git", "ls-remote", "--tags", "origin", f"refs/tags/{version}"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    if remote.stdout.strip() != "":
        raise ValueError(f"tag already exists on origin: {version}")


def run(command: list[str], directory: Path, dry_run: bool) -> None:
    """コマンドを実行する。dry-run の場合は、実行するコマンドを表示するだけにする。"""
    location = directory.relative_to(ROOT)
    if dry_run:
        print(f"Dry-run: Would run '{' '.join(command)}' in {location}")
        return
    subprocess.run(command, cwd=directory, check=True)
    print(f"Executed '{' '.join(command)}' in {location}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Bump the canary version of ake and @shiguredo/ake, then commit, tag and push."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run in dry-run mode without making actual changes",
    )
    dry_run: bool = parser.parse_args().dry_run

    ensure_clean_worktree()

    cargo_content = CARGO_TOML.read_text(encoding="utf-8")
    package_content = PACKAGE_JSON.read_text(encoding="utf-8")

    # ake と @shiguredo/ake は同じバージョンでリリースするため、ずれている場合は進めない
    cargo_version = read_cargo_version(cargo_content)
    package_version = read_package_version(package_content)
    if cargo_version != package_version:
        raise ValueError(
            "versions differ: "
            f"Cargo.toml={cargo_version}, js/package.json={package_version}"
        )

    # スキルのバージョン表も、Cargo.toml と同じバージョンであることを確かめる
    for name in SKILL_FILES:
        skill_content = (ROOT / name).read_text(encoding="utf-8")
        skill_version = read_skill_version(skill_content, name)
        if skill_version != cargo_version:
            raise ValueError(
                f"versions differ: Cargo.toml={cargo_version}, {name}={skill_version}"
            )

    new_version = next_canary_version(cargo_version)
    ensure_tag_absent(new_version)
    print(f"Current version: {cargo_version}")
    print(f"New version: {new_version}")
    confirmation = input("Do you want to update the version? (Y/n): ").strip().lower()
    if confirmation != "y":
        print("Version update canceled.")
        return

    if dry_run:
        print(
            f"Dry-run: Would update Cargo.toml, js/package.json, and skill files to {new_version}"
        )
    else:
        CARGO_TOML.write_text(
            replace_cargo_version(cargo_content, new_version), encoding="utf-8"
        )
        PACKAGE_JSON.write_text(
            replace_package_version(package_content, new_version), encoding="utf-8"
        )
        # スキルのバージョン表も、リリースごとに追随させる
        for name in SKILL_FILES:
            path = ROOT / name
            content = path.read_text(encoding="utf-8")
            path.write_text(
                replace_skill_version(content, new_version, name),
                encoding="utf-8",
            )
        print(
            f"Version updated to {new_version} in Cargo.toml, js/package.json, and skills"
        )

    # Cargo.lock に記録されている、ワークスペースのクレートのバージョンを更新する。
    # fuzz は別のワークスペースであり、ake をパスで参照しているため、個別に更新する
    run(["cargo", "update", "--workspace"], ROOT, dry_run)
    run(["cargo", "update", "ake"], ROOT / "fuzz", dry_run)

    # タグを付ける前に、公開する @shiguredo/ake がビルドできることを確かめる
    run(["vp", "run", "build"], ROOT / "js", dry_run)

    run(["git", "add", *VERSION_FILES], ROOT, dry_run)
    run(
        ["git", "commit", "-m", f"canary のバージョンを {new_version} に上げる"],
        ROOT,
        dry_run,
    )
    run(["git", "tag", new_version], ROOT, dry_run)
    run(["git", "push"], ROOT, dry_run)
    run(["git", "push", "origin", new_version], ROOT, dry_run)


if __name__ == "__main__":
    main()
