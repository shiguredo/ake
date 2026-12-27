#!/usr/bin/env python3
"""IANA Time Zone Database から Ake のタイムゾーンデータを生成する。

IANA のリリースページから tzdata と tzcode を取得し、tzdata と同じリリースの
tzcode に含まれる zic をビルドして TZif を生成する。生成した TZif は重複を
排除して連結し、タイムゾーン名と範囲の対応表を Rust のソースとして書き出す。

使い方:

    python3 ake-sql/scripts/generate_timezone.py 2026f
    python3 ake-sql/scripts/generate_timezone.py 2026f --zic /usr/sbin/zic

Python 3、C コンパイラ、make、awk が必要である。--zic を指定した場合は
tzcode の取得と zic のビルドを行わず、指定した zic を使う。
"""

import argparse
import shutil
import subprocess
import tarfile
import tempfile
import urllib.request
from pathlib import Path

# IANA Time Zone Database のリリースを置く URL
RELEASES_URL: str = "https://data.iana.org/time-zones/releases"

# zic に渡す IANA のデータファイル。backzone は使わない
TZDATA_FILES: list[str] = [
    "africa",
    "antarctica",
    "asia",
    "australasia",
    "europe",
    "northamerica",
    "southamerica",
    "etcetera",
    "backward",
    "factory",
]

SCRIPT_DIRECTORY: Path = Path(__file__).resolve().parent
TIMEZONE_DIRECTORY: Path = SCRIPT_DIRECTORY.parent / "timezone"

CONCATENATED_PATH: Path = TIMEZONE_DIRECTORY / "concatenated-zoneinfo.dat"
TZNAME_PATH: Path = TIMEZONE_DIRECTORY / "tzname.rs"
VERSION_PATH: Path = TIMEZONE_DIRECTORY / "VERSION"
LICENSE_PATH: Path = TIMEZONE_DIRECTORY / "LICENSE"


def parse_arguments() -> argparse.Namespace:
    """コマンドライン引数を解析する。"""
    parser = argparse.ArgumentParser(
        description="Generate Ake timezone data from an IANA Time Zone Database release",
    )
    parser.add_argument(
        "version",
        help="IANA Time Zone Database release version (for example 2026f)",
    )
    parser.add_argument(
        "--zic",
        type=Path,
        default=None,
        help="use the installed zic instead of building zic from tzcode",
    )
    return parser.parse_args()


def download(url: str, destination: Path) -> None:
    """URL の内容をファイルへ保存する。"""
    print(f"download {url}")
    with urllib.request.urlopen(url, timeout=60) as response:
        with destination.open("wb") as output:
            shutil.copyfileobj(response, output)


def extract_tarball(archive: Path, destination: Path) -> None:
    """tar.gz アーカイブをディレクトリへ展開する。"""
    destination.mkdir(parents=True, exist_ok=True)
    with tarfile.open(archive, "r:gz") as tar:
        tar.extractall(destination, filter="data")


def run_command(command: list[str], cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
    """コマンドを実行し、失敗したらエラーにする。"""
    result = subprocess.run(
        command,
        cwd=cwd,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"command failed: command={command} returncode={result.returncode} "
            f"stdout={result.stdout.strip()} stderr={result.stderr.strip()}"
        )
    return result


def build_zic(code_directory: Path, data_directory: Path) -> Path:
    """tzcode と tzdata から同じリリースの zic をビルドする。"""
    # tzcode の Makefile は version の生成に tzdata のファイルを必要とする
    for entry in data_directory.iterdir():
        if entry.is_file():
            shutil.copy2(entry, code_directory / entry.name)
    run_command(["make", "zic"], cwd=code_directory)
    zic_path = code_directory / "zic"
    if not zic_path.is_file():
        raise RuntimeError(f"zic was not built: path={zic_path}")
    return zic_path


def generate_rearguard(data_directory: Path, output_path: Path) -> None:
    """ziguard.awk で IANA のデータを rearguard 形式へ変換する。"""
    command = [
        "awk",
        "-v",
        "DATAFORM=rearguard",
        "-f",
        str(data_directory / "ziguard.awk"),
    ]
    command.extend(str(data_directory / name) for name in TZDATA_FILES)
    with output_path.open("w", encoding="utf-8") as output:
        result = subprocess.run(
            command,
            stdout=output,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
    if result.returncode != 0:
        raise RuntimeError(
            f"awk failed: command={command} returncode={result.returncode} "
            f"stderr={result.stderr.strip()}"
        )


def collect_zone_data(zoneinfo_directory: Path) -> dict[bytes, list[str]]:
    """生成された TZif をファイル内容ごとにまとめる。"""
    zone_data: dict[bytes, list[str]] = {}
    for path in sorted(zoneinfo_directory.rglob("*")):
        if not path.is_file():
            continue
        data = path.read_bytes()
        if not data.startswith(b"TZif"):
            continue
        name = path.relative_to(zoneinfo_directory).as_posix()
        zone_data.setdefault(data, []).append(name)
    return zone_data


def build_outputs(zone_data: dict[bytes, list[str]]) -> tuple[bytes, str]:
    """連結した TZif データと Rust の対応表を組み立てる。"""
    data_buffer = bytearray()
    names_by_lowercase: dict[str, tuple[str, int, int]] = {}
    # 同じ内容の TZif は 1 度だけ書き、名前ごとに範囲を対応させる。
    # 出力を再現可能にするため、TZif のバイト列で順序を決める。
    for blob in sorted(zone_data):
        names = sorted(zone_data[blob])
        start = len(data_buffer)
        data_buffer.extend(blob)
        end = len(data_buffer)
        for name in names:
            if not name.isascii():
                raise RuntimeError(f"timezone name is not ASCII: name={name}")
            key = name.lower()
            if key in names_by_lowercase:
                other, _, _ = names_by_lowercase[key]
                raise RuntimeError(f"duplicate timezone name: name={name} other={other}")
            names_by_lowercase[key] = (name, start, end)
    lines = [
        "//! IANA Time Zone Database のタイムゾーン名と TZif データの範囲の対応表。",
        "//!",
        "//! このファイルは `ake-sql/scripts/generate_timezone.py` が生成する。手で編集しない。",
        "",
        "pub(super) static TZNAME_TO_OFFSET: &[(&str, core::ops::Range<usize>)] = &[",
    ]
    for key in sorted(names_by_lowercase):
        name, start, end = names_by_lowercase[key]
        lines.append(f'    (r"{name}", {start}..{end}),')
    lines.append("];")
    lines.append("")
    return bytes(data_buffer), "\n".join(lines)


def write_outputs(
    version: str,
    concatenated: bytes,
    tzname_source: str,
    license_path: Path,
) -> None:
    """生成したデータとバージョンとライセンスを書き出す。"""
    TIMEZONE_DIRECTORY.mkdir(parents=True, exist_ok=True)
    CONCATENATED_PATH.write_bytes(concatenated)
    TZNAME_PATH.write_text(tzname_source, encoding="utf-8")
    VERSION_PATH.write_text(f"{version}\n", encoding="utf-8")
    shutil.copy2(license_path, LICENSE_PATH)


def main() -> None:
    """IANA のリリースからタイムゾーンデータを生成する。"""
    arguments = parse_arguments()
    version: str = arguments.version
    zic_path: Path | None = arguments.zic
    with tempfile.TemporaryDirectory(prefix="ake-timezone-") as temporary:
        work_directory = Path(temporary)
        data_directory = work_directory / "tzdata"
        data_archive = work_directory / f"tzdata{version}.tar.gz"
        download(f"{RELEASES_URL}/tzdata{version}.tar.gz", data_archive)
        extract_tarball(data_archive, data_directory)
        bundled_version = (data_directory / "version").read_text(encoding="utf-8").strip()
        if bundled_version != version:
            raise RuntimeError(
                f"tzdata version mismatch: expected={version} actual={bundled_version}"
            )
        if zic_path is None:
            code_directory = work_directory / "tzcode"
            code_archive = work_directory / f"tzcode{version}.tar.gz"
            download(f"{RELEASES_URL}/tzcode{version}.tar.gz", code_archive)
            extract_tarball(code_archive, code_directory)
            zic_path = build_zic(code_directory, data_directory)
        elif not zic_path.is_file():
            raise RuntimeError(f"zic not found: path={zic_path}")
        rearguard_path = work_directory / "rearguard.zi"
        generate_rearguard(data_directory, rearguard_path)
        zoneinfo_directory = work_directory / "zoneinfo"
        zoneinfo_directory.mkdir()
        zic_command = [
            str(zic_path),
            "-b",
            "slim",
            "-d",
            str(zoneinfo_directory),
            str(rearguard_path),
        ]
        run_command(zic_command)
        zone_data = collect_zone_data(zoneinfo_directory)
        concatenated, tzname_source = build_outputs(zone_data)
        write_outputs(version, concatenated, tzname_source, data_directory / "LICENSE")
        unique_count = len(zone_data)
        name_count = sum(len(names) for names in zone_data.values())
        print(
            f"generated timezone data: version={version} names={name_count} "
            f"unique={unique_count} bytes={len(concatenated)}"
        )
        print(f"wrote {CONCATENATED_PATH}")
        print(f"wrote {TZNAME_PATH}")
        print(f"wrote {VERSION_PATH}")
        print(f"wrote {LICENSE_PATH}")
        print("run: cargo test --workspace")


if __name__ == "__main__":
    main()
