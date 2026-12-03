import argparse
import io
import tarfile
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo


SOURCE = Path(__file__).resolve().parent
WINDOWS = ("Install-LatencyScalp.cmd", "Install-LatencyScalp.ps1", "remote-install.sh")
MACOS = ("Install-LatencyScalp.command", "remote-install.sh")
LINUX = ("Install-LatencyScalp.desktop", *MACOS)
FOLDER = "LatencyScalp-hosting.com"


def launcher_mode(name):
    return 0o755 if name.endswith((".command", ".desktop")) else 0o644


def launcher_bytes(name):
    data = (SOURCE / name).read_bytes().replace(b"\r\n", b"\n")
    return data.replace(b"\n", b"\r\n") if name.endswith((".cmd", ".ps1")) else data


def write_zip(path, names):
    with ZipFile(path, "w") as archive:
        for name in names:
            entry = ZipInfo(f"{FOLDER}/{name}")
            entry.create_system = 3  # Preserve executable permissions on macOS.
            entry.external_attr = (0o100000 | launcher_mode(name)) << 16
            archive.writestr(entry, launcher_bytes(name), compress_type=ZIP_DEFLATED)


def write_linux_tar(path):
    with tarfile.open(path, "w:gz") as archive:
        for name in LINUX:
            data = launcher_bytes(name)
            entry = tarfile.TarInfo(f"{FOLDER}/{name}")
            entry.mode = launcher_mode(name)
            entry.size = len(data)
            archive.addfile(entry, io.BytesIO(data))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Package the hosting.com SSH launchers.")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    write_zip(args.output / "LatencyScalp-hosting-windows.zip", WINDOWS)
    write_zip(args.output / "LatencyScalp-hosting-macos.zip", MACOS)
    write_linux_tar(args.output / "LatencyScalp-hosting-linux.tar.gz")
