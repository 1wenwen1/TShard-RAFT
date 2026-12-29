#!/usr/bin/env python3
"""Transfer repository archive and init.sh to newly provisioned ECS nodes."""

from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile

SCRIPT_DIR = Path(__file__).resolve().parent
SCRIPTS_DIR = SCRIPT_DIR.parent
REPO_ROOT = SCRIPTS_DIR.parent


def resolve_key_file() -> Path:
    env_key = os.environ.get("KEY_FILE", "").strip()
    candidates = [Path(env_key)] if env_key else []
    candidates.extend([SCRIPTS_DIR / "TShard.pem", REPO_ROOT / "TShard.pem"])
    for cand in candidates:
        if cand.is_file():
            return cand
    raise FileNotFoundError(
        f"SSH key not found; set KEY_FILE or place TShard.pem under {SCRIPTS_DIR}"
    )


def build_archive(dest_tar: Path) -> None:
    exclude_dirs = {".git", "build", ".local", "runtime", "runtime.prev", ".derived", "__pycache__", ".ruff_cache"}
    exclude_subpaths = {"scripts/libs", "scripts/bin", "scripts/tdx_binaries"}

    def filter_fn(tarinfo: tarfile.TarInfo):
        rel = Path(tarinfo.name).as_posix()
        parts = set(Path(tarinfo.name).parts)
        if parts & exclude_dirs:
            return None
        if any(rel == sub or rel.startswith(sub + "/") for sub in exclude_subpaths):
            return None
        if rel.endswith((".pem", ".key", ".pyc")) or rel.endswith("cluster_secrets.env"):
            return None
        return tarinfo

    with tarfile.open(dest_tar, "w:gz") as tf:
        tf.add(REPO_ROOT, arcname="TShard-RAFT", filter=filter_fn)


def main() -> int:
    ip_file = Path(os.environ.get("IP_FILE", SCRIPT_DIR / "priv_ip.txt"))
    if not ip_file.is_file():
        print(f"[error] IP file not found: {ip_file}", file=sys.stderr)
        return 1

    ips = [
        line.split("#", 1)[0].strip()
        for line in ip_file.read_text(encoding="utf-8").splitlines()
        if line.split("#", 1)[0].strip()
    ]
    if not ips:
        print(f"[error] no IPs found in {ip_file}", file=sys.stderr)
        return 1

    key_file = resolve_key_file()
    ssh_user = os.environ.get("SSH_USER", "root")
    init_script = SCRIPT_DIR / "init.sh"
    existing_archive = SCRIPT_DIR / "archive.tar.gz"
    ssh_opts = ["-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null"]

    with tempfile.TemporaryDirectory() as tmpdir:
        if existing_archive.is_file():
            archive_path = existing_archive
        else:
            archive_path = Path(tmpdir) / "tshard_raft.tar.gz"
            print(f"[transfer] packaging {REPO_ROOT} -> {archive_path}")
            build_archive(archive_path)

        def scp_node(ip: str) -> None:
            dest = f"{ssh_user}@{ip}:/root/"
            subprocess.run(
                ["scp", "-i", str(key_file), *ssh_opts, str(archive_path), str(init_script), dest],
                check=True,
            )
            print(f"Successfully transferred files to {ip}")

        with ThreadPoolExecutor() as executor:
            list(executor.map(scp_node, ips))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
