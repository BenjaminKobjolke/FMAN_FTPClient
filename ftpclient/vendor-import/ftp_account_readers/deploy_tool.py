"""Read the FTP logins of one deploy tool config file.

The deploy tool reads the file itself (export_ftp.php), so presets, defaults and validation
stay in one place instead of a second PHP parser here.
"""

import json
import subprocess
from pathlib import Path

from ftp_account_readers import constants as c
from ftp_account_readers.helpers import parse_port
from ftp_account_readers.models import FtpAccount, FtpProtocol


def is_deploy_tool_available(tool_path: Path | None) -> bool:
    return tool_path is not None and (tool_path / c.DEPLOY_TOOL_EXPORT).is_file()


def read_deploy_tool(tool_path: Path, config_path: Path) -> list[FtpAccount]:
    """Read the logins of `config_path`, which is executed as PHP: pass trusted files only.

    Raises RuntimeError when the deploy tool rejects the config and
    subprocess.TimeoutExpired when it does not finish in time.
    """
    result = subprocess.run(
        [
            str(tool_path / c.DEPLOY_TOOL_PHP),
            str(tool_path / c.DEPLOY_TOOL_EXPORT),
            str(config_path),
        ],
        cwd=tool_path,
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
        timeout=c.DEPLOY_TOOL_TIMEOUT_SECS,
        # The flag exists on Windows only; it keeps GUI callers from flashing a console.
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    return [_to_account(entry) for entry in _parse_output(result)]


def _parse_output(result: subprocess.CompletedProcess[str]) -> list[dict[str, object]]:
    lines = result.stdout.strip().splitlines()
    try:
        entries = json.loads(lines[-1]) if result.returncode == 0 and lines else None
    except json.JSONDecodeError:
        entries = None
    if not isinstance(entries, list):
        output = (result.stdout + result.stderr).strip()
        raise RuntimeError(f"Deploy tool could not read the config:\n{output}")
    return entries


def _to_account(entry: dict[str, object]) -> FtpAccount:
    transfer_type = str(entry["transferType"])
    try:
        protocol = FtpProtocol(transfer_type.lower())
    except ValueError:
        raise RuntimeError(f"Deploy tool: unknown transferType '{transfer_type}'") from None
    port = entry["port"]
    return FtpAccount(
        name=str(entry["name"]),
        host=str(entry["server"]),
        user=str(entry["user"]),
        password=str(entry["password"] or ""),
        # The deploy tool reports 0 for "protocol default".
        port=parse_port(port if isinstance(port, int) and port else None, protocol),
        protocol=protocol,
        remote_dir=str(entry["root"]).rstrip("/"),
    )
