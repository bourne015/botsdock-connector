"""Read-only diagnostics. Never print token values or provider environments."""
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.request import urlopen

from . import __version__
from .token_store import ConnectorError, load_saved_connectors


def doctor(args):
    cwd = Path(args.cwd or ".").expanduser()
    report = dict(version=__version__, python=sys.version.split()[0],
                  workspace=cwd.is_dir() and os.access(cwd, os.R_OK | os.X_OK),
                  git=bool(shutil.which("git")), codex=bool(shutil.which(args.codex_bin or "codex")),
                  claude=bool(shutil.which(args.claude_bin or "claude")))
    try:
        report["registrations"] = len(load_saved_connectors(server_url=args.server, cwd=str(cwd)))
    except (OSError, ValueError, RuntimeError, ConnectorError):
        report["registrations"] = 0
    try:
        with urlopen(args.server.rstrip("/") + "/v1/console/health", timeout=4) as response:
            report["api"] = response.status == 200 and json.load(response).get("status") == "ok"
    except (ValueError, OSError):
        report["api"] = False
    report["connections"] = []
    pending = oldest = disk_bytes = 0
    for path in (Path.home() / ".botsdock" / "outbox").glob("*.sqlite"):
        disk_bytes += path.stat().st_size
        db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
        try:
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='health'").fetchone():
                row = db.execute("SELECT data FROM health WHERE id=1").fetchone()
                if row:
                    state = json.loads(row[0])
                    state["heartbeat_age_seconds"] = int(time.time()) - state.pop("timestamp")
                    report["connections"].append(state)
            pending += db.execute("SELECT COUNT(*) FROM events").fetchone()[0]
            if any(row[1] == "queued" for row in db.execute("PRAGMA table_info(events)")):
                first = db.execute("SELECT MIN(queued) FROM events WHERE queued>0").fetchone()[0]
                if first:
                    oldest = max(oldest, int(time.time() - first))
        finally:
            db.close()
    report.update(pending_events=pending, oldest_seconds=oldest, outbox_bytes=disk_bytes)
    print(json.dumps(report) if getattr(args, "json", False) else
          "\n".join(f"{key}: {value}" for key, value in report.items()))
    return int(not (report["api"] and report["registrations"] and report["workspace"]
                    and (report["codex"] or report["claude"])))


def git_review(cwd, allowed):
    if not isinstance(cwd, str) or not cwd or str(Path(cwd).resolve()) not in allowed:
        raise ValueError("Unknown workspace")
    def git(*args):
        with tempfile.TemporaryFile() as output:
            subprocess.run(["git", "--no-optional-locks", "-c", "core.fsmonitor=false", *args],
                           cwd=cwd, check=True, timeout=8, stdout=output, stderr=subprocess.DEVNULL)
            output.seek(0)
            return output.read(131073)
    status = git("status", "--short", "--branch", "--untracked-files=normal", "--", ".")
    diff = git("diff", "--no-ext-diff", "--no-textconv", "--stat", "--patch", "HEAD", "--", ".")
    return {"status": status[:16384].decode(errors="replace"),
            "diff": diff[:131072].decode(errors="replace"),
            "truncated": len(status) > 16384 or len(diff) > 131072}


def service_definition(platform):
    import plistlib
    executable = shutil.which("botsdock-connector") or str(Path.home() / '.botsdock/connector/current/bin/botsdock-connector')
    if platform == 'launchd':
        return plistlib.dumps(dict(Label='com.botsdock.connector', ProgramArguments=[executable],
                                   RunAtLoad=True, KeepAlive=True, ThrottleInterval=15,
                                   WorkingDirectory=str(Path.home()),
                                   EnvironmentVariables={'PATH': os.environ.get('PATH', '/usr/bin:/bin')})).decode()
    return f"""[Unit]
Description=BotsDock Connector
After=network-online.target

[Service]
ExecStart="{executable}"
Restart=always
RestartSec=15
WorkingDirectory=%h
Environment="PATH={os.environ.get('PATH','/usr/bin:/bin')}"

[Install]
WantedBy=default.target"""
