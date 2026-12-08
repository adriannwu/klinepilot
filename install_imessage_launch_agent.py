#!/usr/bin/env python3
"""Install the iMessage relay for the current macOS GUI user."""

import os
import plistlib
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

LABEL = "com.klinepilot.imessage-relay"
HEALTH_URL = "http://127.0.0.1:9911/healthz"


def main() -> None:
    if sys.platform != "darwin" or os.getuid() == 0:
        raise SystemExit("请在已登录的 Mac 用户终端运行，无需 sudo。")

    domain = f"gui/{os.getuid()}"
    service = f"{domain}/{LABEL}"
    launchctl = ["/bin/launchctl"]
    plist_path = Path.home() / "Library" / "LaunchAgents" / f"{LABEL}.plist"
    log_dir = Path.home() / "Library" / "Logs" / LABEL
    relay_path = Path(__file__).resolve().with_name("imessage_host_relay.py")
    if not relay_path.is_file():
        raise SystemExit(f"找不到转发器脚本：{relay_path}")

    loaded = subprocess.run([*launchctl, "print", service], capture_output=True).returncode == 0
    if not loaded:
        listener = subprocess.run(
            ["/usr/sbin/lsof", "-nP", "-iTCP:9911", "-sTCP:LISTEN"],
            capture_output=True,
            text=True,
        )
        if listener.returncode == 0:
            raise SystemExit(f"9911 仍被占用。请先在旧转发器窗口按 Ctrl+C。\n{listener.stdout.rstrip()}")

    environment = {"IMESSAGE_RELAY_HOST": "127.0.0.1", "IMESSAGE_RELAY_PORT": "9911"}
    token = os.environ.get("IMESSAGE_RELAY_TOKEN", "").strip()
    if token:
        environment["IMESSAGE_RELAY_TOKEN"] = token
    config = {
        "Label": LABEL,
        "ProgramArguments": [sys.executable, "-u", str(relay_path)],
        "EnvironmentVariables": environment,
        "RunAtLoad": True,
        "KeepAlive": True,
        "StandardOutPath": str(log_dir / "relay.log"),
        "StandardErrorPath": str(log_dir / "relay-error.log"),
    }
    plist_path.parent.mkdir(parents=True, exist_ok=True)
    log_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=plist_path.parent, delete=False) as output:
        temporary_path = Path(output.name)
        try:
            plistlib.dump(config, output)
            output.close()
            temporary_path.replace(plist_path)
        finally:
            temporary_path.unlink(missing_ok=True)

    if loaded:
        subprocess.run([*launchctl, "bootout", service], check=True)
    subprocess.run([*launchctl, "bootstrap", domain, str(plist_path)], check=True)

    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    for _ in range(15):
        try:
            with opener.open(HEALTH_URL, timeout=1) as response:
                if response.status == 200 and b"imessage-host-relay" in response.read():
                    print(f"{service} 已运行，健康检查通过。")
                    return
        except OSError:
            pass
        time.sleep(0.5)
    raise SystemExit(f"LaunchAgent 已注册，但健康检查失败。请查看 {log_dir / 'relay-error.log'}")


if __name__ == "__main__":
    main()
