#!/usr/bin/env python3
"""
KLinePilot 宿主机 macOS iMessage 轻量转发服务（零第三方依赖）
用途：
  OrbStack Linux 容器内无法直接调用 macOS Messages，本脚本运行在宿主机 Mac 上，
  接收容器发来的 POST /imessage 请求，再通过本地 osascript 调用「信息」App 发送。

启动方式（宿主机终端）：
  python3 imessage_host_relay.py

可选环境变量：
  IMESSAGE_RELAY_HOST=127.0.0.1   # 默认仅监听本机回环（OrbStack 的 host.docker.internal 可直达）
  IMESSAGE_RELAY_PORT=9911        # 默认端口 9911
  IMESSAGE_RELAY_TOKEN=你的密钥    # 可选；设置后需在 8899 看板「Webhook Bearer Token」填入相同值
"""

import hmac
import http.server
import json
import os
import subprocess
import sys

HOST = os.environ.get("IMESSAGE_RELAY_HOST", "127.0.0.1")
PORT = int(os.environ.get("IMESSAGE_RELAY_PORT", "9911"))
TOKEN = os.environ.get("IMESSAGE_RELAY_TOKEN", "").strip()

APPLESCRIPT = (
    "on run {targetBuddy, msgText}\n"
    '  tell application "Messages"\n'
    "    set targetService to 1st account whose service type = iMessage\n"
    "    set targetChat to participant targetBuddy of targetService\n"
    "    send msgText to targetChat\n"
    "  end tell\n"
    "end run"
)


def send_via_messages(target: str, message: str) -> tuple[bool, str]:
    if sys.platform != "darwin":
        return False, "imessage_host_relay.py 必须在宿主机 macOS 上运行"
    try:
        res = subprocess.run(
            ["osascript", "-e", APPLESCRIPT, target, message],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        if res.returncode == 0:
            return True, "osascript ok"
        return False, (res.stderr or res.stdout or f"rc={res.returncode}").strip()
    except subprocess.TimeoutExpired:
        return False, "macOS「信息」App 在 15 秒内未返回，请检查 App 登录状态及 macOS 自动化授权"
    except Exception as exc:
        return False, str(exc)


class RelayHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args) -> None:
        print(f"[IMSG-RELAY] {self.address_string()} - {fmt % args}", flush=True)

    def _send_json(self, code: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _check_auth(self) -> bool:
        if not TOKEN:
            return True
        auth = (self.headers.get("Authorization") or "").strip()
        expected = f"Bearer {TOKEN}"
        return hmac.compare_digest(auth, expected)

    def do_GET(self) -> None:
        if self.path == "/healthz":
            self._send_json(200, {"status": "ok", "service": "imessage-host-relay"})
            return
        self._send_json(404, {"ok": False, "error": "not_found"})

    def do_POST(self) -> None:
        if self.path != "/imessage":
            self._send_json(404, {"ok": False, "error": "not_found"})
            return
        if not self._check_auth():
            self._send_json(401, {"ok": False, "error": "unauthorized"})
            return
        try:
            length = int(self.headers.get("Content-Length") or 0)
            if length <= 0 or length > 200_000:
                raise ValueError("invalid_content_length")
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            target = str(body.get("target") or "").strip()
            message = str(body.get("message") or "").strip()
        except Exception as exc:
            self._send_json(400, {"ok": False, "error": f"bad_request: {exc}"})
            return

        if not target or not message:
            self._send_json(400, {"ok": False, "error": "target 和 message 均不能为空"})
            return

        print(f"[IMSG-RELAY] received POST /imessage target={target} len={len(message)}", flush=True)
        ok, detail = send_via_messages(target, message)
        print(f"[IMSG-RELAY] send result ok={ok} detail={detail}", flush=True)
        self._send_json(200 if ok else 502, {"ok": ok, "detail": detail})


def main() -> int:
    server = http.server.ThreadingHTTPServer((HOST, PORT), RelayHandler)
    print(f"[IMSG-RELAY] listening on http://{HOST}:{PORT}/imessage (token={'enabled' if TOKEN else 'disabled'})", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
