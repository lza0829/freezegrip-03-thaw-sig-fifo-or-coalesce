"""冻组解冻投递床 —— HTTP API（标准库 ThreadingHTTPServer）。

与现有 Freezegrip 后端同构的中文端点，并新增本题所需：
  GET  /api/将投预览?group_id=&mode=   解冻手旁投递次序口（只读，不改状态）
  POST /api/组/{gid}/解冻出手           按口档（fifo/coalesce）驱动实投（原子批次）
  POST /api/组/{gid}/挂起  /api/组/{gid}/信号
  GET  /api/信号 /api/事记 /api/合缝 /api/任务 /api/组 /api/健康

实投途中可由 kill_after 让进程自行 os._exit，配合 fixtures 脚本演练
“杀 API → 拉起 → 无半截幽灵”。
"""
from __future__ import annotations

import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs, unquote

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from thawbed.store import Store, StoreError, FIFO, VALID_MODES  # noqa: E402


def _make_handler(store: Store):
    class Handler(BaseHTTPRequestHandler):
        server_version = "Thawbed/1.0"

        def log_message(self, *args):  # 静默默认访问日志
            pass

        # -------------------------------------------------- 工具
        def _send(self, code: int, payload):
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _body(self) -> dict:
            length = int(self.headers.get("Content-Length") or 0)
            if not length:
                return {}
            raw = self.rfile.read(length)
            try:
                data = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError as e:
                raise StoreError(f"请求体不是合法 JSON: {e}")
            if not isinstance(data, dict):
                raise StoreError("请求体须为 JSON 对象")
            return data

        def _err(self, e: Exception, code: int = 400):
            self._send(code, {"detail": str(e)})

        # -------------------------------------------------- 路由
        def do_GET(self):
            try:
                u = urlparse(self.path)
                # 客户端对中文段做了 percent-encode，这里统一解码回中文再路由
                path = unquote(u.path)
                q = {k: v[0] for k, v in parse_qs(u.query).items()}
                p = path
                if p == "/api/健康":
                    return self._send(200, {"产品": "冻组-解冻投递床", "状态": "正常"})
                if p == "/api/组":
                    return self._send(200, store.snapshot_groups())
                if p == "/api/任务":
                    return self._send(200, store.snapshot_tasks(q.get("group_id")))
                if p == "/api/信号":
                    return self._send(200, store.snapshot_signals(q.get("group_id")))
                if p == "/api/事记":
                    return self._send(200, store.snapshot_events(limit=200))
                if p == "/api/合缝":
                    return self._send(200, store.seam_verify())
                if p == "/api/将投预览":
                    gid = q.get("group_id")
                    mode = q.get("mode", FIFO)
                    if not gid:
                        raise StoreError("缺 group_id")
                    return self._send(200, store.preview(gid, mode))
                self._send(404, {"detail": f"无此端点 {p}"})
            except StoreError as e:
                self._err(e)
            except Exception as e:  # pragma: no cover - 防御
                self._err(e, 500)

        def do_POST(self):
            try:
                u = urlparse(self.path)
                p = unquote(u.path)
                body = self._body()
                # /api/组/{gid}/挂起 | 解冻出手 | 信号
                prefix = "/api/组/"
                if p.startswith(prefix):
                    rest = p[len(prefix):].split("/")
                    if len(rest) != 2:
                        return self._send(404, {"detail": "路径应为 /api/组/{gid}/{动作}"})
                    gid, action = rest
                    if action == "挂起":
                        return self._send(200, store.freeze_group(gid, body.get("reason", "")))
                    if action == "信号":
                        return self._send(
                            200,
                            store.inject_signal(gid, body.get("task_id", ""), body.get("sig", "")),
                        )
                    if action == "解冻出手":
                        mode = body.get("mode", FIFO)
                        if mode not in VALID_MODES:
                            raise StoreError(f"未知口档 {mode!r}，只认 {VALID_MODES}")
                        kill_after = body.get("kill_after")
                        step_sleep = float(body.get("step_sleep", 0.0))
                        return self._send(
                            200,
                            store.thaw(gid, mode, kill_after=kill_after, step_sleep=step_sleep),
                        )
                self._send(404, {"detail": f"无此端点 {p}"})
            except StoreError as e:
                self._err(e)
            except Exception as e:  # pragma: no cover - 防御
                self._err(e, 500)

    return Handler


def serve(journal: str, port: int) -> None:
    store = Store(journal)
    httpd = ThreadingHTTPServer(("127.0.0.1", port), _make_handler(store))
    httpd.daemon_threads = True
    print(json.dumps({"event": "ready", "port": port, "journal": journal},
                     ensure_ascii=False), flush=True)
    httpd.serve_forever()


if __name__ == "__main__":
    import argparse

    ap = argparse.ArgumentParser()
    ap.add_argument("--journal", required=True)
    ap.add_argument("--port", type=int, required=True)
    args = ap.parse_args()
    serve(args.journal, args.port)
