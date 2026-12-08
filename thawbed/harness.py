"""测试床辅助：HTTP 客户端、API 进程生命周期、断言、收信解释。

仅标准库；所有脚本用 `python3 -I` 运行也能工作（这里显式把仓库根加进 sys.path，
不依赖当前工作目录，避免解释器从别处捡到同名模块）。
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from thawbed.store import (  # noqa: E402
    DELIVERED, DROPPED, PENDING, FIFO, COALESCE, build_plan, plan_deliver_order,
)


# ---------------------------------------------------------------- HTTP 客户端
class ApiError(RuntimeError):
    def __init__(self, status: int, detail: str):
        super().__init__(f"HTTP {status}: {detail}")
        self.status = status
        self.detail = detail


class ApiClient:
    def __init__(self, base_url: str, timeout: float = 10.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def _call(self, method: str, path: str, body=None):
        # 中文路径段做 percent-encode（query 的值一并编码），urllib 只接受 ASCII 目标
        url = self.base_url + urllib.parse.quote(path, safe="/?=&%")
        data = None
        headers = {"Content-Type": "application/json; charset=utf-8"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read().decode("utf-8")
                return json.loads(raw) if raw else None
        except urllib.error.HTTPError as e:
            raw = e.read().decode("utf-8", "replace")
            try:
                detail = json.loads(raw).get("detail", raw)
            except json.JSONDecodeError:
                detail = raw
            raise ApiError(e.code, detail) from None
        except urllib.error.URLError as e:
            raise ApiError(0, f"连不上 {url}: {e.reason}") from None

    def get(self, path):
        return self._call("GET", path)

    def post(self, path, body=None):
        return self._call("POST", path, body or {})

    # 语义化包装
    def health(self):
        return self.get("/api/健康")

    def freeze(self, gid, reason=""):
        return self.post(f"/api/组/{gid}/挂起", {"reason": reason})

    def inject(self, gid, task_id, sig):
        return self.post(f"/api/组/{gid}/信号", {"task_id": task_id, "sig": sig})

    def preview(self, gid, mode):
        return self.get(f"/api/将投预览?group_id={gid}&mode={mode}")

    def thaw(self, gid, mode, kill_after=None, step_sleep=0.0):
        body = {"mode": mode, "step_sleep": step_sleep}
        if kill_after is not None:
            body["kill_after"] = kill_after
        return self.post(f"/api/组/{gid}/解冻出手", body)

    def signals(self, gid=None):
        return self.get("/api/信号" + (f"?group_id={gid}" if gid else ""))

    def events(self):
        return self.get("/api/事记")

    def tasks(self, gid=None):
        return self.get("/api/任务" + (f"?group_id={gid}" if gid else ""))

    def groups(self):
        return self.get("/api/组")

    def verify(self):
        return self.get("/api/合缝")


# ---------------------------------------------------------------- 进程生命周期
def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class ApiServer:
    """拉起/杀掉/再拉起一个独立 API 进程，状态落在独立 journal。"""

    def __init__(self, state_dir: str | Path, port: int | None = None):
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.journal = self.state_dir / "journal.ndjson"
        self.port = port or _free_port()
        self.proc: subprocess.Popen | None = None
        # 句柄常驻，随 ApiServer 生命周期关闭，避免 ResourceWarning
        self._out = open(self.state_dir / "server.out", "a", encoding="utf-8")

    def start(self, timeout: float = 15.0) -> "ApiServer":
        if self._out.closed:  # stop() 后再拉起时重开
            self._out = open(self.state_dir / "server.out", "a", encoding="utf-8")
        # -I 隔离运行（忽略 PYTHONPATH/用户站点），故直接给脚本路径；
        # server.py 内部会把仓库根自插进 sys.path
        cmd = [sys.executable, "-I", str(ROOT / "thawbed" / "server.py"),
               "--journal", str(self.journal), "--port", str(self.port)]
        self.proc = subprocess.Popen(
            cmd, cwd=str(ROOT),
            stdout=self._out,
            stderr=subprocess.STDOUT,
        )
        client = ApiClient(self.url)
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(
                    f"API 进程提前退出 rc={self.proc.returncode}，"
                    f"见 {self.state_dir / 'server.out'}")
            try:
                client.health()
                return self
            except ApiError as e:
                last = e
                time.sleep(0.05)
        raise RuntimeError(f"API 未在 {timeout}s 内就绪: {last}")

    def kill(self, sig: int = 9) -> None:
        """SIGKILL（默认）模拟 fixtures 杀 API，不给清理机会。"""
        if not self.proc or self.proc.poll() is not None:
            return
        self.proc.send_signal(sig)
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:  # pragma: no cover
            self.proc.kill()
            self.proc.wait()
        self.proc = None

    def restart(self) -> "ApiServer":
        self.kill()
        return self.start()

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:  # pragma: no cover
                self.kill()
        self.proc = None
        if not self._out.closed:
            self._out.close()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def client(self) -> ApiClient:
        return ApiClient(self.url)


def fresh_server(name: str, root: str | Path | None = None):
    """每个场景一个全新状态目录，互不串味。返回 (server, client, state_dir)。"""
    base = Path(root) if root else Path(tempfile.mkdtemp(prefix="thawbed-"))
    state_dir = base / name
    if state_dir.exists():
        for child in state_dir.iterdir():
            child.unlink()
    srv = ApiServer(state_dir).start()
    return srv, srv.client(), state_dir


# ---------------------------------------------------------------- 场景搭建
def scenario_alpha_three(client: ApiClient, gid: str = "grp-alpha",
                         task: str = "task-a1",
                         sigs=("USR1", "TERM", "USR1")) -> list[int]:
    """甲已冻结，按注入先后挂 USR1、TERM、USR1 三笔待投，返回 sid 序。"""
    client.freeze(gid, reason="题面：甲冻结待解冻")
    sids = []
    for sig in sigs:
        rec = client.inject(gid, task, sig)
        sids.append(rec["id"])
    return sids


# ---------------------------------------------------------------- 收信解释
# 任务侧把信号解释成处理动作；同名信号各是独立一笔，按到达序触发处理。
SIG_HANDLER = {
    "USR1": "handle_usr1",
    "USR2": "handle_usr2",
    "TERM": "graceful_shutdown",
    "HUP": "reload_config",
    "INT": "interrupt_run",
}


def interpret_receipt(signals: list[dict]) -> list[dict]:
    """从信号表解释任务侧实际收信：只认已投递，按 sid（到达序）排。"""
    received = [s for s in signals if s["status"] == DELIVERED]
    received.sort(key=lambda s: s["id"])
    return [
        {"sid": s["id"], "task_id": s["task_id"], "sig": s["sig"],
         "handler": SIG_HANDLER.get(s["sig"], "unknown")}
        for s in received
    ]


def sig_sequence(signals: list[dict]) -> list[str]:
    return [r["sig"] for r in interpret_receipt(signals)]


# ---------------------------------------------------------------- 断言
class Check:
    def __init__(self, title: str):
        self.title = title
        self.lines: list[str] = []
        self.failed = 0

    def that(self, cond: bool, desc: str):
        mark = "ok" if cond else "FAIL"
        if not cond:
            self.failed += 1
        self.lines.append(f"  [{mark}] {desc}")
        return cond

    def eq(self, actual, expected, desc: str):
        ok = actual == expected
        if not ok:
            self.failed += 1
            self.lines.append(f"  [FAIL] {desc}\n         期望={expected!r}\n         实得={actual!r}")
        else:
            self.lines.append(f"  [ok] {desc} (={actual!r})")
        return ok

    def finish(self) -> bool:
        head = "PASS" if self.failed == 0 else f"FAIL({self.failed})"
        print(f"== {self.title} -> {head} ==")
        print("\n".join(self.lines))
        return self.failed == 0


def run_check(title: str, fn) -> bool:
    chk = Check(title)
    fn(chk)
    return chk.finish()


def assert_seam(client: ApiClient, chk: Check):
    v = client.verify()
    chk.that(v["ok"], f"冻组合缝同向（无撕裂/无幽灵）: {v['issues']}")
    return v["ok"]


__all__ = [
    "ApiClient", "ApiError", "ApiServer", "fresh_server",
    "scenario_alpha_three", "interpret_receipt", "sig_sequence",
    "Check", "run_check", "assert_seam",
    "DELIVERED", "DROPPED", "PENDING", "FIFO", "COALESCE",
    "build_plan", "plan_deliver_order",
]
