"""fixture：实投走到一半，从外部杀掉 API，再拉起，断言无半截幽灵。

用法（可被测试脚本 import，也可独立演示）：
    python3 -I fixtures/kill_api_mid_deliver.py

为什么从外部 SIGKILL：题目要求“实投走到一半 fixtures/kill_api_mid_deliver.py 杀 API”，
本 fixture 用真实信号杀独立进程（而非服务内部 os._exit 钩子），最贴近线上事故：
进程没有任何清理机会，只能靠 journal 在重启时回放收口。
"""
from __future__ import annotations

import http.client
import os
import sys
import time
import urllib.error
from pathlib import Path

# 让脚本在任意 cwd、且 `python3 -I` 下都能导入仓库内的 thawbed
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from thawbed.harness import (  # noqa: E402
    ApiServer, Check, PENDING, assert_seam, fresh_server,
    scenario_alpha_three, sig_sequence,
)


def kill_mid_delivery(server: ApiServer, client, gid: str, mode: str,
                      kill_after: int, step_sleep: float = 0.15) -> dict:
    """驱动一笔会在第 kill_after 笔实投后被杀的解冻，随后拉起并核验回卷。

    返回 dict：{"restarted": client_after_restart, "server": server,
               "before_status": ..., "after_status": ...}
    """
    # step_sleep 给外部杀手留出时间窗；kill_after 之外再用外部 SIGKILL 双保险
    try:
        client.thaw(gid, mode, kill_after=kill_after, step_sleep=step_sleep)
        raise AssertionError("解冻居然在杀进程后还返回了，演练失败")
    except (urllib.error.URLError, http.client.HTTPException, ConnectionError, OSError):
        pass  # 连接被重置/对端消失：正是 API 被杀的表现

    # 外部杀手：若内部钩子因时序没杀掉，这里补一发真实 SIGKILL
    if server.proc is not None and server.proc.poll() is None:
        server.kill(9)
    deadline = time.time() + 10
    while server.proc is not None and server.proc.poll() is None and time.time() < deadline:
        time.sleep(0.02)

    # 拉起：复用同一 journal 与端口，触发崩溃回放
    server.start()
    restarted = server.client()
    after = {s["id"]: s["status"] for s in restarted.signals(gid)}
    return {"server": server, "client": restarted, "after_status": after}


def main() -> int:
    chk = Check("kill_api_mid_deliver（外部 SIGKILL → 拉起 → 无幽灵）")
    srv, client, _ = fresh_server("fixture-kill-mid")
    try:
        sids = scenario_alpha_three(client)
        out = kill_mid_delivery(srv, client, "grp-alpha", "fifo", kill_after=2)
        client = out["client"]
        # 1) 三笔全部退回积压，没有任何“已投递/投递中”的半截幽灵
        statuses = out["after_status"]
        chk.eq([statuses[i] for i in sids], [PENDING, PENDING, PENDING],
               "重启后三笔全部退回积压")
        chk.that(
            all(v == PENDING for v in statuses.values()),
            "不存在半截已投递/投递中幽灵信号",
        )
        # 2) 组维持冻结
        g = next(g for g in client.groups() if g["id"] == "grp-alpha")
        chk.that(g["frozen"] is True, "甲组维持冻结，未被半解冻")
        # 3) 事记里留痕：中断 + 半截回卷
        kinds = [e["kind"] for e in client.events()]
        chk.that("半截回卷" in kinds, "事记卷记录「半截回卷」")
        chk.that("中断" in kinds, "事记卷记录「中断」")
        # 4) 合缝无撕裂
        assert_seam(client, chk)
        # 5) 回卷后再次正常解冻，三笔完整 FIFO 投出
        r = client.thaw("grp-alpha", "fifo")
        chk.eq(r["deliver_sigs"], ["USR1", "TERM", "USR1"],
               "回卷后再解冻，仍按 FIFO 完整投三笔")
        chk.eq(sig_sequence(client.signals("grp-alpha")),
               ["USR1", "TERM", "USR1"], "任务侧收信序 USR1-TERM-USR1 可核")
        assert_seam(client, chk)
    finally:
        srv.stop()
    ok = chk.finish()
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
