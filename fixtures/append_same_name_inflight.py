"""fixture：实投飞行中再追加同名待投，两条线程不得破坏口档。

做法：一条线程驱动解冻（step_sleep 拉开实投窗口），另一条线程先轮询到批次
已经封板（待投信号进入「投递中」），再在飞行窗口内对同一任务追加同名 USR1。
冻结期追加的新笔按规则落为「积压」，不允许钻进已 PREPARE 钉死的批次；
两条线程各自的口档结果必须保持纯。
"""
from __future__ import annotations

import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from thawbed.harness import (  # noqa: E402
    Check, DELIVERED, PENDING, assert_seam, fresh_server,
    scenario_alpha_three,
)


def _wait_until_sealed(client, gid: str, sids: list[int], timeout: float = 5.0):
    """轮询直到原待投笔进入「投递中」，证明批次已 PREPARE 封板。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        cur = {s["id"]: s["status"] for s in client.signals(gid)}
        if any(cur.get(i) == "投递中" for i in sids):
            return
        time.sleep(0.01)
    raise AssertionError("等不到批次封板，竞态窗口未建立")


def append_during_flight(client, gid: str, task_id: str, sig: str,
                         sids: list[int], collected: list, append_count: int = 2):
    _wait_until_sealed(client, gid, sids)
    for _ in range(append_count):
        collected.append(client.inject(gid, task_id, sig))


def run_case(mode: str, expected_order: list[str], chk: Check):
    srv, client, _ = fresh_server(f"inflight-{mode}")
    try:
        sids = scenario_alpha_three(client)  # USR1, TERM, USR1 已在待投预览
        appended: list = []
        t = threading.Thread(
            target=append_during_flight,
            args=(client, "grp-alpha", "task-a1", "USR1", sids, appended),
        )
        t.start()
        # 每步实投睡眠 0.2s：追加线程在封板后、COMMIT 前有充足窗口落笔
        result = client.thaw("grp-alpha", mode, step_sleep=0.2)
        t.join(timeout=10)

        chk.that(len(appended) == 2, f"[{mode}] 飞行中成功追加 2 笔同名 USR1")
        # 1) 本批次口档不被飞行中追加污染
        chk.eq(result["deliver_sigs"], expected_order,
               f"[{mode}] 批次实投次序仍严格符合 {mode} 口档")
        # 2) 飞行中追加的同名笔全部仍是积压，没有混入本批次
        new_sids = {r["id"] for r in appended}
        leftovers = {s["id"]: s["status"]
                     for s in client.signals("grp-alpha") if s["id"] in new_sids}
        chk.that(all(v == PENDING for v in leftovers.values()),
                 f"[{mode}] 飞行中追加笔保持积压，未钻进已封板批次: {leftovers}")
        # 3) 已投递集合里不含新 sid（幽灵/串档检查）
        delivered_sids = {s["id"] for s in client.signals("grp-alpha")
                          if s["status"] == DELIVERED}
        chk.that(not (new_sids & delivered_sids),
                 f"[{mode}] 已投递集合与飞行追加笔无交集")
        # 4) 组已解冻，合缝无撕裂
        g = next(g for g in client.groups() if g["id"] == "grp-alpha")
        chk.that(g["frozen"] is False, f"[{mode}] 批次提交后组已解冻")
        assert_seam(client, chk)
    finally:
        srv.stop()


def main() -> int:
    chk = Check("append_same_name_inflight（飞行中追加同名，两线程不破坏口档）")
    run_case("fifo", ["USR1", "TERM", "USR1"], chk)
    run_case("coalesce", ["TERM", "USR1"], chk)
    ok = chk.finish()
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
