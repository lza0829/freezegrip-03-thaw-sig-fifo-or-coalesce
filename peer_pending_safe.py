"""边界：邻组待投安全——甲实投时绝不能误投乙侧的待投信号。

搭景：
  * 甲组 grp-alpha 冻结，挂 USR1、TERM、USR1 三笔；
  * 乙组 grp-beta 另冻结，另挂两笔待投（HUP、TERM）；
  * 只对甲解冻（fifo 与 coalesce 各一景），断言：
      - 乙两笔始终「积压」，状态、条数一丝不动；
      - 乙组维持冻结；
      - 事记卷没有任何指向乙任务/乙组的投递记录；
      - 随后乙自行解冻，两笔仍按其自身注入序完整投出。

运行：python3 -I peer_pending_safe.py
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from thawbed.harness import (  # noqa: E402
    PENDING, Check, assert_seam, fresh_server, scenario_alpha_three,
    sig_sequence,
)

ALPHA = "grp-alpha"
BETA = "grp-beta"


def build_two_groups(client):
    scenario_alpha_three(client, ALPHA, "task-a1")
    client.freeze(BETA, reason="乙侧独立冻结")
    beta_sids = []
    for sig in ("HUP", "TERM"):
        beta_sids.append(client.inject(BETA, "task-b1", sig)["id"])
    return beta_sids


def run_case(mode: str, alpha_order: list[str], chk: Check):
    srv, client, _ = fresh_server(f"peer-safe-{mode}")
    try:
        beta_sids = build_two_groups(client)
        beta_before = {s["id"]: s["status"] for s in client.signals(BETA)}

        # 只解冻甲
        result = client.thaw(ALPHA, mode)
        chk.eq(result["deliver_sigs"], alpha_order,
               f"[{mode}] 甲实投次序符合 {mode} 口档")

        # 乙的两笔原封不动
        beta_after = {s["id"]: s["status"] for s in client.signals(BETA)}
        chk.eq(beta_after, beta_before,
               f"[{mode}] 乙侧待投状态一字未动（{beta_after}）")
        chk.eq([beta_after[i] for i in beta_sids], [PENDING, PENDING],
               f"[{mode}] 乙两笔仍全部积压，未被甲误投")
        beta_group = next(g for g in client.groups() if g["id"] == BETA)
        chk.that(beta_group["frozen"] is True, f"[{mode}] 乙组维持冻结")

        # 事记卷：本次投递事记全部属于甲任务，没有一条碰乙
        deliver_events = [e for e in client.events() if e["kind"] == "投递"]
        chk.that(all("task-b" not in e["detail"] and BETA not in e["detail"]
                     for e in deliver_events),
                 f"[{mode}] 投递事记无一条指向乙组/乙任务")
        chk.that(all("task-a1" in e["detail"] for e in deliver_events),
                 f"[{mode}] 投递事记全部指向甲任务 task-a1")

        # 乙随后自行解冻：两笔按自身注入序完整投出，证明其完好无损
        beta_result = client.thaw(BETA, "fifo")
        chk.eq(beta_result["deliver_sigs"], ["HUP", "TERM"],
               f"[{mode}] 乙自行解冻时两笔完整按 HUP-TERM 投出")
        chk.eq(sig_sequence(client.signals(BETA)), ["HUP", "TERM"],
               f"[{mode}] 乙任务侧收信序 HUP-TERM 可核")
        assert_seam(client, chk)
    finally:
        srv.stop()


def main() -> int:
    chk = Check("peer_pending_safe · 邻组待投互不误投")
    run_case("fifo", ["USR1", "TERM", "USR1"], chk)
    run_case("coalesce", ["TERM", "USR1"], chk)
    ok = chk.finish()
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
