"""对拍一：全量先入先出档（fifo）——严格按注入先后全量投出。

题面断言：
  * 甲冻结，待投预览已按时间序挂 USR1、TERM、USR1 三笔；
  * 解冻出手 fifo：三笔都投递，次序可核 USR1 → TERM → USR1；
  * 将投预览 / 事记投递序 / 任务侧收信解释 / 冻组合缝 四处同向；
  * 口对调（同构三笔改走 coalesce）结果必须反过来，证明两档不串。

运行：python3 -I full_order_deliver.py
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from thawbed.harness import (  # noqa: E402
    DELIVERED, Check, assert_seam, fresh_server, interpret_receipt,
    scenario_alpha_three, sig_sequence,
)


def main() -> int:
    chk = Check("full_order_deliver · 全量先入先出 fifo")
    srv, client, _ = fresh_server("full-order")
    try:
        sids = scenario_alpha_three(client)  # [USR1, TERM, USR1] 的 sid 序

        # --- 1) 将投预览（只读，先于实投） ---
        preview = client.preview("grp-alpha", "fifo")
        chk.eq(preview["pending_count"], 3, "预览认到三笔待投")
        chk.eq(preview["deliver_sigs"], ["USR1", "TERM", "USR1"],
               "fifo 将投预览按注入序全量列出")
        chk.eq([e["sid"] for e in preview["plan"]], sids,
               "预览条目 sid 序与注入先后一致")
        chk.eq(preview["dropped"], [], "fifo 不折叠，无作废笔")
        # 预览只读：预览后状态不得被改动
        chk.that(
            all(s["status"] == "积压" for s in client.signals("grp-alpha")),
            "预览只读，待投状态原样未动（禁只改预览字）",
        )

        # --- 2) 实投驱动 ---
        result = client.thaw("grp-alpha", "fifo")
        chk.eq(result["committed"], True, "解冻批次已原子提交")
        chk.eq(result["deliver_sigs"], ["USR1", "TERM", "USR1"],
               "实投三笔且次序 USR1-TERM-USR1 可核")
        chk.eq(len(result["delivered"]), 3, "实投条数为 3，不丢不重")

        # --- 3) 事记卷投递序 ---
        deliver_events = [e for e in client.events() if e["kind"] == "投递"]
        chk.eq(len(deliver_events), 3, "事记卷留下三条投递事记")
        order_in_log = []
        for e in deliver_events:
            for sig in ("USR1", "TERM"):
                if f"<- {sig} " in e["detail"]:
                    order_in_log.append(sig)
                    break
        chk.eq(order_in_log, ["USR1", "TERM", "USR1"],
               "事记卷投递序与实投序同向")

        # --- 4) 任务侧收信解释 ---
        receipt = interpret_receipt(client.signals("grp-alpha"))
        chk.eq([r["handler"] for r in receipt],
               ["handle_usr1", "graceful_shutdown", "handle_usr1"],
               "任务侧把三笔解释成三个独立处理动作（同名不合并）")
        chk.eq(sig_sequence(client.signals("grp-alpha")),
               ["USR1", "TERM", "USR1"], "任务侧收信序 USR1-TERM-USR1")
        chk.that(
            all(s["status"] == DELIVERED for s in client.signals("grp-alpha")),
            "三笔信号最终状态均为已投递",
        )

        # --- 5) 冻组合缝 ---
        assert_seam(client, chk)

        # --- 6) 口对调：同构三笔改走 coalesce，必须反过来 ---
        srv2, client2, _ = fresh_server("full-order-swap")
        try:
            scenario_alpha_three(client2)
            swapped = client2.preview("grp-alpha", "coalesce")
            chk.eq(swapped["deliver_sigs"], ["TERM", "USR1"],
                   "口对调到 coalesce：同名 USR1 只留最后，预览变为 TERM-USR1")
            r2 = client2.thaw("grp-alpha", "coalesce")
            chk.eq(r2["deliver_sigs"], ["TERM", "USR1"],
                   "口对调后实投仅 2 笔，与 fifo 的 3 笔严格区分")
            chk.eq(sig_sequence(client2.signals("grp-alpha")), ["TERM", "USR1"],
                   "口对调后任务侧收信序反过来")
            assert_seam(client2, chk)
        finally:
            srv2.stop()
    finally:
        srv.stop()
    ok = chk.finish()
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
