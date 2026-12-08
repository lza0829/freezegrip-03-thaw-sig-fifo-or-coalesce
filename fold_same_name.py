"""对拍二：同名折叠档（coalesce）——同名只留最后一笔，中间同名作废。

题面断言（USR1、TERM、USR1 同构三笔）：
  * 同名 USR1 只留最后一笔，TERM 仍投，中间（第一笔）USR1 不得已投递；
  * 存活者按原注入位置排：TERM（sid2）→ USR1（sid3）；
  * 被折叠笔落「已折叠作废」，绝不产生已投递幽灵；
  * 将投预览 / 事记投递序 / 任务侧收信 / 冻组合缝 同向；
  * 口对调到 fifo 必须反过来（三笔全投），证明两档不串。

运行：python3 -I fold_same_name.py
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from thawbed.harness import (  # noqa: E402
    DELIVERED, DROPPED, Check, assert_seam, fresh_server, interpret_receipt,
    scenario_alpha_three, sig_sequence,
)


def main() -> int:
    chk = Check("fold_same_name · 同名折叠 coalesce")
    srv, client, _ = fresh_server("fold-name")
    try:
        sids = scenario_alpha_three(client)  # sid1=USR1, sid2=TERM, sid3=USR1

        # --- 1) 将投预览（只读） ---
        preview = client.preview("grp-alpha", "coalesce")
        chk.eq(preview["pending_count"], 3, "预览认到三笔待投")
        chk.eq(preview["deliver_sigs"], ["TERM", "USR1"],
               "折叠预览：同名 USR1 只留最后，将投为 TERM-USR1")
        chk.eq(preview["dropped"], [{"sid": sids[0], "sig": "USR1"}],
               "预览明确标出中间（首笔）USR1 被折叠作废")
        keep_sids = [e["sid"] for e in preview["plan"] if e["keep"]]
        chk.eq(keep_sids, [sids[1], sids[2]],
               "存活者为 sid2(TERM)、sid3(USR1)，按原注入位置排序")
        chk.that(
            all(s["status"] == "积压" for s in client.signals("grp-alpha")),
            "预览只读，待投状态原样未动（禁只改预览字）",
        )

        # --- 2) 实投驱动 ---
        result = client.thaw("grp-alpha", "coalesce")
        chk.eq(result["committed"], True, "解冻批次已原子提交")
        chk.eq(result["deliver_sigs"], ["TERM", "USR1"],
               "实投仅 2 笔，次序 TERM-USR1")
        chk.eq(result["dropped_sids"], [sids[0]],
               "仅首笔 USR1 作废，TERM 与末笔 USR1 均投出")

        status = {s["id"]: s["status"] for s in client.signals("grp-alpha")}
        chk.eq(status[sids[0]], DROPPED, "首笔 USR1 = 已折叠作废（未投递）")
        chk.eq(status[sids[1]], DELIVERED, "TERM = 已投递")
        chk.eq(status[sids[2]], DELIVERED, "末笔 USR1 = 已投递（同名最后一笔）")

        # --- 3) 事记卷：只有两条投递事记，且无作废笔的投递记录 ---
        deliver_events = [e for e in client.events() if e["kind"] == "投递"]
        chk.eq(len(deliver_events), 2, "事记卷只留两条投递事记（中间 USR1 无投递）")
        logged_sids = []
        for e in deliver_events:
            marker = "sid="
            i = e["detail"].index(marker) + len(marker)
            j = i
            while j < len(e["detail"]) and e["detail"][j].isdigit():
                j += 1
            logged_sids.append(int(e["detail"][i:j]))
        chk.eq(logged_sids, [sids[1], sids[2]],
               "事记投递 sid 序 = TERM(sid2) → USR1(sid3)，无 sid1 幽灵")

        # --- 4) 任务侧收信解释：只收到两笔 ---
        receipt = interpret_receipt(client.signals("grp-alpha"))
        chk.eq([r["sid"] for r in receipt], [sids[1], sids[2]],
               "任务侧收信只含 TERM 与末笔 USR1")
        chk.eq(sig_sequence(client.signals("grp-alpha")), ["TERM", "USR1"],
               "任务侧收信序 TERM-USR1")
        chk.that(
            not any(r["sig"] == "USR1" and r["sid"] == sids[0] for r in receipt),
            "中间 USR1 绝不产生收信（无幽灵）",
        )

        # --- 5) 冻组合缝 ---
        assert_seam(client, chk)

        # --- 6) 口对调到 fifo：同构三笔必须反过来全投 ---
        srv2, client2, _ = fresh_server("fold-name-swap")
        try:
            scenario_alpha_three(client2)
            r2 = client2.thaw("grp-alpha", "fifo")
            chk.eq(r2["deliver_sigs"], ["USR1", "TERM", "USR1"],
                   "口对调到 fifo：三笔全投，与 coalesce 的 2 笔严格区分")
            chk.eq(sig_sequence(client2.signals("grp-alpha")),
                   ["USR1", "TERM", "USR1"], "对调后任务侧收信序反过来")
            assert_seam(client2, chk)
        finally:
            srv2.stop()
    finally:
        srv.stop()
    ok = chk.finish()
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
