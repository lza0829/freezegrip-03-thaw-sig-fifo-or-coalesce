"""plan 运行器共享逻辑：吐「将投预览」并驱动实投，落三份证据文件。

每个 plan 目录的 run.py 只声明口档（fifo/coalesce），本模块负责：
  1. 在该目录的 .state/ 下拉起独立 API 进程；
  2. 搭甲冻结 + USR1/TERM/USR1 三笔待投；
  3. 取**将投预览**落 deliver_preview.json（API 实返，不手写、不改字）；
  4. 驱动**实投**，把任务侧收信落 task_receipt.json、投递事记序落 delivery_events.json；
  5. 校验预览序 == 实投序 == 收信序 == 事记序，四处同向；
  6. 附「口对调」反证：同构三笔走另一档，结果必须反过来。
"""
from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from thawbed.harness import (  # noqa: E402
    ApiServer, Check, assert_seam, scenario_alpha_three,
    sig_sequence, interpret_receipt, FIFO, COALESCE,
)


def _write_json(path: Path, payload) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
                    encoding="utf-8")


def run_plan(plan_dir: Path, mode: str) -> int:
    plan_dir = plan_dir.resolve()
    state_dir = plan_dir / ".state"
    # 每次运行从空 journal 起步，避免重跑时旧批次被回放而累积（证据 JSON 保留在 plan 目录）
    if state_dir.exists():
        shutil.rmtree(state_dir)
    state_dir.mkdir(parents=True, exist_ok=True)
    chk = Check(f"{plan_dir.name} · 口档={mode}")
    srv = ApiServer(state_dir).start()
    client = srv.client()
    try:
        sids = scenario_alpha_three(client)

        # 1) 将投预览（只读，API 实返）
        preview = client.preview("grp-alpha", mode)
        _write_json(plan_dir / "deliver_preview.json", preview)

        # 2) 驱动实投
        result = client.thaw("grp-alpha", mode)

        # 3) 任务侧收信解释
        receipt = interpret_receipt(client.signals("grp-alpha"))
        _write_json(plan_dir / "task_receipt.json", {
            "mode": mode,
            "received_count": len(receipt),
            "sig_sequence": [r["sig"] for r in receipt],
            "receipt": receipt,
        })

        # 4) 事记卷投递序（只取本批次投递事记）
        batch_events = [
            {"id": e["id"], "kind": e["kind"], "detail": e["detail"]}
            for e in client.events()
            if e["kind"] in ("解冻预备", "投递", "解冻合缝")
        ]
        _write_json(plan_dir / "delivery_events.json", batch_events)

        # ---- 四处同向断言 ----
        preview_order = preview["deliver_sigs"]
        chk.eq(preview_order, result["deliver_sigs"],
               "将投预览序 == 实投序")
        chk.eq(result["deliver_sigs"], sig_sequence(client.signals("grp-alpha")),
               "实投序 == 任务侧收信序")
        logged = [e for e in batch_events if e["kind"] == "投递"]
        log_sigs = []
        for e in logged:
            marker = " <- "
            i = e["detail"].index(marker) + len(marker)
            log_sigs.append(e["detail"][i:].split(" ")[0])
        chk.eq(log_sigs, preview_order, "事记投递序 == 将投预览序")
        chk.eq(len(log_sigs), len(preview_order), "事记投递条数 == 将投条数")

        if mode == FIFO:
            chk.eq(preview_order, ["USR1", "TERM", "USR1"],
                   "fifo 三笔全投，序 USR1-TERM-USR1")
            chk.eq(preview["dropped"], [], "fifo 无折叠作废")
        else:
            chk.eq(preview_order, ["TERM", "USR1"],
                   "coalesce 折叠后仅 TERM-USR1")
            chk.eq([d["sid"] for d in preview["dropped"]], [sids[0]],
                   "coalesce 首笔 USR1 作废，末笔 USR1 保留")
        assert_seam(client, chk)

        # ---- 口对调反证：同构三笔走另一档，必须反过来 ----
        other = COALESCE if mode == FIFO else FIFO
        swap_dir = state_dir / "swap"
        swap_dir.mkdir(exist_ok=True)
        srv_swap = ApiServer(swap_dir).start()
        c2 = srv_swap.client()
        try:
            scenario_alpha_three(c2)
            swapped = c2.thaw("grp-alpha", other)
            chk.that(swapped["deliver_sigs"] != preview_order,
                     f"口对调到 {other} 后次序反过来: {swapped['deliver_sigs']}")
            chk.eq(swapped["deliver_sigs"],
                   (["TERM", "USR1"] if mode == FIFO else ["USR1", "TERM", "USR1"]),
                   "口对调反证次序符合另一档")
            assert_seam(c2, chk)
        finally:
            srv_swap.stop()

        ok = chk.finish()
        _write_json(plan_dir / "run_result.json", {
            "mode": mode, "ok": ok,
            "deliver_sigs": result["deliver_sigs"],
            "dropped_sids": result["dropped_sids"],
            "evidence": ["deliver_preview.json", "task_receipt.json",
                         "delivery_events.json"],
        })
        return 0 if ok else 1
    finally:
        srv.stop()
