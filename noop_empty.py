"""边界：空待投 noop——冻结组没有任何待投信号时，解冻必须空转且留痕。

  * 将投预览 deliver_order 为空、pending_count=0；
  * fifo / coalesce 两档在空集合上结果一致（都不投递、都不折叠）；
  * 解冻出手不产生任何「投递」事记、不改任何信号状态；
  * 组正常解冻，冻组合缝同向。

运行：python3 -I noop_empty.py
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from thawbed.harness import Check, assert_seam, fresh_server  # noqa: E402


def main() -> int:
    chk = Check("noop_empty · 空待投解冻空转")
    srv, client, _ = fresh_server("noop-empty")
    try:
        # 两档各起一个同构空组（无任何待投），验证解冻都是 noop
        for gid, mode in (("grp-alpha", "fifo"), ("grp-beta", "coalesce")):
            client.freeze(gid, reason=f"noop {mode}")
            pv = client.preview(gid, mode)
            chk.eq(pv["pending_count"], 0, f"[{gid}/{mode}] 预览待投数为 0")
            chk.eq(pv["deliver_sigs"], [], f"[{gid}/{mode}] 将投序为空")
            chk.eq(pv["dropped"], [], f"[{gid}/{mode}] 空集合无折叠作废")

            before_signals = client.signals(gid)
            before_events = len(client.events())
            result = client.thaw(gid, mode)
            chk.eq(result["deliver_sigs"], [], f"[{gid}/{mode}] 实投为空")
            chk.eq(result["committed"], True, f"[{gid}/{mode}] 空批次仍正常提交收口")
            chk.eq(client.signals(gid), before_signals,
                   f"[{gid}/{mode}] 无信号状态被改动")
            new_events = client.events()[before_events:]
            chk.that(
                all(e["kind"] != "投递" for e in new_events),
                f"[{gid}/{mode}] 不产生任何投递事记",
            )
            chk.that(
                any(e["kind"] == "解冻合缝" for e in new_events),
                f"[{gid}/{mode}] 仍留解冻合缝事记（空转留痕）",
            )
            g = next(x for x in client.groups() if x["id"] == gid)
            chk.that(g["frozen"] is False, f"[{gid}/{mode}] 组已正常解冻")
        assert_seam(client, chk)
    finally:
        srv.stop()
    ok = chk.finish()
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
