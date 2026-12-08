"""thaw_coalesce_plan：同名折叠档。

    python3 -I run.py

拉真实 API → 吐将投预览（deliver_preview.json）→ 驱动实投 →
落任务侧收信（task_receipt.json）与事记投递序（delivery_events.json）。
"""
from __future__ import annotations

import sys
from pathlib import Path

PLAN_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(PLAN_DIR.parent))

from thawbed.plan_runner import run_plan  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(run_plan(PLAN_DIR, "coalesce"))
