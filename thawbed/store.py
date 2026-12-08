"""冻组解冻投递床 —— 持久化状态机（仅标准库）。

持久化只靠一份 append-only 事记卷（journal，逐笔 fsync）：
启动时整卷回放重建内存状态，不存在“状态文件 + 日志”双写对不上的缝。

解冻投递是一笔**原子批次**：
  PREPARE（钉死将投计划与成员）→ 逐条 PROGRESS → COMMIT。
进程在 COMMIT 前被杀，重启回放时该批次仍是 prepared：
  所有“投递中”成员一律回卷为“积压”，组维持冻结，并补一条「半截回卷」事记。
于是任务侧永远看不到“已投递”的半截幽灵。
"""
from __future__ import annotations

import json
import os
import threading
from datetime import datetime, timezone
from pathlib import Path

# ---------------------------------------------------------------- 常量与词汇
FROZEN = "冻结"
RUNNING = "运行"
PENDING = "积压"            # 待投
DELIVERING = "投递中"       # 批次已起、未提交（崩溃即回卷）
DELIVERED = "已投递"
DROPPED = "已折叠作废"      # 折叠档里被同名最后一笔顶替者
DISCARDED = "已丢弃"

FIFO = "fifo"
COALESCE = "coalesce"
VALID_MODES = (FIFO, COALESCE)

VALID_SIGNALS = ("USR1", "TERM", "HUP", "USR2", "INT")


def now_ts() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


class StoreError(ValueError):
    """业务规则违例（路由层映射为 4xx）。"""


# ---------------------------------------------------------------- 计划算法
def build_plan(pending: list[dict], mode: str) -> list[dict]:
    """把一组按注入先后排好的待投信号，钉成解冻将投计划。

    返回保留原序的条目列表，每条带 keep 标记；不在这里重排，只做标记。
      * fifo     ：严格注入先后全量投出，全 keep。
      * coalesce ：同名折叠只留**最后一笔**（最后注入者顶替所有早先同名），
                    存活者按其最后注入位置（即原注入序）排列。
    两档互斥、不可串：fifo 绝不折叠，coalesce 绝不全量。
    """
    if mode not in VALID_MODES:
        raise StoreError(f"未知投递口档: {mode!r}（只认 {VALID_MODES}）")
    ordered = sorted(pending, key=lambda s: s["id"])
    if mode == FIFO:
        return [
            {
                "sid": s["id"],
                "task_id": s["task_id"],
                "sig": s["sig"],
                "keep": True,
                "reason": "fifo-全量先入先出",
            }
            for s in ordered
        ]
    # coalesce：同名只留最后一笔
    last_idx: dict[str, int] = {}
    for i, s in enumerate(ordered):
        last_idx[s["sig"]] = i
    plan = []
    for i, s in enumerate(ordered):
        keep = last_idx[s["sig"]] == i
        plan.append(
            {
                "sid": s["id"],
                "task_id": s["task_id"],
                "sig": s["sig"],
                "keep": keep,
                "reason": "coalesce-同名留最后" if keep else "coalesce-同名被最后一笔顶替",
            }
        )
    return plan


def plan_deliver_order(plan: list[dict]) -> list[dict]:
    """从计划里取出真正会投出的条目（保持原序）。"""
    return [e for e in plan if e["keep"]]


# ---------------------------------------------------------------- 状态机
class Store:
    def __init__(self, journal_path: str | os.PathLike):
        self.journal = Path(journal_path)
        self.journal.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._delivering: set[str] = set()
        self.groups: dict[str, dict] = {}
        self.tasks: dict[str, dict] = {}
        self.signals: dict[int, dict] = {}
        self.batches: dict[str, dict] = {}
        self.events: list[dict] = []
        self._next_sid = 1
        self._next_eid = 1
        self._next_bid = 1
        self._fh = None
        self._replay()

    # ---------------------------------------------------- 日志与回放
    def _append(self, rec: dict) -> None:
        # 调用方须持锁；逐笔 fsync，确保杀进程前落盘
        line = json.dumps(rec, ensure_ascii=False)
        self._fh.write(line + "\n")
        self._fh.flush()
        os.fsync(self._fh.fileno())

    def _log_event(self, kind: str, detail: str) -> dict:
        ev = {"id": self._next_eid, "at": now_ts(), "kind": kind, "detail": detail}
        self._next_eid += 1
        self.events.append(ev)
        self._append({"t": "EVENT", "ev": ev})
        return ev

    def _replay(self) -> None:
        if self.journal.exists():
            self._fh = open(self.journal, "a", encoding="utf-8")
            with open(self.journal, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        self._apply(json.loads(line))
        else:
            self._fh = open(self.journal, "w", encoding="utf-8")
            self._seed()
        # 崩溃恢复：任何停在 prepared 的批次都未 COMMIT → 整笔回卷
        for bid, b in list(self.batches.items()):
            if b["state"] == "prepared":
                self._rollback_prepared(bid)

    def _apply(self, rec: dict) -> None:
        t = rec["t"]
        if t == "SEED":
            for g in rec["groups"]:
                self.groups[g["id"]] = dict(g)
            for task in rec["tasks"]:
                self.tasks[task["id"]] = dict(task)
        elif t == "EVENT":
            ev = rec["ev"]
            self.events.append(ev)
            self._next_eid = max(self._next_eid, ev["id"] + 1)
        elif t == "FREEZE":
            g = self.groups[rec["gid"]]
            g["frozen"] = True
            g["since"] = rec["since"]
            g["reason"] = rec["reason"]
            for task in self._tasks_of(rec["gid"]):
                task["state"] = FROZEN
        elif t == "INJECT":
            s = rec["sig"]
            self.signals[s["id"]] = dict(s)
            self._next_sid = max(self._next_sid, s["id"] + 1)
        elif t == "PREPARE":
            b = rec["batch"]
            self.batches[b["id"]] = dict(b)
            self._next_bid = max(self._next_bid, int(b["id"].split("-")[-1]) + 1)
            for sid in b["members"]:
                self.signals[sid]["status"] = DELIVERING
                self.signals[sid]["batch_id"] = b["id"]
        elif t == "PROGRESS":
            self.batches[rec["bid"]]["delivered"].append(rec["sid"])
        elif t == "ABORT":
            self._rollback_state(rec["bid"])
        elif t == "COMMIT":
            self._commit_state(rec["bid"])
        else:  # pragma: no cover - 防御
            raise StoreError(f"未知日志记录: {t}")

    def _rollback_state(self, bid: str) -> None:
        b = self.batches[bid]
        b["state"] = "aborted"
        for sid in b["members"]:
            s = self.signals[sid]
            if s["status"] == DELIVERING:
                s["status"] = PENDING
            s.pop("batch_id", None)

    def _commit_state(self, bid: str) -> None:
        b = self.batches[bid]
        b["state"] = "committed"
        keep_sids = {e["sid"] for e in b["plan"] if e["keep"]}
        for sid in b["members"]:
            s = self.signals[sid]
            s["status"] = DELIVERED if sid in keep_sids else DROPPED
            s.pop("batch_id", None)
        g = self.groups[b["group_id"]]
        g["frozen"] = False
        g["since"] = None
        g["reason"] = ""
        for task in self._tasks_of(b["group_id"]):
            if task["state"] == FROZEN:
                task["state"] = RUNNING

    def _rollback_prepared(self, bid: str) -> None:
        """崩溃重启后把未提交批次整笔回卷（落盘 ABORT + 回卷事记）。"""
        b = self.batches[bid]
        self._append({"t": "ABORT", "bid": bid})
        self._rollback_state(bid)
        delivered = len(b.get("delivered", []))
        self._log_event(
            "半截回卷",
            f"批次 {bid} 在 COMMIT 前中断（已走 {delivered} 条），整笔退回积压，"
            f"{b['group_id']} 维持冻结，无半截已投递幽灵",
        )

    def _seed(self) -> None:
        groups = [
            {"id": "grp-alpha", "name": "前台服务组甲", "note": "种子甲组",
             "frozen": False, "since": None, "reason": ""},
            {"id": "grp-beta", "name": "后台批处理组乙", "note": "种子乙组",
             "frozen": False, "since": None, "reason": ""},
        ]
        tasks = [
            {"id": "task-a1", "group_id": "grp-alpha", "name": "受理主线程", "state": RUNNING},
            {"id": "task-a2", "group_id": "grp-alpha", "name": "写盘辅线程", "state": RUNNING},
            {"id": "task-b1", "group_id": "grp-beta", "name": "批跑主线程", "state": RUNNING},
            {"id": "task-b2", "group_id": "grp-beta", "name": "汇总辅线程", "state": RUNNING},
        ]
        self.groups = {g["id"]: dict(g) for g in groups}
        self.tasks = {t["id"]: dict(t) for t in tasks}
        self._append({"t": "SEED", "groups": groups, "tasks": tasks})
        self._log_event("种子", "甲乙进程组与冻组听法已落卷")

    # ---------------------------------------------------- 查询辅助
    def _tasks_of(self, gid: str) -> list[dict]:
        return [t for t in self.tasks.values() if t["group_id"] == gid]

    def _get_group(self, gid: str) -> dict:
        g = self.groups.get(gid)
        if not g:
            raise StoreError("进程组不存在")
        return g

    def _pending_of(self, gid: str) -> list[dict]:
        return [
            s for s in self.signals.values()
            if s["group_id"] == gid and s["status"] == PENDING
        ]

    # ---------------------------------------------------- 对外操作
    def snapshot_groups(self) -> list[dict]:
        with self._lock:
            out = []
            for g in sorted(self.groups.values(), key=lambda x: x["id"]):
                gg = dict(g)
                gg["task_count"] = len(self._tasks_of(g["id"]))
                out.append(gg)
            return out

    def snapshot_tasks(self, gid: str | None = None) -> list[dict]:
        with self._lock:
            vals = list(self.tasks.values())
            if gid:
                vals = [t for t in vals if t["group_id"] == gid]
            return [dict(t) for t in sorted(vals, key=lambda x: x["id"])]

    def snapshot_signals(self, gid: str | None = None) -> list[dict]:
        with self._lock:
            vals = list(self.signals.values())
            if gid:
                vals = [s for s in vals if s["group_id"] == gid]
            return [dict(s) for s in sorted(vals, key=lambda x: x["id"])]

    def snapshot_events(self, limit: int | None = None) -> list[dict]:
        with self._lock:
            vals = [dict(e) for e in self.events]
            return vals[-limit:] if limit else vals

    def freeze_group(self, gid: str, reason: str = "") -> dict:
        with self._lock:
            g = self._get_group(gid)
            if g["frozen"]:
                raise StoreError("该组已冻结")
            since = now_ts()
            g.update(frozen=True, since=since, reason=reason or "人工挂起")
            for t in self._tasks_of(gid):
                t["state"] = FROZEN
            self._append({"t": "FREEZE", "gid": gid, "since": since,
                          "reason": reason or "人工挂起"})
            self._log_event("挂起", f"{gid} 已冻结")
            return dict(g)

    def inject_signal(self, gid: str, task_id: str, sig: str) -> dict:
        sig = (sig or "").upper()
        if sig not in VALID_SIGNALS:
            raise StoreError(f"只认信号 {VALID_SIGNALS}，收到 {sig!r}")
        with self._lock:
            t = self.tasks.get(task_id)
            if not t or t["group_id"] != gid:
                raise StoreError("任务不在该组")
            g = self._get_group(gid)
            # 冻结期注入 → 进待投预览；解冻出手时才由批次决定命运。
            # 投递批次飞行中注入的新笔不进已钉死的批次，落为新的积压。
            status = PENDING if g["frozen"] else DELIVERED
            sid = self._next_sid
            self._next_sid += 1
            rec = {
                "id": sid, "group_id": gid, "task_id": task_id,
                "sig": sig, "status": status,
            }
            self.signals[sid] = dict(rec)
            self._append({"t": "INJECT", "sig": rec})
            self._log_event("信号", f"{task_id} {sig} -> {status}")
            return dict(rec)

    def preview(self, gid: str, mode: str) -> dict:
        """解冻手旁的「将投预览」：只读，不改任何状态（禁只改预览字）。"""
        with self._lock:
            g = self._get_group(gid)
            if not g["frozen"]:
                raise StoreError("该组未冻结，无解冻将投预览")
            if gid in self._delivering:
                raise StoreError("该组解冻批次飞行中，预览口已封板")
            pending = self._pending_of(gid)
            plan = build_plan(pending, mode)
            deliver = plan_deliver_order(plan)
            return {
                "group_id": gid,
                "mode": mode,
                "frozen": True,
                "pending_count": len(pending),
                "plan": plan,
                "deliver_order": [{"sid": e["sid"], "sig": e["sig"],
                                   "task_id": e["task_id"]} for e in deliver],
                "deliver_sigs": [e["sig"] for e in deliver],
                "dropped": [{"sid": e["sid"], "sig": e["sig"]}
                            for e in plan if not e["keep"]],
            }

    def thaw(self, gid: str, mode: str, kill_after: int | None = None,
             step_sleep: float = 0.0) -> dict:
        """解冻出手：按口档钉计划 → 实投 → 原子提交。"""
        if mode not in VALID_MODES:
            raise StoreError(f"未知投递口档: {mode!r}（只认 {VALID_MODES}）")
        with self._lock:
            g = self._get_group(gid)
            if not g["frozen"]:
                raise StoreError("该组未冻结")
            if gid in self._delivering:
                raise StoreError("该组已有解冻批次在飞行")
            pending = self._pending_of(gid)
            plan = build_plan(pending, mode)
            bid = f"batch-{self._next_bid}"
            self._next_bid += 1
            members = [e["sid"] for e in plan]
            batch = {
                "id": bid, "group_id": gid, "mode": mode, "state": "prepared",
                "plan": plan, "members": members, "delivered": [],
                "kill_after": kill_after,
            }
            self.batches[bid] = batch
            self._delivering.add(gid)
            for sid in members:
                self.signals[sid]["status"] = DELIVERING
                self.signals[sid]["batch_id"] = bid
            self._append({"t": "PREPARE", "batch": batch})
            self._log_event(
                "解冻预备",
                f"{gid} 批次 {bid} 口档={mode}，待投 {len(members)} 笔，"
                f"将投 {len(plan_deliver_order(plan))} 笔",
            )

        try:
            deliver = plan_deliver_order(plan)
            for idx, entry in enumerate(deliver, start=1):
                with self._lock:
                    sid = entry["sid"]
                    self.batches[bid]["delivered"].append(sid)
                    self._append({"t": "PROGRESS", "bid": bid, "sid": sid})
                    self._log_event(
                        "投递",
                        f"{gid} {entry['task_id']} <- {entry['sig']} "
                        f"(sid={sid}, 序 {idx}/{len(deliver)}, 档={mode})",
                    )
                if step_sleep:
                    # 睡眠在锁外，给飞行中追加/并发操作留出真实竞态窗口
                    threading.Event().wait(step_sleep)
                if kill_after is not None and idx == kill_after:
                    # 演练用：模拟 API 在实投途中被 fixtures 脚本杀掉。
                    # PROGRESS 已 fsync 落盘，但 COMMIT 未写 → 重启必回卷。
                    self._log_event(
                        "中断",
                        f"批次 {bid} 投递到第 {idx} 笔时 API 被杀（演练）",
                    )
                    os._exit(2)

            with self._lock:
                self._append({"t": "COMMIT", "bid": bid})
                self._commit_state(bid)
                self._log_event(
                    "解冻合缝",
                    f"{gid} 批次 {bid} 已提交：实投 {len(deliver)} 笔，"
                    f"折叠作废 {len(plan) - len(deliver)} 笔，冻组合缝同向",
                )
                result = {
                    "batch_id": bid, "group_id": gid, "mode": mode,
                    "committed": True,
                    "deliver_sigs": [e["sig"] for e in deliver],
                    "delivered": [dict(self.signals[e["sid"]]) for e in deliver],
                    "dropped_sids": [e["sid"] for e in plan if not e["keep"]],
                    "group": dict(self.groups[gid]),
                }
            return result
        finally:
            with self._lock:
                self._delivering.discard(gid)

    def seam_verify(self) -> dict:
        """冻组合缝：冻态/任务态/批次/收信四方同向核对。"""
        with self._lock:
            issues: list[str] = []
            for g in self.groups.values():
                gid = g["id"]
                tasks = self._tasks_of(gid)
                if g["frozen"]:
                    bad = [t["id"] for t in tasks if t["state"] != FROZEN]
                    if bad:
                        issues.append(f"{gid} 已冻但任务未冻: {','.join(bad)}")
                else:
                    bad = [t["id"] for t in tasks if t["state"] == FROZEN]
                    if bad:
                        issues.append(f"{gid} 未冻但任务仍冻: {','.join(bad)}")
                # 幽灵检查：解冻了的组不许残留投递中；冻结组不许出现已投递
                for s in self.signals.values():
                    if s["group_id"] != gid:
                        continue
                    if s["status"] == DELIVERING:
                        issues.append(f"{gid} 残留半截投递中信号 sid={s['id']}")
                    if g["frozen"] and s["status"] == DELIVERED:
                        issues.append(f"{gid} 冻结中出现已投递 sid={s['id']}")
            for b in self.batches.values():
                if b["state"] == "prepared":
                    issues.append(f"批次 {b['id']} 停在 prepared 未收口")
            return {"ok": not issues, "issues": issues,
                    "groups": self.snapshot_groups()}
