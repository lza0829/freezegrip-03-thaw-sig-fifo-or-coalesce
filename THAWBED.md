# 解冻投递床 Thawbed

验证「冻组 Freezegrip」在**解冻出手**那一刻，如何对待冻结期挂在待投预览里的信号。
全程只用 Python 标准库，`python3 -I` 即可离线运行；每个场景独立 journal、独立 API 进程。

## 1. 两个互斥口档（不能串）

冻结组甲，待投预览按注入先后挂着同构三笔：`USR1 → TERM → USR1`。

| 口档 | 编码 | 将投集合 | 实投序 | 作废 |
| --- | --- | --- | --- | --- |
| 全量先入先出 | `fifo` | 严格按注入先后**全量**投出 | `USR1, TERM, USR1`（3 笔） | 无 |
| 同名折叠 | `coalesce` | 同名只留**最后一笔**，存活者按原注入位置排 | `TERM, USR1`（2 笔） | 首笔 USR1 落「已折叠作废」，不投递 |

- 两档在同一份待投上结果严格区分：fifo 绝不折叠，coalesce 绝不全量。
- 口对调（同构三笔改走另一档）结果必须反过来，测试里都做了反证。
- 待投预览是**只读**口：只产出计划，不改任何状态（「禁只改预览字」）。

## 2. 目录与脚本职责

```
thawbed/
  store.py        append-only 事记卷状态机：计划算法 build_plan + 原子批次 + 崩溃回放
  server.py       标准库 ThreadingHTTPServer，中文端点（将投预览/解冻出手/挂起/信号/合缝…）
  harness.py      HTTP 客户端、API 进程拉起/SIGKILL/再拉起、断言、任务侧收信解释
  plan_runner.py  两个 plan 目录共享的「吐预览 → 驱动实投 → 落证据」运行器
fixtures/
  kill_api_mid_deliver.py     实投走到一半从外部 SIGKILL 杀 API，拉起后断言无半截幽灵
  append_same_name_inflight.py 实投飞行中另一线程追加同名待投，两线程不破坏口档
full_order_deliver.py   对拍 fifo：三笔全投、序 USR1-TERM-USR1，含口对调反证
fold_same_name.py       对拍 coalesce：同名留最后、TERM 仍投、中间 USR1 不投，含反证
noop_empty.py           空待投解冻空转：不投递、留合缝事记、组正常解冻
peer_pending_safe.py    乙侧另挂两笔，甲实投禁误投乙；乙随后自行解冻完整投出
thaw_fifo_plan/         plan.json + run.py，运行后落预览/收信/事记三份证据
thaw_coalesce_plan/     同上，coalesce 档
run_all.sh              一键跑全部 8 项
```

## 3. 关键正确性设计

### 原子批次 + 崩溃回卷（无半截幽灵）
解冻是一笔原子批次，状态只靠一份逐笔 `fsync` 的 append-only journal：

```
PREPARE（钉死计划与成员，成员置「投递中」）→ 逐条 PROGRESS → COMMIT
```

- COMMIT 前进程被杀（外部 SIGKILL 或内部 `os._exit` 钩子），重启回放时该批次仍是
  `prepared`：所有「投递中」成员**整笔退回积压**，组维持冻结，并补「半截回卷」事记。
- 任务侧永远看不到「已投递」的半截信号——已验证即使在**最后一笔 PROGRESS 之后**
  被杀，重启仍三笔全退、零幽灵，再解冻可完整重投。
- 不存在「状态文件 + 日志」双写对不上的缝：状态全部由 journal 回放重建。

### 飞行中注入不破坏已封板批次
批次 PREPARE 后计划与成员即固定。实投窗口内新注入的同名信号按冻结规则落为新的
「积压」，不进入本批次；已投递集合与新笔无交集。`append_same_name_inflight.py`
先轮询到批次封板（信号进入「投递中」）再注入，构造真实竞态。

### 组隔离
所有查询与批次都带 `group_id`，甲解冻只扫甲的待投；乙侧待投状态一字不动，
事记卷里没有任何指向乙任务的投递记录。

### 四处同向
将投预览序 == 实投序 == 事记卷投递序 == 任务侧收信解释序，
且 `/api/合缝` 持续核对冻态/任务态/批次/收信无撕裂。

## 4. 运行

```bash
./run_all.sh                      # 一键全跑（8 项，全 PASS 退出 0）

python3 -I full_order_deliver.py  # 单个对拍，其余同理
python3 -I fixtures/kill_api_mid_deliver.py

cd thaw_fifo_plan && python3 -I run.py        # 生成证据后回到上级目录
cd ../thaw_coalesce_plan && python3 -I run.py
```

plan 目录每次运行会清空自身 `.state/`（已 gitignore）后从空 journal 起步，可重复幂等运行；
证据 JSON（`deliver_preview.json`、`task_receipt.json`、`delivery_events.json`、
`run_result.json`）落盘保留。

## 5. 与既有后端的关系

`backend/`（FastAPI）与 `frontend/` 是原控制台，本机未装 FastAPI 且无 docker，
而本题需要反复真实地杀进程/拉起、多线程竞态、多组隔离与独立状态目录，因此在
`thawbed/` 用标准库建了同构、可离线、可崩溃演练的测试床，沿用原项目中文领域词汇
（解冻手、将投预览、事记卷、冻组合缝、积压、半截回卷）。两档的判定算法
`build_plan` 是纯函数，可直接移植回 `backend/app/services/freeze.py` 的 `thaw_group`。
