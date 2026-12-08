#!/usr/bin/env bash
# 一键对拍：两个口档 + 崩溃回卷 + 飞行追加 + 空待投 + 邻组隔离 + 两份 plan 实跑
# 全部仅依赖 Python 标准库，用 -I 隔离运行。
set -u
cd "$(dirname "$0")"
rc=0
run() {
  echo "############################################################"
  echo "# $1"
  echo "############################################################"
  python3 -I "$1" || rc=1
  echo
}

run full_order_deliver.py
run fold_same_name.py
run noop_empty.py
run peer_pending_safe.py
run fixtures/kill_api_mid_deliver.py
run fixtures/append_same_name_inflight.py

for plan in thaw_fifo_plan thaw_coalesce_plan; do
  echo "############################################################"
  echo "# $plan/run.py"
  echo "############################################################"
  ( cd "$plan" && python3 -I run.py ) || rc=1
  echo
done

if [ "$rc" -eq 0 ]; then
  echo "ALL CHECKS PASS"
else
  echo "SOME CHECKS FAILED"
fi
exit "$rc"
