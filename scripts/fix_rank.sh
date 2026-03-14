#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "rank rebuild strategy:"
echo "1. 从 MySQL / 快照导出 uid,score"
echo "2. 清理 Redis key: rank:score:alltime"
echo "3. 逐条执行 ZADD rank:score:alltime score uid"
echo "4. 抽样校验 TopN 与快照一致"
echo
echo "当前仓库为内存版 MVP，排行榜初始化由应用启动时根据玩家档案重建。"
