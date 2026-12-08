#!/usr/bin/env bash
# Docker Compose 端到端样例：
#   故事 A：误点换班 -> 之后正常换班 -> 按误开班号撤销（只合并两侧）-> 双单号查询 -> 重复撤销
#   故事 B：撤销半写 MERGE -> SIGKILL 强退 -> 挂原数据卷重启 -> 原两班仍在/计件不少/可再撤销
#           -> 再次重启验证已确认合并持久
#   故事 C：换班“写到一半就报错” -> 拒写期页面说明原因/已确认产量可查
#           -> 存储恢复后不重启进程继续报件/换班/并发报件 -> SIGKILL 强退
#           -> 挂原卷重启，逐笔核对已确认记录、当前班与各班产量
#
# 用法：  ./samples/docker_demo.sh
# 可选：  BASE_URL=http://127.0.0.1:8000 PYTHON=python3 ./samples/docker_demo.sh
set -euo pipefail

cd "$(dirname "$0")/.."
BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
PYTHON_BIN="${PYTHON:-python3}"

if ! command -v docker >/dev/null 2>&1; then
  echo "未找到 docker。无 Docker 环境请改用 ./samples/run_local.sh（本机直接跑同一套样例）。" >&2
  exit 127
fi
if ! docker compose version >/dev/null 2>&1; then
  echo "需要 Docker Compose v2（docker compose 子命令）。" >&2
  exit 127
fi

wait_health() {
  local url="$1"
  echo "  等待服务就绪: $url/api/health"
  for _ in $(seq 1 90); do
    if "$PYTHON_BIN" -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('$url/api/health', timeout=2).status == 200 else 1)" 2>/dev/null; then
      echo "  服务就绪。"
      return 0
    fi
    # 容器若已退出，尽早报错并打印日志
    if ! docker compose ps --status running 2>/dev/null | grep -q piece-line; then
      if ! docker compose ps 2>/dev/null | grep -q piece-line; then
        echo "容器不存在或已退出，最近日志：" >&2
        docker compose logs --tail=120 piece-line || true
        return 1
      fi
    fi
    sleep 1
  done
  echo "等待健康检查超时，最近日志：" >&2
  docker compose logs --tail=120 piece-line || true
  return 1
}

fresh_stack() {
  docker compose down -v --remove-orphans >/dev/null 2>&1 || true
  docker compose up -d --build
  wait_health "$BASE_URL"
}

echo "======================================================================"
echo " [0/9] 清理旧栈与数据卷，构建并启动 Docker Compose 栈"
echo "======================================================================"
fresh_stack

echo
echo "======================================================================"
echo " [1/9] 故事 A：误开后已正常换班；按误开班号撤销；双单号查前班号/合并产量"
echo "======================================================================"
"$PYTHON_BIN" samples/reproduce.py scenario-a --base-url "$BASE_URL"

echo
echo "======================================================================"
echo " [2/9] 重置数据卷，为故事 B 准备全新卷"
echo "======================================================================"
fresh_stack

echo
echo "======================================================================"
echo " [3/9] 故事 B 播种并触发“撤销只写半笔即强退”"
echo "======================================================================"
"$PYTHON_BIN" samples/reproduce.py scenario-b-seed --base-url "$BASE_URL"

echo
echo "======================================================================"
echo " [4/9] 挂原数据卷重启容器（docker compose restart）"
echo "======================================================================"
docker compose restart piece-line
wait_health "$BASE_URL"

echo
echo "======================================================================"
echo " [5/9] 恢复核对：原两班仍在、计件不少、半写可重做、重复撤销幂等"
echo "======================================================================"
"$PYTHON_BIN" samples/reproduce.py scenario-b-verify --base-url "$BASE_URL"

echo
echo "======================================================================"
echo " [6/9] 再次重启：已确认的合并重启后仍有效"
echo "======================================================================"
docker compose restart piece-line
wait_health "$BASE_URL"
"$PYTHON_BIN" samples/reproduce.py scenario-b-persist --base-url "$BASE_URL"

echo
echo "======================================================================"
echo " [7/9] 重置数据卷，为故事 C 准备全新卷（写到一半报错 / 同进程续写）"
echo "======================================================================"
fresh_stack
SAMPLE_DIR="$(mktemp -d)"
export SAMPLE_DIR

echo
echo "======================================================================"
echo " [8/9] 故事 C：换班写到一半失败 -> 拒写/可查 -> 不重启进程继续写 -> 强退"
echo "======================================================================"
"$PYTHON_BIN" samples/reproduce.py scenario-c-seed --base-url "$BASE_URL" --sample-dir "$SAMPLE_DIR"

echo
echo "======================================================================"
echo " [9/9] 挂原卷重启，逐笔核对已确认记录、当前班与各班产量"
echo "======================================================================"
docker compose restart piece-line
wait_health "$BASE_URL"
"$PYTHON_BIN" samples/reproduce.py scenario-c-verify --base-url "$BASE_URL" --sample-dir "$SAMPLE_DIR"

echo
echo "======================================================================"
echo " 全部 Docker 样例核对通过 ✔"
echo " 页面：$BASE_URL/   （可在页面上查看每次确认写入字节与启动恢复字节）"
echo " 日志：docker compose logs -f piece-line"
echo " 清理：docker compose down -v"
echo "======================================================================"
