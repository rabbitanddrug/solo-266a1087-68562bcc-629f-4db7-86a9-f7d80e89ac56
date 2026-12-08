#!/usr/bin/env bash
# 无 Docker 时的本机等价端到端样例：
#   自动准备带 Flask 的虚拟环境，然后运行 samples/reproduce.py local。
#   该模式会真实启动 Flask 子进程、真实写 WAL/fsync、真实 SIGKILL 半写撤销，
#   并以同一 DATA_DIR 重启两次完成全部核对。
#
# 用法：  ./samples/run_local.sh [额外参数透传给 reproduce.py local]
# 例如：  ./samples/run_local.sh --workdir /tmp/piece-sample --port 8123
set -euo pipefail

cd "$(dirname "$0")/.."

if [ -x ".venv/bin/python" ]; then
  PYBIN=".venv/bin/python"
elif command -v uv >/dev/null 2>&1; then
  echo "==> 检测到 uv：创建 .venv 并安装 requirements.txt"
  uv venv .venv
  uv pip install --python .venv/bin/python -r requirements.txt
  PYBIN=".venv/bin/python"
elif command -v python3 >/dev/null 2>&1; then
  echo "==> 使用 python3 -m venv 创建 .venv"
  python3 -m venv .venv
  .venv/bin/python -m pip install --upgrade pip
  .venv/bin/pip install -r requirements.txt
  PYBIN=".venv/bin/python"
else
  echo "未找到 python3。请安装 Python 3.10+ 或 uv 后重试。" >&2
  exit 127
fi

"$PYBIN" -c "import flask; print('Flask', flask.__version__)" 2>/dev/null || \
  echo "（无法读取 Flask 版本，继续运行；如失败请检查依赖安装）"

exec "$PYBIN" samples/reproduce.py local --workdir .sample-run "$@"
