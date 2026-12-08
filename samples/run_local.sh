#!/usr/bin/env bash
# 无 Docker 时的本机等价端到端样例：
#   自动准备带 Flask 的解释器，然后运行 samples/reproduce.py local。
#   该模式会真实启动 Flask 子进程、真实 HTTP、真实写 WAL/fsync、真实 SIGKILL，
#   并用同一 DATA_DIR 重启完成 A/B/C 三个故事的核对。
#
# 用法：  ./samples/run_local.sh [额外参数透传给 reproduce.py local]
# 例如：  ./samples/run_local.sh --workdir /tmp/piece-sample --port 8123
#
# 解释器查找顺序：
#   1) 环境变量 PYTHON（指定已装 Flask 的解释器）
#   2) 本仓库 .venv/bin/python
#   3) uv（自动建 .venv 并安装 requirements.txt）
#   4) python3 -m venv（需要 python3-venv；失败时给出提示）
#   5) 系统 python3 且已装 Flask
set -euo pipefail

cd "$(dirname "$0")/.."

have_flask() {
  "$1" -c 'import flask' >/dev/null 2>&1
}

if [ -n "${PYTHON:-}" ] && have_flask "$PYTHON"; then
  PYBIN="$PYTHON"
elif [ -x ".venv/bin/python" ] && have_flask ".venv/bin/python"; then
  PYBIN=".venv/bin/python"
elif command -v uv >/dev/null 2>&1; then
  echo "==> 检测到 uv：创建 .venv 并安装 requirements.txt"
  uv venv .venv
  uv pip install --python .venv/bin/python -r requirements.txt
  PYBIN=".venv/bin/python"
elif command -v python3 >/dev/null 2>&1 && python3 -m venv --help >/dev/null 2>&1; then
  echo "==> 使用 python3 -m venv 创建 .venv"
  python3 -m venv .venv
  .venv/bin/python -m pip install --upgrade pip
  .venv/bin/pip install -r requirements.txt
  PYBIN=".venv/bin/python"
elif command -v python3 >/dev/null 2>&1 && have_flask python3; then
  echo "==> 系统 python3 已装 Flask，直接使用"
  PYBIN="python3"
else
  echo "未找到可用 Flask 的解释器。请安装 Python 3.10+ 与 python3-venv/uv，" >&2
  echo "或用 PYTHON=/path/to/python（该解释器需已装 Flask）重试。" >&2
  exit 127
fi

"$PYBIN" -c "import flask; print('Flask', flask.__version__)" 2>/dev/null || \
  echo "（无法读取 Flask 版本，继续运行；如失败请检查依赖安装）"

exec "$PYBIN" samples/reproduce.py local --workdir .sample-run "$@"
