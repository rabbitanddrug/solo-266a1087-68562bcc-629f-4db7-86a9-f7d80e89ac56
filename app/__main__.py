"""``python -m app`` 启动入口。

环境变量：
- ``DATA_DIR``        WAL 与数据所在目录（容器内为挂载的数据卷 /data）
- ``FLASK_HOST``      监听地址，默认 0.0.0.0
- ``FLASK_PORT``      监听端口，默认 8000
- ``FAULT_INJECTION=1``  开启半写强退复现接口（样例环境使用）
"""

from __future__ import annotations

import os

from .web import create_app

app = create_app()

if __name__ == "__main__":
    host = os.environ.get("FLASK_HOST", "0.0.0.0")
    port = int(os.environ.get("FLASK_PORT", "8000"))
    # 单进程 + 多线程：Store 内的锁保证 WAL 追加与归班顺序一致。
    app.run(host=host, port=port, threaded=True, debug=False, use_reloader=False)
