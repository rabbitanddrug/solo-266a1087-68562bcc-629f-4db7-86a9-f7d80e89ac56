"""单线计件 WAL 应用包。

``create_app`` 采用 PEP 562 懒加载：仅在真正需要 Flask Web 层时才导入
``app.web``；这样 ``app.store`` / ``app.wal`` 等核心模块可以在没有
安装 Flask 的解释器中被测试脚本直接导入。
"""

from __future__ import annotations

__all__ = ["create_app", "__version__"]

__version__ = "1.0.0"


def __getattr__(name: str):
    if name == "create_app":
        from .web import create_app

        return create_app
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
