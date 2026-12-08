FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    DATA_DIR=/data \
    FLASK_HOST=0.0.0.0 \
    FLASK_PORT=8000 \
    FAULT_INJECTION=1

WORKDIR /srv

# 先装依赖，利用层缓存
COPY requirements.txt /srv/requirements.txt
RUN pip install --no-cache-dir -r /srv/requirements.txt

# 应用代码（samples/ 与 tests/ 只在宿主机上运行，不进镜像）
COPY app /srv/app

# WAL 数据卷挂载点
RUN mkdir -p /data
VOLUME ["/data"]

EXPOSE 8000

# 容器内健康检查（不依赖 curl）
HEALTHCHECK --interval=2s --timeout=3s --start-period=4s --retries=30 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/api/health', timeout=3).status==200 else 1)"

CMD ["python", "-m", "app"]
