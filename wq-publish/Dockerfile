# 水质批次修订发布台（含下游接收对账）
# 仅依赖 Flask，镜像基于精简 python:3.11-slim
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    WQ_DATA_DIR=/data \
    WQ_DOWNSTREAM_DIR=/downstream

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY wq_publish ./wq_publish
COPY wsgi.py ./

# 数据与下游目录通过 compose 挂载为命名卷，持久化 SQLite/报告/发布 CSV
RUN mkdir -p /data /downstream
VOLUME ["/data", "/downstream"]

EXPOSE 5000

# 单实例多线程：对账的接收顺序锁与 SQLite BEGIN IMMEDIATE 在单进程内保证正确性
CMD ["python", "-m", "flask", "--app", "wsgi:create_app", "run", "--host", "0.0.0.0", "--port", "5000"]
