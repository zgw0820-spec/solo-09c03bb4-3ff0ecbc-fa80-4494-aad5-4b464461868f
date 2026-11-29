FROM python:3.12-slim

WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

# 8080=演练页，9091=Prometheus 替身（同镜像不同命令）
EXPOSE 8080 9091
