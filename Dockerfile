FROM python:3.10-slim

RUN apt-get update && apt-get install -y \
    default-jre \
    procps \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

WORKDIR /app

COPY requirements_heavy.txt .
RUN pip install --no-cache-dir -r requirements_heavy.txt

COPY requirements_light.txt .
RUN pip install --no-cache-dir -r requirements_light.txt

COPY . .