FROM apache/spark:3.5.1

USER root
RUN apt-get update && apt-get install -y python3 python3-pip && rm -rf /var/lib/apt/lists/*
RUN pip3 install --no-cache-dir hdfs
RUN mkdir -p /tmp/ivy /opt/spark/work-dir && chmod -R 777 /tmp/ivy /opt/spark/work-dir
USER 185
