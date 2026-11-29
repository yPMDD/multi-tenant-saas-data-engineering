FROM python:3.11-slim-bookworm AS minio-binaries
ARG TARGETARCH
RUN pip install --no-cache-dir zstandard==0.25.0
COPY docker/install_minio.py /tmp/install_minio.py
RUN python /tmp/install_minio.py "$TARGETARCH"

FROM python:3.11-slim-bookworm AS minio
COPY --from=minio-binaries /usr/local/bin/minio /usr/local/bin/mc /usr/local/bin/
ENTRYPOINT ["minio"]

FROM python:3.11-slim-bookworm AS spark
COPY --from=minio-binaries /usr/local/bin/mc /usr/local/bin/
ENV SPARK_SCALA_VERSION=2.12 JAVA_HOME=/opt/java SPARK_HOME=/opt/spark PYSPARK_PYTHON=/usr/local/bin/python
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps bash tini \
    && ln -s /usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture) /opt/java \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyspark==3.5.7 jupyterlab==4.4.9 \
    && ln -s "$(python -c 'import pathlib,pyspark;print(pathlib.Path(pyspark.__file__).parent)')" /opt/spark \
    && curl -fsSL --retry 3 https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar -o /opt/spark/jars/hadoop-aws-3.3.4.jar \
    && curl -fsSL --retry 3 https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar
WORKDIR /projet
ENTRYPOINT ["tini","--"]
