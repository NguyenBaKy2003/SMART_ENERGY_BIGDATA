FROM eclipse-temurin:11-jre-jammy

ARG HADOOP_VERSION=3.3.4

ENV HADOOP_HOME=/opt/hadoop
ENV HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
ENV PATH="${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin:${PATH}"
ENV HADOOP_HEAPSIZE_MAX=1024

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       curl \
       ca-certificates \
       procps \
       net-tools \
    && rm -rf /var/lib/apt/lists/*

RUN set -eux; \
    BASE_URL="https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}"; \
    ARCHIVE="hadoop-${HADOOP_VERSION}.tar.gz"; \
    curl -fSL --retry 3 "${BASE_URL}/${ARCHIVE}" -o "/tmp/${ARCHIVE}"; \
    curl -fSL --retry 3 "${BASE_URL}/${ARCHIVE}.sha512" -o /tmp/hadoop.sha512; \
    EXPECTED="$(grep -Eo '[0-9a-fA-F]{128}' /tmp/hadoop.sha512 | head -n 1 | tr 'A-F' 'a-f')"; \
    ACTUAL="$(sha512sum "/tmp/${ARCHIVE}" | cut -d ' ' -f 1)"; \
    test -n "${EXPECTED}"; \
    test "${EXPECTED}" = "${ACTUAL}"; \
    mkdir -p "${HADOOP_HOME}"; \
    tar -xzf "/tmp/${ARCHIVE}" -C "${HADOOP_HOME}" --strip-components=1; \
    rm -f "/tmp/${ARCHIVE}" /tmp/hadoop.sha512

RUN mkdir -p \
    /data/namenode \
    /data/datanode \
    /opt/hadoop/logs

WORKDIR /opt/hadoop

EXPOSE 9000 9870 9864 9866 9867

CMD ["hadoop", "version"]
