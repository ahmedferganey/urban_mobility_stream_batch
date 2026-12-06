ARG BASE_IMAGE=flink:1.20.0-scala_2.12-java11@sha256:a6791f80748cd11763407fc57189a7678177661dcac1f85d8450942aaa89b549
FROM ${BASE_IMAGE}
USER root
RUN apt-get update && apt-get install -y --no-install-recommends python3-dev python3-pip python3-venv curl && rm -rf /var/lib/apt/lists/*
COPY docker/requirements.lock /tmp/mobility-constraints.txt
RUN python3 -m venv /opt/pyflink && /opt/pyflink/bin/pip install --no-cache-dir -c /tmp/mobility-constraints.txt apache-flink==1.20.0
ENV PATH="/opt/pyflink/bin:${PATH}"
RUN curl -fsSL https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar -o /opt/flink/lib/kafka.jar && echo "b860724fd97d7da0901bfc3859680442f4c1aa2b35ab944407558b393a1cf93e  /opt/flink/lib/kafka.jar" | sha256sum -c -
RUN install -d -o flink -g flink /opt/flink/checkpoints
