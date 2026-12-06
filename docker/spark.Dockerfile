ARG BASE_IMAGE=apache/spark:3.5.3-scala2.12-java11-python3-ubuntu@sha256:d0f5d63bfbbffdbec08debb4911554ba671a2fa7398374db8db314d80328f576
FROM ${BASE_IMAGE}
ENV PATH="/opt/spark/bin:${PATH}"
