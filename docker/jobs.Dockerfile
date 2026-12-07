ARG BASE_IMAGE=python:3.10-slim-bookworm@sha256:5be5aaecb962a41567bc8041f1e9e3432cb085b037fe057f9a562630b2e4b370
FROM ${BASE_IMAGE}
WORKDIR /workspace
ENV PYTHONPATH=/workspace/src
RUN pip install --no-cache-dir PyYAML==6.0.2 kafka-python==2.2.15
