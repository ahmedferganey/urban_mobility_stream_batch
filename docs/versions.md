# Verified foundation runtime

The Compose integration fixture completed on the local Linux Docker daemon on 2026-12-06. The following base image digests were resolved during the build and are pinned in Compose and the Dockerfiles.

| Component | Base image | Digest |
| --- | --- | --- |
| hadoop | `apache/hadoop:3.3.6` | `sha256:62a22627f35a1bbf29c721192c02fe311c93749cc43d51df01792b2ac40ff144` |
| spark | `apache/spark:3.5.3-scala2.12-java11-python3-ubuntu` | `sha256:d0f5d63bfbbffdbec08debb4911554ba671a2fa7398374db8db314d80328f576` |
| kafka | `apache/kafka:3.9.0` | `sha256:fbc7d7c428e3755cf36518d4976596002477e4c052d1f80b5b9eafd06d0fff2f` |
| flink | `flink:1.20.0-scala_2.12-java11` | `sha256:a6791f80748cd11763407fc57189a7678177661dcac1f85d8450942aaa89b549` |
| jobs | `python:3.10-slim-bookworm` | `sha256:5be5aaecb962a41567bc8041f1e9e3432cb085b037fe057f9a562630b2e4b370` |

PySpark and Spark use 3.5.3. Flink and PyFlink use 1.20.0. All 40 installed Python packages in the PyFlink runtime matched the resolved dependency lock. The jobs container ran the shared tests on Python 3.10. The Kafka connector is `flink-sql-connector-kafka-3.4.0-1.20.jar`, SHA-256 `b860724fd97d7da0901bfc3859680442f4c1aa2b35ab944407558b393a1cf93e`.

Use `scripts/start.sh` to build and start the stack, and `scripts/test.sh integration` for the fixture suite. To exercise already built images, set `MOBILITY_USE_BUILT_IMAGES=1`. [Fixture results](../reports/fixture-foundation/status.md)
