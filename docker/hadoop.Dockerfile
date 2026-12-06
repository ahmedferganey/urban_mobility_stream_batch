ARG BASE_IMAGE=apache/hadoop:3.3.6@sha256:62a22627f35a1bbf29c721192c02fe311c93749cc43d51df01792b2ac40ff144
FROM ${BASE_IMAGE}
USER root
COPY docker/entrypoints/hdfs.sh /usr/local/bin/mobility-hdfs
ENTRYPOINT ["/usr/local/bin/mobility-hdfs"]
