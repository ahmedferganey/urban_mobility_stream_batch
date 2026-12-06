# urban_mobility_stream_batch Development Guidelines

Auto-generated from all feature plans. Last updated: 2026-12-05

## Active Technologies

- Python 3.10 for job containers, Java 11 for Spark and Flink runtimes. + Docker Compose, Hadoop HDFS 3.3.6, Spark Standalone/PySpark 3.5.3, Kafka 3.9.0 in KRaft mode, Flink/PyFlink 1.20.0. Candidate versions from the brief. (001-urban-mobility-pipeline)

## Project Structure

The root `plan.md` is the technical brief. Feature design and acceptance criteria live in
`specs/001-urban-mobility-pipeline/`. The proposed application directories and Compose
services are listed in the feature implementation plan.

## Commands

Use the repository's Spec Kit scripts for planning. The feature quickstart defines the
Compose-based operator commands to implement and verify during development.

## Code Style

Use explicit Spark schemas, documented units, and deterministic station and route ordering.
Keep fixture evidence separate from measurements taken on the complete assignment dataset.

## Recent Changes

- Added the urban mobility pipeline implementation plan, data model and operator contracts.

<!-- MANUAL ADDITIONS START -->
<!-- MANUAL ADDITIONS END -->
