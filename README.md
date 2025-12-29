#IoT Telemetry Pipeline: A Resilient Kafka–Docker Implementation

##Overview

This project presents a containerized, real-time data streaming pipeline designed to simulate IoT sensor telemetry using Apache Kafka. The primary objective of the system is to demonstrate how distributed services can be made resilient to startup synchronization issues while enabling basic performance evaluation in a controlled environment.

The pipeline follows a classic Producer–Broker–Consumer architecture and is orchestrated using Docker Compose. Particular attention has been given to handling the common startup race condition encountered in containerized distributed systems, where application services may attempt to connect to infrastructure components before they are fully initialized.

##Problem Statement

In Docker-based distributed environments, service containers often start concurrently. Message brokers such as Kafka may take several seconds to become operational even after their containers are marked as “running.” If application services attempt to connect immediately, they fail and terminate.

This project addresses that problem by implementing retry-based startup synchronization in both the producer and consumer services. Instead of failing on first connection attempt, the services continuously retry until the Kafka broker becomes available, ensuring stable and predictable startup behavior.

##System Architecture

The system consists of three loosely coupled services managed through Docker Compose:

Producer

A Python-based service that simulates an IoT device by generating temperature readings in the range of 20°C to 40°C. Each data point includes a timestamp representing the time of generation. The producer implements retry logic to handle broker unavailability during startup or temporary outages.

Broker

A single-node Apache Kafka instance coordinated by Zookeeper. Kafka acts as a distributed, fault-tolerant message broker that decouples data production from consumption.

Consumer

A Python-based service that subscribes to the Kafka topic and processes incoming telemetry in real time. In addition to consuming messages, the consumer performs end-to-end latency measurement by comparing the production timestamp with the time of consumption.

##Key Features
Resilient Startup Handling

Both producer and consumer implement retry-backoff mechanisms to gracefully handle Kafka unavailability. This behavior has been validated by restarting the Kafka container during runtime, after which the pipeline resumes normal operation without manual intervention.

Environment-Based Configuration

All connection details and topic names are injected via environment variables defined in the Docker Compose configuration. This avoids hardcoded values and improves portability across environments.

Persistent Broker State

Docker volumes are used to persist Kafka and Zookeeper data directories. This ensures that topic metadata and consumer offsets survive container restarts, reflecting real-world deployment considerations.

Latency Measurement

The consumer computes message latency by measuring the difference between message creation time and consumption time. This provides a quantitative view of pipeline performance under continuous data flow.

Lightweight Containers

The Python services are built on python:3.12-slim images to minimize container size and reduce unnecessary dependencies.

##Quick Start
Prerequisites

Docker

Docker Compose

Running the Pipeline

From the project root directory:

docker compose up --build


Once started, the producer will continuously generate sensor data and publish it to Kafka. The consumer will log received messages along with measured latency values.

Logs can be monitored using:

docker compose logs -f producer
docker compose logs -f consumer

##Performance Evaluation (Sample Observations)

The following metrics are derived from a quantitative analysis of 1,000 consecutive messages. Measurements were collected in a local single-node Docker environment running on WSL2. Results are representative of a development setup rather than a production cluster.

Average Latency: ~0.4 seconds

Minimum Observed Latency: ~0.3 seconds

Maximum Observed Latency: ~1.6 seconds

Latency variations are primarily influenced by container scheduling, local system load, and Kafka broker initialization overhead. Lower latencies are expected in optimized, multi-node deployments.

##Technical Stack

Programming Language: Python:3.11-slim

Messaging Platform: Apache Kafka with Zookeeper (Confluent Platform images)

Containerization: Docker, Docker Compose

Dependency Management: requirements.txt with pinned package versions

Project Scope

This project focuses on correctness, resiliency, and basic performance evaluation in a single-broker Kafka deployment. Horizontal scalability, multi-partition tuning, and security configurations are intentionally kept out of scope to maintain clarity and academic focus.

##Learning Outcomes

Through this project, I gained practical experience in:

Coordinating asynchronous service startup in distributed container environments

Implementing fault-tolerant connection handling in streaming applications

Measuring end-to-end latency in real-time data pipelines

Managing persistent state in containerized message brokers

##Future Improvements

Potential enhancements to extend this work toward production-level readiness include:

Implementing graceful shutdown handling to ensure producers flush buffered messages on termination

Introducing a schema registry (Avro or Protobuf) for structured data validation

Performing controlled stress testing to evaluate throughput and backpressure behavior

Exploring multi-partition topics and consumer groups for scalability analysis

##Conclusion

This project serves as a practical exploration of resilient data streaming architectures using Apache Kafka and Docker. While intentionally limited in scale, it demonstrates key principles of distributed systems, including decoupling, fault tolerance, and performance measurement, making it a solid foundation for further academic or research-oriented work.