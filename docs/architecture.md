# Paddock Telemetry Lakehouse

## Goal

The Paddock Telemetry Lakehouse is a production-style data platform designed to automatically ingest, validate, reconcile, transform and serve motorsport telemetry collected from multiple racing simulator workstations.

The platform provides a single source of truth for simulator telemetry, session metadata, race results and driver performance analytics.

---

## Core Components

Edge Layer
- Python Agent
- ACC Shared Memory
- Optional MoTeC
- Optional Results

Streaming Layer
- Redpanda

Storage Layer
- MinIO
- PostgreSQL

Transformation Layer
- Polars
- Spark (future)

Orchestration
- Prefect

Serving Layer
- FastAPI
- Dashboard

Monitoring
- Prometheus
- Grafana
