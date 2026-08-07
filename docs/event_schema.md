# Event Envelope

Every event published into Redpanda follows the same structure.

```json
{
    "event_id": "...",
    "schema_version":1,

    "event_type":"telemetry.sample",

    "source_system":"ACC",

    "agent_id":"sim-03",

    "captured_at_utc":"2026-08-08T18:00:00Z",

    "payload":{}
}
```
