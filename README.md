# MQTT Edge Schema Guard

A broken sensor payload should die at the broker. In most MQTT
deployments the broker forwards whatever it receives, and the first component that notices a
truncated JSON document or a missing field is a consumer: a parser throws, a reading is stored as
`0.0`, or a dashboard draws a spike. This repository is a .NET 10 reference implementation that
puts a schema check inside an embedded MQTTnet broker and leaves range checks to the processor.
Every rejected message goes to `quarantine/{deviceId}/errors` with its validation errors, and an
API reads it back from there. Aspire runs the whole thing and ships traces, metrics and logs to its
dashboard.

## Architecture

```mermaid
flowchart LR
    chaos["chaos-simulator<br/>60 msg/s, 24 devices"]
    broker["edge-broker<br/>MQTTnet + schema guard"]
    proc["telemetry-processor<br/>range rules"]
    db[("SQLite (WAL)<br/>readings")]
    q[["quarantine/{deviceId}/errors"]]
    insp["quarantine-inspector<br/>/api/quarantine"]
    dash["Aspire dashboard"]

    chaos -- "sensors/{id}/telemetry" --> broker
    broker -- "structurally valid only" --> proc
    proc -- valid --> db
    broker -- "stage = broker" --> q
    proc -- "stage = processor" --> q
    q --> insp

    chaos -. OTLP .-> dash
    broker -. OTLP .-> dash
    proc -. OTLP .-> dash
    insp -. OTLP .-> dash
```

The broker, the processor and the inspector use the same MessageValidation pipeline shape (tracing, metrics, type resolution,
safe deserialization, FluentValidation, failure handling, handler dispatch). Only the failure
behavior and the validators differ.

### Two gates

| Stage | Where | Rejects | Why here |
|---|---|---|---|
| `broker` | `EdgeBroker.Host` (`server.UseMessageValidation`) | Content-type not `application/json`, malformed JSON, missing required field, empty or >64-char `deviceId`, missing `timestamp` | Structural defects are never useful to any subscriber. Blocking them at ingress means no consumer has to defend against them, and an MQTT v5 publisher gets a PUBACK with reason code `0x99` (PayloadFormatInvalid). |
| `processor` | `TelemetryProcessor.Worker` (client-side pipeline) | `TemperatureC` outside [-40, 85], `HumidityPct` outside [0, 100], `BatteryV` outside [2.5, 4.2], `Timestamp` more than 5 minutes in the future | These rules change with the sensor model or the business, so they live in the service that owns the data. |

Missing fields are caught at the broker because `EdgeJson.Options` sets
`RespectRequiredConstructorParameters` and `RespectNullableAnnotations`: a missing `batteryV` fails
deserialization instead of becoming `0`.

## Quickstart

Prerequisite: .NET 10 SDK. No Docker; every resource is a .NET project.

```bash
dotnet run --project src/AppHost
```

The console prints the dashboard URL with a login token
(`Dashboard:  https://localhost:17017/login?t=...`). Open it. Within a few seconds
all four resources are running and the chaos simulator is publishing.

The inspector's HTTP port is assigned by Aspire. On the Resources page, click the `Quarantine` link
on the `quarantine-inspector` row; that opens `/api/quarantine`. Use that base address below:

```bash
INSPECTOR=http://localhost:<port>

curl "$INSPECTOR/api/quarantine?take=5"
curl "$INSPECTOR/api/quarantine?stage=processor&take=5"
curl "$INSPECTOR/api/quarantine?deviceId=hvac-04"
curl "$INSPECTOR/api/quarantine/stats"
curl "$INSPECTOR/api/quarantine/hvac-04"
curl -X DELETE "$INSPECTOR/api/quarantine"
```

| Endpoint | Behavior |
|---|---|
| `GET /api/quarantine?deviceId=&stage=&take=` | Newest first. `take` defaults to 50, max 500. `stage` must be `broker` or `processor`. Invalid query returns a 400 ValidationProblem. |
| `GET /api/quarantine/stats` | Totals since start or last clear: `total`, `buffered`, `byStage`, top 10 `topReasons` (by `propertyName`), top 10 `topDevices`, `since`. |
| `GET /api/quarantine/{deviceId}` | Same as the list, for one device. 404 ProblemDetails if nothing is buffered for it. |
| `DELETE /api/quarantine` | Clears the buffer and resets totals. 204. |

A real record:

```json
{
  "deviceId": "hvac-04",
  "sourceTopic": "sensors/hvac-04/telemetry",
  "stage": "broker",
  "errors": [
    {
      "propertyName": "$header.content-type",
      "errorMessage": "Content-type must be 'application/json' (was missing)."
    }
  ],
  "rawPayload": "{\"deviceId\":\"hvac-04\",...}",
  "rejectedAt": "..."
}
```

Other `propertyName` values you will see: `$payload` (malformed JSON or missing field, message
starts with `Malformed JSON:`), and `TemperatureC`, `HumidityPct`, `BatteryV`, `Timestamp` from the
processor. `rawPayload` is truncated to 2048 bytes.

The broker listens on plain TCP, port 1883 by default, so you can watch the quarantine stream
directly:

```bash
mosquitto_sub -h localhost -p 1883 -t 'quarantine/#' -V mqttv5
```

MQTTX works the same way: connect to `localhost:1883` with MQTT 5.0 and subscribe to `quarantine/#`.

## What to look at in the dashboard

Resources. Four projects: `edge-broker`, `telemetry-processor`, `quarantine-inspector`,
`chaos-simulator`. The broker and the inspector have HTTP health checks on `/health`; the other
two wait for the broker.

Metrics. Two meter families are exported: `MessageValidation` (from the library) and
`EdgeSchemaGuard.*` (from this repo).

| Resource | Instrument | Expected with default traffic |
|---|---|---|
| `chaos-simulator` | `edge.chaos.published{kind}` | ~60/s total. `valid` ~48/s; `malformed_json`, `missing_field`, `missing_header`, `out_of_range` ~3/s each. |
| `edge-broker` | `edge.broker.rejected{reason}` | `malformed` ~6/s (malformed JSON + missing field), `header` ~3/s, `schema` ~0 (the simulator never sends an empty `deviceId`). |
| `edge-broker` | `edge.broker.clients` | 3 (simulator, processor, inspector). |
| `edge-broker`, `telemetry-processor` | `messaging.validation.messages_processed`, `.succeeded`, `.failed`, `.unmapped`, `.duration` | Broker processes ~60/s and fails ~9/s. Processor sees only the ~51/s the broker let through and fails ~3/s. |
| `telemetry-processor` | `messaging.validation.dead_lettered` | ~3/s (the out-of-range spikes). |
| `telemetry-processor` | `edge.processor.persisted` | ~48/s. |

In a live run we observed about 12.8 quarantined messages per second: roughly 74% rejected at
the broker and 26% at the processor. That matches the traffic mix: three of the four bad kinds are
structural.

Traces. Every message gets a span from the `EdgeSchemaGuard.Pipeline` ActivitySource named
`validate sensors/{deviceId}/telemetry` (and `validate quarantine/{deviceId}/errors` in the
inspector). Tags: `validation.outcome` (`accepted`, `rejected`, `unmapped`), `validation.errors`,
`edge.device_id`, `messaging.client.id`. Rejected messages have error status, so filtering the
`edge-broker` traces to errors shows exactly what the gate blocked and why.

Structured logs. The simulator logs a summary every 10 seconds
(`Published 600 messages in 10s (60.0/s): valid=... malformed_json=...`). Broker rejections are
logged at Debug (`Rejected publish on {Topic} from {ClientId} ({Reason}, {ErrorCount} errors)`) to
keep the log volume sane; use the metrics and traces for those.

## How the broker blocks a message

`MessageValidation.MqttNet`'s server hook, `server.UseMessageValidation(pipeline)`, runs the
pipeline inside MQTTnet's `InterceptingPublishAsync`, but it does not stop delivery. The pipeline
cannot see the MQTTnet event args. So blocking is split in two:

1. The pipeline runs with `FailureBehavior.Custom`. Its failure handler, `BrokerRejectionHandler`,
   records a verdict for the publishing client id in a `RejectionGate`, increments
   `edge.broker.rejected`, and enqueues a `QuarantineRecord` into a bounded channel
   (`QuarantineOutbox`, 1024, drop-oldest).
2. A second `InterceptingPublishAsync` handler, registered right after, consumes the verdict and
   refuses the publish.

From `src/EdgeBroker.Host/Broker/BrokerService.cs`:

```csharp
server.UseMessageValidation(pipeline);

server.InterceptingPublishAsync += e =>
{
    if (gate.TryConsume(e.ClientId, out var reason))
    {
        e.ProcessPublish = false;
        // MQTT v5 publishers see the rejection in the PUBACK (QoS 1) instead of a silent drop.
        e.Response.ReasonCode = MqttPubAckReasonCode.PayloadFormatInvalid;
        e.Response.ReasonString = reason;
    }
    return Task.CompletedTask;
};
```

This is correct because MQTTnet 5.1 runs `InterceptingPublishAsync` handlers sequentially in
registration order and intercepts one publish at a time per client (verified with a spike), so
the verdict stored for `e.ClientId` belongs to the publish being intercepted.

Why not `FailureBehavior.ThrowException`? An exception escaping the interceptor makes MQTTnet drop
the publisher's connection. One bad reading would disconnect a device that may also be sending good
ones, and a reconnect storm is worse than the bad payload. For the same reason the broker pipeline
uses `SafeDeserializationMiddleware` instead of the stock `DeserializationMiddleware`: a JSON
exception becomes a `$payload` validation error and flows through normal failure handling. The
outbox exists so the failure handler never blocks the publisher's connection, and the quarantine
message injected by the broker (as client `edge-broker`) never re-enters the interceptor on the
same call stack.

## Repository layout

```text
src/
  AppHost/                    Aspire app model: 4 projects, MQTT endpoint on 1883
  ServiceDefaults/            OpenTelemetry, health checks, service discovery
  Contracts/                  TelemetryReading, QuarantineRecord, Topics, EdgeJson
    Mqtt/                     Client options + reconnect with back-off
    Pipeline/                 TracingMiddleware, SafeDeserializationMiddleware, STJ deserializer
  EdgeBroker.Host/
    Broker/                   MqttServer lifetime, RejectionGate, QuarantineOutbox, metrics, health
    SchemaGuard/              Pipeline wiring, content-type guard, schema validator, rejection handler
  TelemetryProcessor.Worker/
    Ingestion/                Subscribe/reconnect loop on sensors/+/telemetry
    Validation/               TelemetryRangeValidator
    Persistence/              SQLite store + handler
    Quarantine/               Dead-letter handler -> quarantine/{deviceId}/errors
  QuarantineInspector.Api/
    Features/Quarantine/      Vertical slice: Ingest/, Store/, Endpoints/, QuarantineModule.cs
  ChaosSimulator.Worker/
    Traffic/                  Deterministic traffic generator (seedable)
    Publishing/               Rate-controlled QoS 1 publisher
tests/
  IntegrationTests/           Aspire.Hosting.Testing against the real AppHost
```

Conventions:

- `Directory.Build.props`: `net10.0`, nullable enabled, `TreatWarningsAsErrors`, `AnalysisLevel`
  latest, `EnforceCodeStyleInBuild`.
- Central Package Management in `Directory.Packages.props`, with transitive pinning enabled
  (used to pin a patched `YamlDotNet`).
- Folders are organized by feature (vertical slices), not by technical layer.
- Logging uses `[LoggerMessage]` source generation; time comes from `TimeProvider`.

Configuration keys:

| Key | Default | Used by |
|---|---|---|
| `MqttPort` | 1883 | AppHost (sets the broker port and every `Mqtt:Uri`) |
| `Mqtt:Port` | 1883 | broker |
| `Mqtt:Uri` | `tcp://localhost:1883` (Aspire injects the real one) | processor, inspector, simulator |
| `Chaos:MessagesPerSecond` | 60 | simulator |
| `Chaos:Seed` | random | simulator |
| `Quarantine:Capacity` | 1000 | inspector |
| `ConnectionStrings:telemetry` | `bin/.../data/telemetry.db` | processor |

## Tests

```bash
dotnet test
```

The integration tests use `Aspire.Hosting.Testing` to boot the real AppHost: the same four
processes and the real broker, with no Docker and no mocks. The fixture starts the broker on a free
port (`MqttPort=<port>`) so a running demo on 1883 does not collide, and waits until a probe
reading shows up in the inspector before any test runs. The six tests cover:

- Malformed JSON is refused with PUBACK `PayloadFormatInvalid`, quarantined at the broker stage
  with a `$payload` error, never delivered, and the publisher stays connected.
- Valid JSON without a content-type header is refused with a `$header.content-type` error.
- A valid reading is delivered and not quarantined.
- An out-of-range reading passes the broker, then lands in quarantine at the processor stage with a
  `TemperatureC` error and is visible through `GET /api/quarantine/{deviceId}`.
- A flood of 1,000 concurrent malformed QoS 1 publishes gets 1,000 rejections, the publisher stays
  connected, and the processor still quarantines a bad reading from another device.
- `GET /api/quarantine?take=0` returns a 400 `application/problem+json`.

If every test fails at startup with "Newer version of Aspire.Hosting.AppHost required", an older
Aspire CLI install is supplying the orchestrator. Point the build at the current bundle
(`$env:AspireCliBundlePath="$env:USERPROFILE\.aspire\bundle"` in PowerShell) or remove the stale
`~/.dotnet/dcp` folder.

## Known limits and production notes

- The broker has no authentication and no TLS. It listens on plain TCP 1883. Do not expose it
  beyond a dev machine as-is; add `ValidatingConnectionAsync` and a TLS endpoint first.
- The rejection gate assumes MQTTnet processes one client's publishes sequentially and runs
  interceptors in registration order. That holds for MQTTnet 5.1 and is verified, but it is an
  implementation detail. Re-check it on every MQTTnet upgrade. The clean fix is for
  MessageValidation.MqttNet to expose the event args or set `ProcessPublish` itself.
- The verdict is keyed by client id. Two connections sharing a client id are not supported (the
  MQTT spec disconnects the older one anyway).
- The quarantine outbox is bounded at 1024 records and drops the oldest when full. Under a
  sustained flood, quarantine records are lost; the `edge.broker.rejected` counter is not.
- The inspector store is an in-memory ring buffer (`Quarantine:Capacity`, default 1000). It is lost
  on restart and is per instance. For retention, persist quarantine records to a database or log.
- The processor writes one SQLite row per message with a pooled connection. That is fine at 60 msg/s.
  Past roughly 1k msg/s, batch through a channel and insert per transaction.
- Processor quarantine publishes are best effort: if the broker drops mid-message, the reading is
  counted as dead-lettered and a warning is logged, but no record is published.
- `/health` and `/alive` are mapped only in the Development environment.

## Packages

- MessageValidation: https://www.nuget.org/packages/MessageValidation
- MessageValidation.MqttNet: https://www.nuget.org/packages/MessageValidation.MqttNet
- MessageValidation.FluentValidation: https://www.nuget.org/packages/MessageValidation.FluentValidation
- Source: https://github.com/Romain-OD/MessageValidation

Versions used here: MessageValidation 2.3.0, MQTTnet 5.1, FluentValidation 12, Aspire 17.0.2.
