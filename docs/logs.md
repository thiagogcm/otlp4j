# Gateway logs

otlp4j logs through [SLF4J](https://www.slf4j.org/). Add an SLF4J provider, such as Logback, to see the messages. Use this guide to choose the levels. To decide when to read the logs, see [Observe a gateway](observability.md#investigate-a-problem).

## Levels

| Level | What it tells you | Examples |
| --- | --- | --- |
| Error | A part of the gateway stopped working | The queue of an exporter cannot use its disk |
| Warn | Telemetry was refused or lost, or a component is failing | A destination is unreachable, a request is malformed, the memory limiter refuses telemetry, a rule of a tail sampler throws, a component outlives its time to stop |
| Info | The gateway changed state | Started and stopped, the address of each receiver and destination, a destination that works again |
| Debug | What happened to single requests | Each retry with its cause and wait, each error answer, the graph of the gateway, the time each component took to start and stop |

Every message names the component id, and the signal where there is one, as the [metrics](metrics.md#instruments) and [spans](tracing.md#attributes) do.

## Repeated warnings

A failure that affects every request would fill the log. A warning of the same kind from the same component is therefore logged at most once in 30 seconds, and at debug level in between. To count failures, use the [metrics](metrics.md#instruments).

An exporter that cannot reach its destination warns with the number of failures in a row. It logs one info message when an outage of 30 seconds or more ends, with the length of the outage and the number of failed exports.

## Loggers

Logger names are class names. These prefixes select one part of the library:

| Logger | Covers |
| --- | --- |
| `dev.nthings.otlp4j.service` | Start, stop, and the graph of the gateway |
| `dev.nthings.otlp4j.transport.internal.server` | Requests that arrive |
| `dev.nthings.otlp4j.transport.internal.client` | Exports, retries, and outages |
| `dev.nthings.otlp4j.core.delivery` | The queue: losses, redelivery, and the disk |
| `dev.nthings.otlp4j.components` | Processors and connectors |

For example, this Logback setting shows each retry and nothing else at debug level:

```xml
<logger name="dev.nthings.otlp4j.transport.internal.client" level="DEBUG"/>
```

Messages never contain header values, which can hold credentials. They can contain the error text of a destination.
