# cap-traffic-simulator

CAP/CAMEL traffic simulator built on the in-house `azrc.az:sigtran` stack. Single artifact, two modes:

- **MSC mode** — acts as the originating MSC, consumes call records from Kafka, drives full CAMEL call flows toward an SCP (InitialDP → ApplyChargingReport chunks → final ACR + Disconnect). Used to load-test or smoke-test a real SCP/OCS, or to drive end-to-end scenarios alongside `phone-simulator`.
- **SCP mode** — acts as a reactive SCP peer. Always grants credit. Used when the platform under test needs an SCP to be reachable but you don't want to point at production OCS.

## Architecture

```
TeleQA ──► phone-simulator ──► cap-simulator (MSC) ──► SCP (production OCS or cap-simulator in SCP mode)
                                       ▲      │
                                       │      └── HTTP POST timers ──► HP scheduler ──┐
                                       │                                              │
                                       └────── Kafka (answer-fire / next-chunk-fire / hangup) ◄─────┘
```

The MSC mode is async-driven by Kafka topics:

| Topic | Direction | Producer | Purpose |
|---|---|---|---|
| `call-event-topic` | inbound | phone-simulator | "Subscriber dialled" → cap-simulator sends InitialDP |
| `cap-simulator-answer-fire` | inbound | HP scheduler | Answer timer fired → send ANSWER ERB |
| `cap-simulator-next-chunk-fire` | inbound | HP scheduler | Next-chunk timer fired → send ApplyChargingReport |
| `hangup-event-topic` | inbound | phone-simulator | "Subscriber pressed end-call" → send final ACR + Disconnect ERB |

Outbound HTTP: `POST /v1/timers` and `DELETE /v1/timers/{id}` to the [HP scheduler](../scheduler).

The Kafka **key** on `call-event-topic` and `hangup-event-topic` is a `testId` — that's how cap-simulator correlates a hangup to the dialogue created earlier.

## Build

```bash
mvn clean package
```

Produces `target/azerconnect-cap-simulator-1.0-jar-with-dependencies.jar`.

## Running

Both modes use the same JAR. The mode comes from `application.yaml` inside the chosen `configRoot`.

### MSC mode

```bash
java -DconfigRoot=./config -jar target/azerconnect-cap-simulator-1.0-jar-with-dependencies.jar
```

Requires:
- Kafka broker at `kafkaBootstrapServers` reachable
- HP scheduler at `schedulerBaseUrl` reachable (`http://localhost:8080` by default)
- Three Kafka topics created: `call-event-topic`, `cap-simulator-answer-fire`, `cap-simulator-next-chunk-fire`, `hangup-event-topic`
- M3UA peer (an SCP) reachable at the address in `config/m3ua-config.yaml`

### SCP mode

```bash
java -DconfigRoot=./config-scp -jar target/azerconnect-cap-simulator-1.0-jar-with-dependencies.jar
```

Requires:
- M3UA peer (the MSC) reachable at the address in `config-scp/m3ua-config.yaml`

No Kafka, no HTTP scheduler, no producer — SCP is purely reactive.

> Tip: a single JVM holds a singleton `Configuration`, so you can't run MSC and SCP in the same process. Use two terminals / two JVMs.

## End-to-end test setup

Wire up the full stack on a single host:

```bash
# Terminal 1 — HP scheduler
cd ../scheduler && make compose-up

# Terminal 2 — Kafka (use the redpanda from scheduler's compose, or your own)

# Terminal 3 — cap-simulator in SCP mode (test SCP)
java -DconfigRoot=./config-scp -jar target/...jar

# Terminal 4 — cap-simulator in MSC mode
java -DconfigRoot=./config -jar target/...jar

# Terminal 5 — phone-simulator
cd ../phone-simulator && ./gradlew bootRun

# Terminal 6 — TeleQA, then drive a test scenario
```

Before the first run you'll need to update `config-scp/m3ua-config.yaml` and `config-scp/sccp-config.yaml` with real network addresses and point codes for your test environment — the values shipped are loopback placeholders.

## Configuration

Each `configRoot` directory contains four files:

| File | Purpose |
|---|---|
| `application.yaml` | Top-level: mode, GTs, Kafka topics & groups, scheduler URL, throttling |
| `m3ua-config.yaml` | M3UA: ASPs, application servers, routes |
| `sccp-config.yaml` | SCCP: point codes, MTP SAPs, entity sets, GT translators |
| `log4j.properties` | Logging |

Key MSC-mode knobs:

| Key | Default | Notes |
|---|---|---|
| `mode` | `msc` | `msc` or `scp` |
| `kafkaBootstrapServers` | — | e.g. `10.220.1.24:9092` |
| `kafkaConsumerGroupId` | `cap-simulator` | Group for `callEventTopic` |
| `callEventTopic` | — | Where phone-simulator publishes "subscriber dialled" |
| `schedulerBaseUrl` | `http://localhost:8080` | HP scheduler base URL |
| `tps` | — | Soft throttle: log + sleep 1s once `tps` records have been processed in a poll batch |
| `localGt` / `remoteGt` | — | Cap-simulator's and SCP's E.164 global titles |
| `mcc` / `mnc` | `400`/`02` | Mobile country/network for cell info |
| `callServiceKey` / `smsServiceKey` / `roamingServiceKey` / `roamingMtServiceKey` | 201/205/200/101 | CAP service keys used in InitialDP |
| `smscAddress` | `994500000344` | SMSC address for SMS InitialDP |

SCP-mode knobs:

| Key | Default | Notes |
|---|---|---|
| `mode` | `msc` | Set to `scp` |
| `scpChunkDeciseconds` | `3600` | Granted call period per ApplyCharging chunk in 100 ms units (3600 = 6 min) |
| `localGt` / `remoteGt` | — | Mirror of MSC's, swapped |

## Wire formats

**Call record** (`call-event-topic`, key = `testId`, value = JSON `CallRecord`):
```json
{
  "serviceKey": 201, "smsRecord": false, "mtCall": false,
  "callingParty": "994501234567", "calledParty": "994701234567",
  "imsi": "400020012345678",
  "mscNumber": "994550000121", "vlrAddress": "994550000121",
  "lac": 922, "cellId": 1221, "callDuration": 60
}
```

**Timer fire payload** (cap-simulator-answer-fire, cap-simulator-next-chunk-fire — published by HP scheduler):
```json
{ "dialogId": 12345, "eventType": "ANSWER" }
```

**Hangup event** (`hangup-event-topic`, key = `testId`):
```json
{ "testId": "voice-mo-001", "reason": "USER_HANGUP", "hungUpAt": "2026-05-08T12:00:00Z", "schemaVersion": 1 }
```

## Operational notes

- Active dialogues are logged every 50 s under the logger `GsmCamelService` / `ScpService`.
- The MSC mode's TPS throttle uses `max.poll.records = tps` and sleeps the remainder of 1 s after each poll batch — actual throughput approaches but does not exceed `tps`.
- All HP scheduler timer IDs created for a call are cancelled in `onCAPReleaseCall`. The `testId → dialogId` index is cleaned up on hangup and defensively on release.
- SCP mode always grants credit. To exercise call-rejection or mid-call-disconnect scenarios, extend `ScpSimulatorListener` with rejection knobs.

## Project layout

```
config/                        # MSC-mode runtime config
config-scp/                    # SCP-mode runtime config
src/main/java/azerconnect/az/simulator/
  SigtranInitializer.java      # entry point — dispatches by mode
  client/SchedulerClient.java  # HTTP client for HP scheduler
  config/                      # Configuration + M3UA/SCCP property singletons
  dto/                         # CallRecord, HangupEvent, TimerEvent
  enums/                       # CallState, EventType
  listener/
    SimulatorCapListener.java  # MSC-mode CAP user
    ScpSimulatorListener.java  # SCP-mode CAP user
  service/
    GsmCamelService.java       # MSC orchestrator: stack + listeners + InitialDP senders
    ScpService.java            # SCP orchestrator: stack + listener
    CallConsumerService.java   # MSC: consume call-event-topic
    TimerFireConsumer.java     # MSC: consume answer-fire / next-chunk-fire
    HangupEventConsumer.java   # MSC: consume hangup-event-topic
    TimerSchedulerService.java # MSC: facade over SchedulerClient
  utils/SmsReferenceGenerator.java
```
