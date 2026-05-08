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

> macOS: the JDK shipped with macOS does not support SCTP, so M3UA refuses to bind (`UnsupportedOperationException: SCTP not supported on this platform`). Run inside Docker — see below.

## Running with Docker

Both simulators share a single image based on the in-house SCTP-capable JDK (`harbor.azerconnect.az/infra/openjdk21-lksctp/openjdk21:lksctp`). `docker-compose.yml` brings up MSC and SCP as two containers on a shared bridge network so they can address each other by service name (`scp-simulator`, `msc-simulator`).

The `target/` JAR is built outside Docker because the `azrc.az:sigtran` dependency lives in a private Maven repo that the Docker build context can't reach.

```bash
# 1. Build the JAR (use IntelliJ's bundled Maven, or a CLI mvn that has access to the azrc.az repo)
mvn -DskipTests clean package

# 2. Build the image and start both containers
docker compose up --build -d

# 3. Tail logs
docker compose logs -f msc-simulator
docker compose logs -f scp-simulator
# Or read the rotated log files:
tail -f logs/msc/simulator.log logs/scp/scp-simulator.log

# 4. Stop
docker compose down
```

Compose layout:

| Service | configRoot | M3UA bind | M3UA peer |
|---|---|---|---|
| `scp-simulator` | `config-scp/` (mounted to `/app/config`) | `0.0.0.0:2906` | `msc-simulator:2905` |
| `msc-simulator` | `config/` (mounted to `/app/config`) | `0.0.0.0:2905` | `scp-simulator:2906` |

Both `m3ua-config.yaml` files use Docker service names (`scp-simulator` / `msc-simulator`) for the peer address, which Docker's embedded DNS resolves automatically. For non-Docker host runs, change `remoteHost` to `127.0.0.1` (same-host Linux) or your peer's IP.

### Prerequisite: enable IPv6 in Docker

OpenJDK's `com.sun.nio.sctp` always opens a dual-stack `PF_INET6` SCTP socket and calls `setsockopt(IPV6_V6ONLY, false)` — there's no JVM flag to bypass this. If the container has no IPv6 the setsockopt returns `ENOPROTOOPT`, surfacing as `java.net.SocketException: Protocol not available (setsockopt failed)` in `SctpNet.socket0`.

Enable IPv6 once in **Docker Desktop → Settings → Resources → Network → Enable IPv6** (apply & restart). The compose network already declares `enable_ipv6: true` and the services flip `net.ipv6.conf.*.disable_ipv6=0` via `sysctls`, so once Docker Desktop has IPv6 the SCTP socket opens cleanly.

> Kafka and the HP scheduler are not in this compose — the MSC simulator expects them at the addresses set in `config/application.yaml`. Bring them up separately (e.g. `cd ../scheduler && make compose-up` for Redpanda + scheduler) or point the MSC at existing instances. SCP-only smoke testing (just verifying the SCTP/M3UA/SCCP/CAP plumbing) does not need Kafka or the scheduler.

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

### Local-loopback topology

The shipped `config/` and `config-scp/` are aligned for same-host SCTP loopback so the two simulators can connect without any further M3UA / SCCP changes:

```
MSC (config/)                                 SCP (config-scp/)
  M3UA: IPSP_CLIENT, linkType=CLIENT             M3UA: IPSP_SERVER, linkType=SERVER
  bind 127.0.0.1:2905 ── SCTP INIT ─────────►    bind 127.0.0.1:2906
  SPC=36, GT=994700000001         ◄──────────►   SPC=363, GT=994700000002
  outbound route: opc=36, dpc=363                outbound route: opc=363, dpc=36
```

For a real-network deployment, swap `bindHost1` / `remoteHost` / `remotePort` in both `m3ua-config.yaml` files. SCCP point codes / GTs are typically stable; rewire only when your peer's identity differs.

## Walk-through: a single MO call

Concrete example for one 60-second MO call with `testId = voice-mo-demo-001`. All Kafka messages between phone-simulator and cap-simulator use the `testId` as the key — that's how the hangup at the end correlates back to the dialogue created at the start.

```
phone-simulator      cap-simulator (MSC)        SCP                 HP scheduler
      │                     │                    │                       │
   T+0ms                    │                    │                       │
   call-event ─────────────►│                    │                       │
                            │── InitialDP ──────►│                       │
                            │◄─ RRB+ApplyCharg ──│                       │
                            │── Continue ack ────│                       │
                            │── POST /v1/timers (answer, delay 7s)  ────►│
                            │── POST /v1/timers (chunk,  delay 367s) ───►│
                            │                    │                       │
   T+7s                     │                    │                       │
                            │◄─ answer-fire kafka ──────────────────────│
                            │── O_ANSWER ERB ───►│                       │
   T+67s                    │                    │                       │
   hangup-event ───────────►│                    │                       │
                            │── final ACR ──────►│                       │
                            │── O_DISCONNECT ───►│                       │
                            │◄─ ReleaseCall ─────│                       │
                            │── DELETE /v1/timers/<chunk-uuid> ─────────►│
```

### Step 1 — phone-simulator publishes a call record

Kafka topic: `call-event-topic`. Key: `voice-mo-demo-001`. Value:
```json
{
  "serviceKey": 201,
  "smsRecord": false,
  "mtCall": false,
  "callingParty": "994501234567",
  "calledParty": "994701234567",
  "imsi": "400020012345678",
  "mscNumber": "994550000121",
  "vlrAddress": "994550000121",
  "lac": 922,
  "cellId": 1221,
  "callDuration": 60
}
```

### Step 2 — cap-simulator sends InitialDP

`CallConsumerService` consumes the record, captures the Kafka key as `testId`, and calls `gsmCamelService.initiateCall(...)`, which sends a CAP V2 InitialDP toward the SCP and registers `voice-mo-demo-001 → dialogId=12345` in the in-memory testId index.

### Step 3 — SCP responds

`ScpSimulatorListener.onCAPInitialDpIndication` returns three primitives in one TCAP transaction:

- `RequestReportBCSMEvent` requesting `O_ANSWER`, `T_ANSWER`, `O_DISCONNECT`, `T_DISCONNECT`, `O_ABANDON` (NOTIFY_AND_CONTINUE)
- `ApplyCharging` with `MaxCallPeriodDuration = 3600` (deciseconds → 6 minutes)
- `Continue`

### Step 4 — cap-simulator schedules the answer and next-chunk timers

`SimulatorCapListener.onCAPApplyCharging` (state `INITIAL`) issues two HTTP calls to the HP scheduler.

Answer timer (random 5–10s — say 7s):
```http
POST http://localhost:8080/v1/timers
Content-Type: application/json

{
  "id": "550e8400-e29b-41d4-a716-446655440001",
  "delay_ms": 7000,
  "kafka_topic": "cap-simulator-answer-fire",
  "partition_key": "12345",
  "payload": "<base64 of the TimerEvent JSON below>"
}
```
Decoded `payload`:
```json
{ "dialogId": 12345, "eventType": "ANSWER" }
```

Next-chunk timer (chunk duration + answer delay = 360 + 7 = 367 s):
```http
POST http://localhost:8080/v1/timers
Content-Type: application/json

{
  "id": "550e8400-e29b-41d4-a716-446655440002",
  "delay_ms": 367000,
  "kafka_topic": "cap-simulator-next-chunk-fire",
  "partition_key": "12345",
  "payload": "<base64 of the TimerEvent JSON below>"
}
```
Decoded `payload`:
```json
{ "dialogId": 12345, "eventType": "NEXT_CHUNK" }
```

The two UUIDs are stored on the `CallRecord` as `answerTimerId` and `nextChunkTimerId` so they can be cancelled later.

### Step 5 — answer timer fires (T+7s)

HP scheduler publishes the decoded payload to `cap-simulator-answer-fire` (key = partition_key = `12345`):
```json
{ "dialogId": 12345, "eventType": "ANSWER" }
```
`TimerFireConsumer.dispatch` → `gsmCamelService.sendAnswer(12345)` → sends `O_ANSWER` event-report-BCSM to the SCP.

### Step 6 — phone-simulator hangs up (T+67s)

Kafka topic: `hangup-event-topic`. Key: `voice-mo-demo-001`. Value:
```json
{
  "testId": "voice-mo-demo-001",
  "reason": "USER_HANGUP",
  "hungUpAt": "2026-05-08T12:01:07Z",
  "schemaVersion": 1
}
```

`HangupEventConsumer` → `gsmCamelService.onHangup("voice-mo-demo-001", "USER_HANGUP")` → looks up dialogId 12345 → `applyChargingLastReport(12345)`:
- `ApplyChargingReport` with `legActive=false` and `timeIfNoTariffSwitch ≈ 670` (67 s × 10, deciseconds since `callStartTime`)
- `O_DISCONNECT` event-report-BCSM

### Step 7 — SCP releases the dialogue (T+~67s)

`ScpSimulatorListener.onCAPApplyChargingReport` sees `legActive=false`, sends `ReleaseCall` + close.

`SimulatorCapListener.onCAPReleaseCall`:
- `timerSchedulerService.cancelTimers(callRecord)` → `DELETE /v1/timers/550e8400-...-440002` to revoke the next-chunk timer that was scheduled for T+367s (`404 Not Found` is treated as success)
- `gsmCamelService.unregisterTestId("voice-mo-demo-001")` (defensive — already removed by `onHangup`)
- `dialogue.requestClose(BASIC)`

### Driving it manually

You can drive the same flow with `rpk` (Redpanda CLI) or any Kafka producer — the HP scheduler fires the answer timer for you, so the only inputs you need to publish are the call record and the hangup:

```bash
# Step 1 — dial
rpk topic produce call-event-topic -k voice-mo-demo-001 <<'EOF'
{"serviceKey":201,"smsRecord":false,"mtCall":false,"callingParty":"994501234567","calledParty":"994701234567","imsi":"400020012345678","mscNumber":"994550000121","vlrAddress":"994550000121","lac":922,"cellId":1221,"callDuration":60}
EOF

# Wait at least answerAfterSeconds (5–10s) so cap-simulator sends O_ANSWER ERB.
# Then hang up:
rpk topic produce hangup-event-topic -k voice-mo-demo-001 <<'EOF'
{"testId":"voice-mo-demo-001","reason":"USER_HANGUP","hungUpAt":"2026-05-08T12:01:07Z","schemaVersion":1}
EOF
```

`GsmCamelService` logs `ActiveDialogs` every 50 s; tailing `logs/simulator.log` after step 1 should show the dialogue appear, then disappear after the hangup is processed.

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
