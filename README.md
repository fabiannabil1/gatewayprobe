# gatewayprobe

End-to-end tests for IoT pipelines, written in YAML. One scenario can publish a sensor reading over MQTT, then check what arrived in Kafka, in the database and in the REST API. It can also cut the network, drop a gateway or run a hundred of them, and check that nothing was lost.

[Bahasa Indonesia](README.id.md) | [Guide for AI agents](probe/src/main/resources/io/github/gatewayprobe/guide.md)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/overview-dark.svg">
  <img src="docs/images/overview-light.svg" alt="gatewayprobe sends readings to the MQTT broker and checks MQTT, Kafka, the database and the REST API">
</picture>

```yaml
- name: a reading travels from gateway to Kafka, database and API
  vars: {pond: "pond-${runId}", id: "${uuid}"}
  steps:
    - mqtt.publish:
        topic: ponds/${pond}/telemetry
        payload: {messageId: "${id}", ts: "${now}", do: 6.2, ph: 7.9, temperature: 29.5, salinity: 15}
    - kafka.expect:
        topic: telemetry.accepted
        match: {messageId: "${id}", do: 6.2}
        within: 5s
    - sql.expect:
        query: select ph from reading where message_id = ?
        params: ["${id}"]
        match: {ph: 7.9}
    - http.request:
        path: /ponds/${pond}/latest
        match: {temperature: {gte: 29, lte: 30}}
```

When a scenario fails, the report shows everything it sent and received on one clock, so you can see which hop lost or changed the message.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/report-dark.png">
  <img src="docs/images/report-light.png" alt="Report with 1 of 17 scenarios failed. A trace shows the messages in MQTT, Kafka, SQL and HTTP on one time axis">
</picture>

This is a real run with a bug planted in the example backend. A gateway sent an old reading late. Both readings reached Kafka and the database, but the API returned the late one (5.1) as the latest instead of 6.5. The bug is in the API query.

Status: 0.2, early. The YAML format may still change.

## Try it

You need Java 17 or newer (a JDK, to build) and Docker. The example is a small shrimp pond backend with Mosquitto, Kafka and PostgreSQL. Its ports are published on localhost only.

```sh
git clone https://github.com/fabiannabil1/gatewayprobe.git
cd gatewayprobe
./mvnw package
docker compose -f examples/pond/compose.yaml up -d --build --wait
java -jar probe/target/gatewayprobe-0.2.0-all.jar run examples/pond/scenarios
```

The results are in `gatewayprobe-report`:

| File | For |
|---|---|
| `report.html` | People. One file without external resources, with light and dark mode. |
| `junit.xml` | CI servers |
| `results.json` | Scripts and AI agents |

Now plant a bug and run the scenarios again. The backend accepts `dedupe`, `boundary`, `validation`, `late` and `outage`:

```sh
POND_FAULT=dedupe docker compose -f examples/pond/compose.yaml up -d --wait
```

Remove everything with `docker compose -f examples/pond/compose.yaml down`.

## Test your own system

Put a `gatewayprobe.yaml` next to your scenario files. List only the connections you use:

```yaml
mqtt:
  url: mqtts://broker.example.com:8883
  username: qa
  password: ${env.MQTT_PASSWORD}
kafka:
  bootstrap: localhost:9092
  properties: {security.protocol: PLAINTEXT}   # any Kafka client setting
http:
  baseUrl: https://api.example.com
  headers: {Authorization: "Bearer ${env.API_TOKEN}"}
sql:
  url: jdbc:postgresql://localhost:5432/app
  user: qa_readonly
  password: ${env.DB_PASSWORD}
net:
  url: http://localhost:8474                   # Toxiproxy, for outages
serial:
  port: /dev/ttyUSB0
  baud: 115200
```

Use a test environment, and a read-only database user unless you use `sql.execute`. Scenarios publish real messages, and reports contain message payloads, query results and response bodies.

| Command | What it does |
|---|---|
| `run PATH` | Runs a file or directory. `--tag smoke` selects by tag, `--report DIR` sets the output. |
| `validate PATH` | Checks the files without connecting to anything. |
| `schema` | Prints the JSON Schema of scenario files, for editor completion. |
| `guide` | Prints a short guide for AI agents. |

`run` and `validate` accept `--json`.

Exit codes: `0` all passed, `1` a scenario failed, `2` the files or the environment are unusable.

## Steps

| Step | Arguments (required in bold) |
|---|---|
| `mqtt.publish` | **`topic`**, **`payload`**, `qos` (1), `retain`, `repeat`, `interval`, `as`, `clients` |
| `mqtt.expect` | **`topic`** (wildcards allowed), `match` or `sequence`, `within` (5s), `count`, `fresh`, `retained` |
| `mqtt.expectNone` | **`topic`**, `match`, `during` (5s), `fresh`, `retained` |
| `device.connect` | **`id`**, `will`, `username`, `password`, `refused` |
| `device.drop`, `device.disconnect` | **`id`** |
| `kafka.publish` | **`topic`**, **`payload`**, `key` |
| `kafka.expect` | **`topic`**, `match` or `sequence`, `within` (5s), `count`, `fresh` |
| `kafka.expectNone` | **`topic`**, `match`, `during` (5s), `fresh` |
| `http.request` | **`path`**, `method` (GET), `headers`, `body`, `status` (200), `match`, `within`, `save` |
| `sql.expect` | **`query`**, `params`, `rows`, `match` (first row), `within` |
| `sql.execute` | **`query`**, `params` |
| `net.cut`, `net.hang` | **`proxy`** |
| `net.slow` | **`proxy`**, **`latency`**, `jitter` |
| `net.restore` | none: write `net.restore: {}` |
| `serial.write` | **`text`** |
| `serial.expect`, `serial.expectNone` | as for MQTT, without `topic` |
| `wait` | a duration, such as `500ms` |

- Listening starts before the first step, so fast replies are not missed.
- `sequence: [ON, OFF]` requires that order. Other messages may come in between.
- `fresh: true` only accepts messages since the last step that was not an expectation.
- `count` waits for the whole window and then requires exactly that many messages. Use it to catch duplicates.
- With `within`, `http.request` and `sql.expect` repeat until they pass. Do not combine it with requests that must be sent only once.
- `save: {token: access_token}` stores a response field as `${token}` for later steps. Cookies are kept within a scenario.
- Retained messages from before the scenario are ignored unless `retained: true`.
- A text payload is sent exactly as written, which lets you test broken JSON.
- `before` in a file runs before each of its scenarios. `after`, in a file or in one scenario, always runs, also after a failure.

**Matching.** Keys are dotted paths (`sensors.0.value`, or `$` for the whole document). A value means equality, and `match: ON` compares the whole message. Operators are `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `contains`, `matches`, `exists` and `type`.

**Variables.** `${runId}` is unique per scenario run, `${uuid}` is new each time, `${i}` counts repetitions and `${client}` counts clients. There are also `${now}`, `${now-1h}` and `${env.NAME:-default}`. Define your own under `vars`, or list rows under `data` to run a scenario once per row.

YAML needs quotes around text containing `?`, `{` or `,` inside `{...}`.

## Outages and gateways

Most IoT bugs appear when something goes away. This scenario from [the example](examples/pond/scenarios/outages.yaml) stops the database while readings come in:

```yaml
- name: readings sent while the database is down are stored afterwards
  vars: {pond: "pond-${runId}"}
  steps:
    - net.cut: {proxy: database}
    - mqtt.publish:
        topic: ponds/${pond}/telemetry
        payload: {messageId: "${pond}-${i}", ts: "${now}", do: 6, ph: 8, temperature: 29, salinity: 15}
        repeat: 5
    - net.restore: {}
    - sql.expect:
        query: select count(*) as n from reading where pond_id = ?
        params: ["${pond}"]
        match: {n: 5}
        within: 15s
```

The `net` steps control [Toxiproxy](https://github.com/Shopify/toxiproxy), which you place between the parts of your test system; the example's [compose file](examples/pond/compose.yaml) shows how. `cut` closes connections, `hang` keeps them open but silent, and `slow` adds latency. gatewayprobe undoes all of it after the scenario.

`device.connect` adds a virtual gateway with its own client id, login and last will. `device.drop` then loses its connection without a goodbye, so you can test what your system does when a gateway disappears. See [gateways.yaml](examples/pond/scenarios/gateways.yaml).

## Security checks

Scenarios can also cover basic API security. These are from [the example](examples/pond/scenarios/security.yaml):

```yaml
- name: a wrong token is refused
  data:
    - {authorization: Bearer wrong}
    - {authorization: Basic ZGV2OnRva2Vu}
  steps:
    - http.request: {path: /ponds/any/latest, headers: {Authorization: "${authorization}"}, status: 401}

- name: SQL in the pond id is treated as text
  steps:
    # Store a reading first: on an empty table a successful injection would also return 404.
    - mqtt.publish: {topic: "ponds/pond-${runId}/telemetry", payload: {messageId: "${uuid}", ts: "${now}", do: 6, ph: 8, temperature: 29, salinity: 15}}
    - kafka.expect: {topic: telemetry.accepted, match: {pondId: "pond-${runId}"}}
    - http.request: {path: "/ponds/x'%20OR%20'1'='1/latest", status: 404}
```

They catch simple mistakes and do not replace a security review.

## Use it with an AI agent

Any coding agent that can run commands, such as Claude Code, can write and run scenarios. Add this to the `AGENTS.md` or `CLAUDE.md` of your project, with the path to the jar:

```md
Integration tests use gatewayprobe. Before writing or running them, read the output of
`java -jar gatewayprobe-0.2.0-all.jar guide`. Scenarios are in `scenarios/`. Run them only against the local test stack.
```

Then ask for what you want tested, for example "cover the new salinity alarm, including its limits". The agent works in a loop:

1. `guide` explains the format and the rules, such as not weakening a check to make it pass.
2. `validate --json` finds mistakes without connecting to anything.
3. `run --json` returns the status, the reason and, for scenarios that did not pass, the timeline.

gatewayprobe itself calls no AI service and needs no API key. The agent does see the payloads and responses in the output, so use test data. Review the scenarios it writes like any other code.

## Use it from Java

Run scenario files as JUnit 5 tests:

```java
@TestFactory
Stream<DynamicTest> pipeline() {
    return ProbeTests.from(Path.of("scenarios"));
}
```

Or run single steps next to something else that drives your system, such as a browser with Playwright:

```java
try (Probe probe = Probe.open(Path.of("scenarios/gatewayprobe.yaml"))) {
    probe.listen("mqtt.expect", "lamp/1/set");
    probe.note("click Lamp 1");
    page.getByText("Lamp 1").click();
    probe.run("mqtt.expect", Map.of("topic", "lamp/1/set", "match", "ON"));
    Reports.write(Path.of("target/probe"), List.of(probe.result("Dashboard", "switch on")));
}
```

The clicks you `note` and the messages they caused end up on one timeline.

The library is not on Maven Central yet. Run `./mvnw install` and depend on `io.github.gatewayprobe:gatewayprobe:0.2.0`.

## Limits

- MQTT 3.1.1 over TCP or TLS. No client certificates or WebSocket yet.
- Kafka values are read as text. Avro and Protobuf are not decoded.
- Only the PostgreSQL driver is included. For another database, put its JDBC driver on the classpath and start `io.github.gatewayprobe.Main`.
- Scenarios run one after another. `clients` checks that many gateways can report at once; it does not measure performance. Use k6 or JMeter for that.
- `serial` steps are tested with a virtual port on Linux, not yet with a real board. On boards that reset when the port opens, wait for the boot message first.

## Planned

1. MQTT 5 and client certificates.
2. Protobuf payloads.
3. Reading a topic as a specific device, to check that it cannot see the data of others.

Not planned: browser and mobile steps, load testing, BLE and LoRa. Playwright, Patrol, k6 and vendor tools do those better.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Licensed under [Apache-2.0](LICENSE).
