# Notes for AI coding agents

To write or run tests with gatewayprobe, read [the guide](probe/src/main/resources/io/github/gatewayprobe/guide.md). The tool prints the same text with `gatewayprobe guide`.

To work on gatewayprobe itself:

- `./mvnw -B package` builds and runs the unit tests. It needs a JDK 17 or newer, not only a JRE.
- `docker compose -f examples/pond/compose.yaml up -d --build --wait` starts the example, then `./mvnw -B test -Dskip.scenarios=false` runs the scenarios against it. Run `down` on the same file afterwards.
- `POND_FAULT=dedupe|boundary|validation|late|outage` plants a bug in the example backend. A new check should fail with a matching fault and pass without it.
- `Suite.java` parses and validates, `Runner.java` runs scenarios, `Session.java` executes their steps, `Recorder.java` waits for messages, `HtmlReport.java` and `Reports.java` write results, `Schema.java` describes the format.
- A new action or argument also needs an entry in `Schema.java`, `guide.md` and the README. Unit tests check the first two.
