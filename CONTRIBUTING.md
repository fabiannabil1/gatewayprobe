# Contributing

Bug reports are most useful with the scenario file and the timeline from the report. Remove tokens and private data first.

Before opening a pull request:

```sh
./mvnw package                                                      # unit tests
docker compose -f examples/pond/compose.yaml up -d --build --wait
./mvnw test -Dskip.scenarios=false                                  # scenarios against real services
```

A new step needs an entry in `ACTIONS` in `Suite.java`, its behaviour in `Session.java`, its arguments in `Schema.java`, a row in `guide.md` and the README, and a scenario in `examples/pond`. Please also show that the scenario fails when the system misbehaves; `POND_FAULT` in the example backend is there for that.

Open an issue before large changes or new dependencies.
