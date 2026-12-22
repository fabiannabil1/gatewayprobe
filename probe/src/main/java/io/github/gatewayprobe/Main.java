package io.github.gatewayprobe;

import io.github.gatewayprobe.Runner.Result;
import io.github.gatewayprobe.Runner.Status;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Callable;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

/** Exit codes: 0 all passed, 1 a scenario failed, 2 the suite or environment is unusable. */
@Command(name = "gatewayprobe", version = "gatewayprobe 0.2.0", mixinStandardHelpOptions = true,
        description = "End-to-end tests for IoT pipelines: MQTT, Kafka, HTTP and SQL.",
        subcommands = {Main.Run.class, Main.Validate.class, Main.PrintSchema.class, Main.Guide.class})
public final class Main {
    static class Source {
        @Parameters(paramLabel = "PATH", description = "Scenario file or directory.")
        Path path;

        @Option(names = "--config", description = "Connections file. Default: gatewayprobe.yaml next to the scenarios.")
        Path config;

        @Option(names = "--tag", description = "Only scenarios with this tag. Repeat for more.")
        List<String> tags = List.of();

        @Option(names = "--json", description = "Print one JSON document instead of text.")
        boolean json;

        /** Runs a command, reporting an unusable suite in the requested format. */
        int guard(Callable<Integer> command) throws Exception {
            try {
                return command.call();
            } catch (ProbeException e) {
                if (!json) {
                    throw e;
                }
                System.out.println(Json.MAPPER.createObjectNode().put("error", e.getMessage()).toPrettyString());
                return 2;
            }
        }

        Suite load() {
            Suite suite = Suite.load(path, config).withTags(tags);
            if (suite.scenarios().isEmpty()) {
                throw new ProbeException("No scenario has tag " + tags);
            }
            return suite;
        }
    }

    @Command(name = "run", mixinStandardHelpOptions = true, description = "Run scenarios and write reports.")
    static class Run implements Callable<Integer> {
        @CommandLine.Mixin
        Source source;

        @Option(names = "--report", defaultValue = "gatewayprobe-report",
                description = "Report directory. Default: ${DEFAULT-VALUE}")
        Path report;

        @Override
        public Integer call() throws Exception {
            return source.guard(this::run);
        }

        private int run() {
            Suite suite = source.load();
            List<Result> results = new Runner(suite).runAll(suite.scenarios(), source.json ? r -> { } : Run::print);
            Reports.write(report, results);
            System.out.println(source.json ? Reports.json(results, false).toPrettyString() : "\n" + Reports.summary(results) + "\nReport: " + report.resolve("report.html"));
            if (results.stream().anyMatch(r -> r.status() == Status.ERROR)) {
                return 2;
            }
            return results.stream().allMatch(r -> r.status() == Status.PASSED) ? 0 : 1;
        }

        private static void print(Result r) {
            System.out.printf("%-6s %s (%d ms)%n", r.status(), r.scenario(), r.millis());
            if (r.status() != Status.PASSED) {
                System.out.println(Reports.timeline(r).indent(4));
            }
        }
    }

    @Command(name = "validate", mixinStandardHelpOptions = true,
            description = "Check scenario files without connecting to anything.")
    static class Validate implements Callable<Integer> {
        @CommandLine.Mixin
        Source source;

        @Override
        public Integer call() throws Exception {
            return source.guard(this::check);
        }

        private int check() {
            Suite suite = source.load();
            if (source.json) {
                var out = Json.MAPPER.createObjectNode().put("valid", true);
                var names = out.putArray("scenarios");
                suite.scenarios().forEach(s -> names.add(s.toString()));
                System.out.println(out.toPrettyString());
            } else {
                suite.scenarios().forEach(System.out::println);
                System.out.println(suite.scenarios().size() + " scenarios are valid");
            }
            return 0;
        }
    }

    @Command(name = "schema", mixinStandardHelpOptions = true,
            description = "Print the JSON Schema of scenario files, for editors and AI agents.")
    static class PrintSchema implements Runnable {
        @Override
        public void run() {
            System.out.println(Schema.build().toPrettyString());
        }
    }

    @Command(name = "guide", mixinStandardHelpOptions = true,
            description = "Print a short guide to writing scenarios, for AI agents.")
    static class Guide implements Runnable {
        @Override
        public void run() {
            System.out.print(Json.resource("guide.md"));
        }
    }

    private Main() {}

    public static void main(String[] args) {
        CommandLine cli = new CommandLine(new Main());
        cli.setExecutionExceptionHandler((e, command, parsed) -> {
            if (e instanceof ProbeException) {
                command.getErr().println("Error: " + e.getMessage());
            } else {
                e.printStackTrace(command.getErr());
            }
            return 2;
        });
        System.exit(cli.execute(args));
    }
}
