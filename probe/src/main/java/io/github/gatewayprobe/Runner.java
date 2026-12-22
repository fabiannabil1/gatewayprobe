package io.github.gatewayprobe;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.gatewayprobe.Suite.Scenario;
import io.github.gatewayprobe.Suite.Step;
import java.util.List;
import java.util.Locale;
import java.util.function.Consumer;

/** Runs scenarios one at a time, each with fresh connections. */
public final class Runner {
    public enum Status { PASSED, FAILED, ERROR }

    /** FAILED means an expectation was not met; ERROR means the scenario could not be carried out. */
    public record Result(Scenario scenario, Status status, String message, long millis, List<Timeline.Event> timeline) {}

    private final JsonNode config;
    private boolean networkChecked;

    public Runner(Suite suite) {
        this.config = suite.config();
    }

    public Result run(Scenario scenario) {
        Timeline timeline = new Timeline();
        Outcome outcome = new Outcome(timeline);
        long millis = 0;
        try {
            restoreNetworkOnce(timeline);
            try (Session session = new Session(config, timeline, scenario.vars())) {
                outcome.of(() -> {
                    session.listen(scenario.steps());
                    session.listen(scenario.after());
                    scenario.steps().forEach(session::run);
                });
                // Every cleanup step gets its chance, also after a failure.
                for (Step step : scenario.after()) {
                    outcome.of(() -> session.run(step));
                }
                // Before closing: disconnecting takes a while and is not part of the scenario.
                millis = timeline.elapsed();
            }
        } catch (RuntimeException e) {
            outcome.of(() -> {
                throw e;
            });
            millis = timeline.elapsed();
        }
        return new Result(scenario, outcome.status, outcome.message, millis, timeline.events());
    }

    /** An interrupted earlier run may have left the network broken. */
    private void restoreNetworkOnce(Timeline timeline) {
        if (config.has("net") && !networkChecked) {
            new NetworkLink(config.get("net"), timeline).reset();
            networkChecked = true;
        }
    }

    /** Keeps the first problem as the result and records later ones, such as a failed cleanup, in the timeline. */
    static final class Outcome {
        private final Timeline timeline;
        Status status = Status.PASSED;
        String message = "";

        Outcome(Timeline timeline) {
            this.timeline = timeline;
        }

        void of(Runnable work) {
            try {
                work.run();
            } catch (ExpectationFailed e) {
                add(Status.FAILED, e.getMessage());
            } catch (RuntimeException e) {
                add(Status.ERROR, e instanceof ProbeException ? e.getMessage() : e.toString());
            }
        }

        private void add(Status problem, String text) {
            timeline.add(problem.name().toLowerCase(Locale.ROOT), text);
            if (status == Status.PASSED) {
                status = problem;
                message = text;
            }
        }
    }

    /** Runs every scenario in order and reports each result as soon as it is known. */
    public List<Result> runAll(List<Scenario> scenarios, Consumer<Result> onResult) {
        return scenarios.stream().map(this::run).peek(onResult).toList();
    }
}
