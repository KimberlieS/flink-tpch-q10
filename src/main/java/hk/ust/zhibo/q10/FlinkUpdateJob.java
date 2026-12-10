package hk.ust.zhibo.q10;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class FlinkUpdateJob {
    private FlinkUpdateJob() {}

    public static void main(String[] args) throws Exception {
        Path data = Path.of(args.length > 0 ? args[0] : "data/sf001").toAbsolutePath();
        LocalDate start = LocalDate.parse("1993-10-01");
        var updates = FlinkInsertionJob.load(data);
        try (var lines = Files.lines(data.resolve("nation.tbl"))) {
            lines.map(line -> Long.parseLong(line.substring(0, line.indexOf('|'))))
                    .map(IncrementalQ10.DeleteNation::new).forEach(updates::add);
        }

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        var stream = env.fromCollection(updates, TypeInformation.of(IncrementalQ10.Update.class))
                .keyBy(ignored -> 0)
                .process(new Q10ProcessFunction(start));

        Map<Long, BigDecimal> inserted = new HashMap<>();
        Map<Long, BigDecimal> net = new HashMap<>();
        try (var results = stream.executeAndCollect()) {
            results.forEachRemaining(delta -> {
                if (delta.amount().signum() > 0) inserted.merge(delta.customerKey(), delta.amount(), BigDecimal::add);
                net.compute(delta.customerKey(), (ignored, value) -> {
                    BigDecimal updated = (value == null ? BigDecimal.ZERO : value).add(delta.amount());
                    return updated.signum() == 0 ? null : updated;
                });
            });
        }
        verifyTop20(inserted, data, start, true);
        if (!net.isEmpty()) throw new AssertionError("Deletion stream left revenue: " + net);
        System.out.printf("Flink update job OK: %,d events, top20=batch, final=empty%n", updates.size());
    }

    static void verifyTop20(Map<Long, BigDecimal> revenues, Path data, LocalDate start,
                            boolean printRows) throws Exception {
        verifyTop20(revenues, BatchQ10.query(data, start), printRows);
    }

    static void verifyTop20(Map<Long, BigDecimal> revenues, List<BatchQ10.Result> batch,
                            boolean printRows) {
        List<Map.Entry<Long, BigDecimal>> top20 = revenues.entrySet().stream()
                .sorted(Map.Entry.<Long, BigDecimal>comparingByValue().reversed())
                .limit(20).toList();
        if (top20.size() != batch.size()) throw new AssertionError("Top 20 size mismatch");
        for (int rank = 0; rank < batch.size(); rank++) {
            var actual = top20.get(rank);
            var expected = batch.get(rank);
            if (actual.getKey() != expected.customerKey()
                    || actual.getValue().compareTo(expected.revenue()) != 0) {
                throw new AssertionError("Top 20 mismatch at rank " + (rank + 1)
                        + ": " + actual + " != " + expected);
            }
            if (printRows) System.out.printf("%2d. customer=%d revenue=%.2f%n",
                    rank + 1, actual.getKey(), actual.getValue());
        }
    }
}
