package hk.ust.zhibo.q10;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class FlinkInsertionJob {
    private FlinkInsertionJob() {}

    public static void main(String[] args) throws Exception {
        Path data = Path.of(args.length > 0 ? args[0] : "data/sf001");
        List<IncrementalQ10.Update> updates = load(data);

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        var stream = env.fromCollection(updates, TypeInformation.of(IncrementalQ10.Update.class))
                .keyBy(ignored -> 0)
                .process(new Q10ProcessFunction(LocalDate.parse("1993-10-01")));

        Map<Long, BigDecimal> revenues = new HashMap<>();
        try (var results = stream.executeAndCollect()) {
            results.forEachRemaining(delta -> revenues.merge(delta.customerKey(), delta.amount(), BigDecimal::add));
        }
        var first = revenues.entrySet().stream().max(Comparator.comparing(Map.Entry::getValue)).orElseThrow();
        if (first.getKey() != 679L || first.getValue().compareTo(new BigDecimal("378211.3252")) != 0) {
            throw new AssertionError("Batch mismatch: " + first);
        }
        System.out.printf("Flink insertion job OK: %,d updates, %d customers, top=%d|%.2f%n",
                updates.size(), revenues.size(), first.getKey(), first.getValue());
    }

    static List<IncrementalQ10.Update> load(Path data) throws Exception {
        // ponytail: in-memory source is for SF=0.01; replace with FileSource when larger scale factors matter.
        var updates = new ArrayList<IncrementalQ10.Update>();
        try (var lines = Files.lines(data.resolve("lineitem.tbl"))) {
            lines.map(line -> line.split("\\|", -1)).map(row -> new IncrementalQ10.LineItem(
                    Long.parseLong(row[0]), Integer.parseInt(row[3]), new BigDecimal(row[5]),
                    new BigDecimal(row[6]), row[8])).forEach(updates::add);
        }
        try (var lines = Files.lines(data.resolve("orders.tbl"))) {
            lines.map(line -> line.split("\\|", -1)).map(row -> new IncrementalQ10.Order(
                    Long.parseLong(row[0]), Long.parseLong(row[1]), LocalDate.parse(row[4]))).forEach(updates::add);
        }
        try (var lines = Files.lines(data.resolve("customer.tbl"))) {
            lines.map(line -> line.split("\\|", -1)).map(row -> new IncrementalQ10.Customer(
                    Long.parseLong(row[0]), Long.parseLong(row[3]), row[1])).forEach(updates::add);
        }
        try (var lines = Files.lines(data.resolve("nation.tbl"))) {
            lines.map(line -> line.split("\\|", -1)).map(row -> new IncrementalQ10.Nation(
                    Long.parseLong(row[0]), row[1])).forEach(updates::add);
        }
        return updates;
    }
}
