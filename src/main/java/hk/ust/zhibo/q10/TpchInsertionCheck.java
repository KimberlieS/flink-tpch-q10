package hk.ust.zhibo.q10;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.Comparator;

public final class TpchInsertionCheck {
    private TpchInsertionCheck() {}

    public static void main(String[] args) throws Exception {
        Path data = Path.of(args.length > 0 ? args[0] : "data/sf001");
        var q10 = new IncrementalQ10(LocalDate.parse("1993-10-01"));

        try (var lines = Files.lines(data.resolve("lineitem.tbl"))) {
            lines.map(line -> line.split("\\|", -1)).forEach(row -> q10.insert(new IncrementalQ10.LineItem(
                    Long.parseLong(row[0]), Integer.parseInt(row[3]), new BigDecimal(row[5]),
                    new BigDecimal(row[6]), row[8])));
        }
        try (var lines = Files.lines(data.resolve("orders.tbl"))) {
            lines.map(line -> line.split("\\|", -1)).forEach(row -> q10.insert(new IncrementalQ10.Order(
                    Long.parseLong(row[0]), Long.parseLong(row[1]), LocalDate.parse(row[4]))));
        }
        try (var lines = Files.lines(data.resolve("customer.tbl"))) {
            lines.map(line -> line.split("\\|", -1)).forEach(row -> q10.insert(new IncrementalQ10.Customer(
                    Long.parseLong(row[0]), Long.parseLong(row[3]), row[1])));
        }
        try (var lines = Files.lines(data.resolve("nation.tbl"))) {
            lines.map(line -> line.split("\\|", -1)).forEach(row -> q10.insert(new IncrementalQ10.Nation(
                    Long.parseLong(row[0]), row[1])));
        }

        var first = q10.revenues().entrySet().stream()
                .max(Comparator.comparing(entry -> entry.getValue()))
                .orElseThrow();
        if (first.getKey() != 679L || first.getValue().compareTo(new BigDecimal("378211.3252")) != 0) {
            throw new AssertionError("Batch mismatch: " + first);
        }
        int customers = q10.revenues().size();
        try (var lines = Files.lines(data.resolve("nation.tbl"))) {
            lines.map(line -> Long.parseLong(line.substring(0, line.indexOf('|')))).forEach(q10::deleteNation);
        }
        if (!q10.revenues().isEmpty()) throw new AssertionError("Nation deletions left revenue: " + q10.revenues());
        System.out.printf("TPC-H insert/delete check OK: %d customers, top=%d|%.2f, final=empty%n",
                customers, first.getKey(), first.getValue());
    }
}
