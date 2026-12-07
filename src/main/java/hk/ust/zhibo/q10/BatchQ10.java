package hk.ust.zhibo.q10;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

public final class BatchQ10 {
    private BatchQ10() {}

    public record Result(long customerKey, String customerName, BigDecimal revenue, String nation) {}

    public static void main(String[] args) throws Exception {
        Path data = Path.of(args.length > 0 ? args[0] : "data/sf001").toAbsolutePath();
        LocalDate start = LocalDate.parse(args.length > 1 ? args[1] : "1993-10-01");
        var results = query(data, start);
        results.forEach(row -> System.out.printf("%d|%s|%.2f|%s%n",
                row.customerKey(), row.customerName(), row.revenue(), row.nation()));
        System.out.printf("Batch Q10 OK: %d rows, quarter [%s, %s)%n", results.size(), start, start.plusMonths(3));
    }

    public static List<Result> query(Path data, LocalDate start) throws Exception {
        for (String table : new String[] {"customer", "orders", "lineitem", "nation"}) {
            if (!Files.isRegularFile(data.resolve(table + ".tbl"))) {
                throw new IllegalArgumentException("Missing " + data.resolve(table + ".tbl"));
            }
        }

        try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
            load(connection, "customer", data, "c_custkey BIGINT,c_name VARCHAR,c_address VARCHAR,c_nationkey BIGINT,c_phone VARCHAR,c_acctbal DECIMAL,c_mktsegment VARCHAR,c_comment VARCHAR,_end VARCHAR");
            load(connection, "orders", data, "o_orderkey BIGINT,o_custkey BIGINT,o_orderstatus VARCHAR,o_totalprice DECIMAL,o_orderdate DATE,o_orderpriority VARCHAR,o_clerk VARCHAR,o_shippriority INTEGER,o_comment VARCHAR,_end VARCHAR");
            load(connection, "lineitem", data, "l_orderkey BIGINT,l_partkey BIGINT,l_suppkey BIGINT,l_linenumber INTEGER,l_quantity DECIMAL,l_extendedprice DECIMAL,l_discount DECIMAL,l_tax DECIMAL,l_returnflag VARCHAR,l_linestatus VARCHAR,l_shipdate DATE,l_commitdate DATE,l_receiptdate DATE,l_shipinstruct VARCHAR,l_shipmode VARCHAR,l_comment VARCHAR,_end VARCHAR");
            load(connection, "nation", data, "n_nationkey BIGINT,n_name VARCHAR,n_regionkey BIGINT,n_comment VARCHAR,_end VARCHAR");

            String sql = """
                    SELECT c.c_custkey, c.c_name,
                           SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue,
                           c.c_acctbal, n.n_name, c.c_address, c.c_phone, c.c_comment
                    FROM customer c
                    JOIN orders o ON c.c_custkey = o.o_custkey
                    JOIN lineitem l ON l.l_orderkey = o.o_orderkey
                    JOIN nation n ON c.c_nationkey = n.n_nationkey
                    WHERE o.o_orderdate >= ? AND o.o_orderdate < ?
                      AND l.l_returnflag = 'R'
                    GROUP BY c.c_custkey, c.c_name, c.c_acctbal, n.n_name,
                             c.c_address, c.c_phone, c.c_comment
                    ORDER BY revenue DESC
                    LIMIT 20
                    """;
            try (var statement = connection.prepareStatement(sql)) {
                statement.setObject(1, start);
                statement.setObject(2, start.plusMonths(3));
                try (var results = statement.executeQuery()) {
                    var rows = new ArrayList<Result>();
                    BigDecimal previous = null;
                    while (results.next()) {
                        BigDecimal revenue = results.getBigDecimal("revenue");
                        if (previous != null && revenue.compareTo(previous) > 0) {
                            throw new AssertionError("Q10 output is not sorted");
                        }
                        previous = revenue;
                        rows.add(new Result(results.getLong("c_custkey"), results.getString("c_name"),
                                revenue, results.getString("n_name")));
                    }
                    if (rows.isEmpty()) throw new AssertionError("Q10 returned no rows");
                    return List.copyOf(rows);
                }
            }
        }
    }

    private static void load(java.sql.Connection connection, String table, Path data, String columns) throws Exception {
        String path = data.resolve(table + ".tbl").toString().replace("'", "''");
        String[] definitions = columns.split(",");
        StringBuilder map = new StringBuilder();
        for (String definition : definitions) {
            if (!map.isEmpty()) map.append(',');
            int space = definition.indexOf(' ');
            map.append('\'').append(definition, 0, space).append("':'")
                    .append(definition.substring(space + 1)).append('\'');
        }
        connection.createStatement().execute("CREATE VIEW " + table + " AS SELECT * EXCLUDE (_end) FROM read_csv('" + path + "', delim='|', header=false, columns={" + map + "})");
    }
}
