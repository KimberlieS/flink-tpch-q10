package hk.ust.zhibo.q10;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class TpchRelationDeletionCheck {
    private TpchRelationDeletionCheck() {}

    public static void main(String[] args) throws Exception {
        Path data = Path.of(args.length > 0 ? args[0] : "data/sf001");
        List<IncrementalQ10.Update> updates = FlinkInsertionJob.load(data);
        var q10 = new IncrementalQ10(LocalDate.parse("1993-10-01"));
        updates.forEach(q10::apply);
        Map<Long, BigDecimal> baseline = q10.revenues();

        boolean lineitem = false, order = false, customer = false, nation = false;
        for (var update : updates) {
            if (!lineitem && update instanceof IncrementalQ10.LineItem row) {
                lineitem = verify(q10, new IncrementalQ10.DeleteLineItem(row.orderKey(), row.lineNumber()),
                        row, baseline, "LINEITEM");
            } else if (!order && update instanceof IncrementalQ10.Order row) {
                order = verify(q10, new IncrementalQ10.DeleteOrder(row.key()), row, baseline, "ORDERS");
            } else if (!customer && update instanceof IncrementalQ10.Customer row
                    && baseline.containsKey(row.key())) {
                customer = verify(q10, new IncrementalQ10.DeleteCustomer(row.key()), row, baseline, "CUSTOMER");
            } else if (!nation && update instanceof IncrementalQ10.Nation row) {
                nation = verify(q10, new IncrementalQ10.DeleteNation(row.key()), row, baseline, "NATION");
            }
            if (lineitem && order && customer && nation) break;
        }
        if (!(lineitem && order && customer && nation)) {
            throw new AssertionError("Could not find an active tuple in every relation");
        }
        System.out.printf("All-relation deletion check OK: %,d records, 4/4 relations, result restored%n",
                updates.size());
    }

    private static boolean verify(IncrementalQ10 q10, IncrementalQ10.Update deletion,
                                  IncrementalQ10.Update insertion, Map<Long, BigDecimal> baseline,
                                  String relation) {
        var removed = q10.apply(deletion);
        var restored = q10.apply(insertion);
        assertSame(q10.revenues(), baseline);
        if (removed.isEmpty()) return false;
        if (removed.stream().anyMatch(delta -> delta.amount().signum() >= 0)) {
            throw new AssertionError(relation + " deletion emitted a non-negative delta");
        }
        Map<Long, BigDecimal> net = new HashMap<>();
        removed.forEach(delta -> net.merge(delta.customerKey(), delta.amount(), BigDecimal::add));
        restored.forEach(delta -> net.merge(delta.customerKey(), delta.amount(), BigDecimal::add));
        if (net.values().stream().anyMatch(value -> value.signum() != 0)) {
            throw new AssertionError(relation + " delete/reinsert deltas did not cancel: " + net);
        }
        System.out.printf("%-8s delete/reinsert OK: %d revenue deltas%n", relation, removed.size());
        return true;
    }

    private static void assertSame(Map<Long, BigDecimal> actual, Map<Long, BigDecimal> expected) {
        if (actual.size() != expected.size()) throw new AssertionError("Revenue customer count changed");
        expected.forEach((customer, revenue) -> {
            if (actual.get(customer) == null || actual.get(customer).compareTo(revenue) != 0) {
                throw new AssertionError("Revenue was not restored for customer " + customer);
            }
        });
    }
}
