package hk.ust.zhibo.q10;

import java.io.Serializable;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

public final class PartitionedQ10Job {
    private PartitionedQ10Job() {}

    record ActiveCustomer(long customerKey, boolean insert) implements Serializable {}
    record ActiveOrder(long orderKey, long customerKey, LocalDate date, boolean insert) implements Serializable {}

    record Change(IncrementalQ10.Update row, boolean insert) implements Serializable {}

    public static void main(String[] args) throws Exception {
        Path data = Path.of(args.length > 0 ? args[0] : "data/sf001").toAbsolutePath();
        LocalDate start = LocalDate.parse("1993-10-01");
        List<IncrementalQ10.Update> updates = FlinkInsertionJob.load(data);
        var inserts = updates.stream().map(row -> new Change(row, true)).toList();
        var mixed = new java.util.ArrayList<>(inserts);
        var reference = new IncrementalQ10(start);
        updates.forEach(reference::apply);
        var tested = new java.util.HashSet<Class<?>>();
        for (var row : updates) {
            if (tested.contains(row.getClass())) continue;
            var deletion = deletion(row);
            if (reference.apply(deletion).isEmpty()) {
                reference.apply(row);
                continue;
            }
            mixed.add(new Change(row, false));
            mixed.add(new Change(row, true));
            reference.apply(row);
            tested.add(row.getClass());
        }
        if (tested.size() != 4) throw new AssertionError("Missing active deletion case");
        // Leave a nonempty changed result so a dropped retraction cannot pass.
        for (var row : updates) {
            if (row instanceof IncrementalQ10.Nation nation && nation.key() == 0) {
                mixed.add(new Change(row, false));
                if (reference.apply(deletion(row)).isEmpty()) throw new AssertionError("No final retraction");
            }
        }
        var expected = reference.revenues();
        var batch = BatchQ10.query(data, start);
        for (int parallelism : new int[] {1, 2, 4, 8}) {
            long began = System.nanoTime();
            var revenues = run(inserts, start, parallelism);
            double insertSeconds = (System.nanoTime() - began) / 1e9;
            FlinkUpdateJob.verifyTop20(revenues, batch, false);
            began = System.nanoTime();
            var actual = run(mixed, start, parallelism);
            double mixedSeconds = (System.nanoTime() - began) / 1e9;
            if (actual.size() != expected.size() || expected.entrySet().stream().anyMatch(entry ->
                    actual.get(entry.getKey()) == null || actual.get(entry.getKey()).compareTo(entry.getValue()) != 0)) {
                throw new AssertionError("Mixed update revenue mismatch at parallelism " + parallelism);
            }
            System.out.printf(java.util.Locale.ROOT,
                    "Partitioned Q10 OK: p=%d, %,d inserts, %,d mixed events, %d/%d customers, insert=%.2fs, mixed=%.2fs%n",
                    parallelism, inserts.size(), mixed.size(), revenues.size(), actual.size(), insertSeconds, mixedSeconds);
        }
    }

    private static IncrementalQ10.Update deletion(IncrementalQ10.Update row) {
        if (row instanceof IncrementalQ10.Nation n) return new IncrementalQ10.DeleteNation(n.key());
        if (row instanceof IncrementalQ10.Customer c) return new IncrementalQ10.DeleteCustomer(c.key());
        if (row instanceof IncrementalQ10.Order o) return new IncrementalQ10.DeleteOrder(o.key());
        var item = (IncrementalQ10.LineItem) row;
        return new IncrementalQ10.DeleteLineItem(item.orderKey(), item.lineNumber());
    }

    private static Map<Long, BigDecimal> run(List<Change> updates,
                                              LocalDate start, int parallelism) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);
        var source = env.fromCollection(updates, TypeInformation.of(Change.class)).setParallelism(1);

        // Preserve replay order before the first keyed shuffle.
        var nations = source.filter(change -> change.row() instanceof IncrementalQ10.Nation).setParallelism(1);
        var customers = source.filter(change -> change.row() instanceof IncrementalQ10.Customer).setParallelism(1);
        var orders = source.filter(change -> change.row() instanceof IncrementalQ10.Order).setParallelism(1);
        var lineitems = source.filter(change -> change.row() instanceof IncrementalQ10.LineItem).setParallelism(1);

        var activeCustomers = nations.keyBy(change -> ((IncrementalQ10.Nation) change.row()).key())
                .connect(customers.keyBy(change -> ((IncrementalQ10.Customer) change.row()).nationKey()))
                .process(new NationCustomerJoin());
        var activeOrders = activeCustomers.keyBy(ActiveCustomer::customerKey)
                .connect(orders.keyBy(change -> ((IncrementalQ10.Order) change.row()).customerKey()))
                .process(new CustomerOrderJoin());
        var deltas = activeOrders.keyBy(ActiveOrder::orderKey)
                .connect(lineitems.keyBy(change -> ((IncrementalQ10.LineItem) change.row()).orderKey()))
                .process(new OrderLineItemJoin(start));

        Map<Long, BigDecimal> revenues = new HashMap<>();
        try (var results = deltas.executeAndCollect()) {
            results.forEachRemaining(delta -> revenues.merge(
                    delta.customerKey(), delta.amount(), BigDecimal::add));
        }
        revenues.values().removeIf(value -> value.signum() == 0);
        return revenues;
    }

    static final class NationCustomerJoin extends KeyedCoProcessFunction<Long,
            Change, Change, ActiveCustomer> {
        private transient ValueState<Boolean> nation;
        private transient MapState<Long, IncrementalQ10.Customer> customers;

        @Override
        public void open(OpenContext context) {
            nation = getRuntimeContext().getState(new ValueStateDescriptor<>(
                    "nation", TypeInformation.of(Boolean.class)));
            customers = getRuntimeContext().getMapState(new MapStateDescriptor<>(
                    "customers", TypeInformation.of(Long.class),
                    TypeInformation.of(IncrementalQ10.Customer.class)));
        }

        @Override
        public void processElement1(Change change, Context context,
                                    Collector<ActiveCustomer> out) throws Exception {
            nation.update(change.insert());
            for (var customer : customers.values()) out.collect(new ActiveCustomer(customer.key(), change.insert()));
        }

        @Override
        public void processElement2(Change change, Context context,
                                    Collector<ActiveCustomer> out) throws Exception {
            var row = (IncrementalQ10.Customer) change.row();
            if (change.insert()) customers.put(row.key(), row);
            else customers.remove(row.key());
            if (Boolean.TRUE.equals(nation.value())) out.collect(new ActiveCustomer(row.key(), change.insert()));
        }
    }

    static final class CustomerOrderJoin extends KeyedCoProcessFunction<Long,
            ActiveCustomer, Change, ActiveOrder> {
        private transient ValueState<Boolean> customer;
        private transient MapState<Long, IncrementalQ10.Order> orders;

        @Override
        public void open(OpenContext context) {
            customer = getRuntimeContext().getState(new ValueStateDescriptor<>(
                    "customer", TypeInformation.of(Boolean.class)));
            orders = getRuntimeContext().getMapState(new MapStateDescriptor<>(
                    "orders", TypeInformation.of(Long.class), TypeInformation.of(IncrementalQ10.Order.class)));
        }

        @Override
        public void processElement1(ActiveCustomer row, Context context,
                                    Collector<ActiveOrder> out) throws Exception {
            customer.update(row.insert());
            for (var order : orders.values()) out.collect(active(order, row.insert()));
        }

        @Override
        public void processElement2(Change change, Context context,
                                    Collector<ActiveOrder> out) throws Exception {
            var row = (IncrementalQ10.Order) change.row();
            if (change.insert()) orders.put(row.key(), row);
            else orders.remove(row.key());
            if (Boolean.TRUE.equals(customer.value())) out.collect(active(row, change.insert()));
        }

        private static ActiveOrder active(IncrementalQ10.Order row, boolean insert) {
            return new ActiveOrder(row.key(), row.customerKey(), row.date(), insert);
        }
    }

    static final class OrderLineItemJoin extends KeyedCoProcessFunction<Long,
            ActiveOrder, Change, IncrementalQ10.RevenueDelta> {
        private final LocalDate start;
        private final LocalDate end;
        private transient ValueState<ActiveOrder> order;
        private transient MapState<Integer, IncrementalQ10.LineItem> lineitems;

        OrderLineItemJoin(LocalDate start) {
            this.start = start;
            this.end = start.plusMonths(3);
        }

        @Override
        public void open(OpenContext context) {
            order = getRuntimeContext().getState(new ValueStateDescriptor<>(
                    "order", TypeInformation.of(ActiveOrder.class)));
            lineitems = getRuntimeContext().getMapState(new MapStateDescriptor<>(
                    "lineitems", TypeInformation.of(Integer.class), TypeInformation.of(IncrementalQ10.LineItem.class)));
        }

        @Override
        public void processElement1(ActiveOrder row, Context context,
                                    Collector<IncrementalQ10.RevenueDelta> out) throws Exception {
            if (row.insert()) order.update(row);
            else order.clear();
            for (var lineitem : lineitems.values()) emit(row, lineitem, row.insert(), out);
        }

        @Override
        public void processElement2(Change change, Context context,
                                    Collector<IncrementalQ10.RevenueDelta> out) throws Exception {
            var row = (IncrementalQ10.LineItem) change.row();
            if (change.insert()) lineitems.put(row.lineNumber(), row);
            else lineitems.remove(row.lineNumber());
            ActiveOrder active = order.value();
            if (active != null) emit(active, row, change.insert(), out);
        }

        private void emit(ActiveOrder active, IncrementalQ10.LineItem row, boolean insert,
                          Collector<IncrementalQ10.RevenueDelta> out) {
            if (!active.date().isBefore(start) && active.date().isBefore(end)
                    && "R".equals(row.returnFlag())) {
                out.collect(new IncrementalQ10.RevenueDelta(active.customerKey(), insert ? row.revenue() : row.revenue().negate()));
            }
        }
    }
}
