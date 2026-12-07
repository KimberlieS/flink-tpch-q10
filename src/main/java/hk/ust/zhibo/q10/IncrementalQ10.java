package hk.ust.zhibo.q10;

import java.math.BigDecimal;
import java.io.Serializable;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class IncrementalQ10 implements Serializable {
    public sealed interface Update extends Serializable permits Nation, Customer, Order, LineItem,
            DeleteNation, DeleteCustomer, DeleteOrder, DeleteLineItem {}
    public record RevenueDelta(long customerKey, BigDecimal amount) implements Serializable {}
    public record Nation(long key, String name) implements Update {}
    public record Customer(long key, long nationKey, String name) implements Update {}
    public record Order(long key, long customerKey, LocalDate date) implements Update {}
    public record LineItem(long orderKey, int lineNumber, BigDecimal extendedPrice, BigDecimal discount, String returnFlag) implements Update {
        BigDecimal revenue() { return extendedPrice.multiply(BigDecimal.ONE.subtract(discount)); }
    }
    public record DeleteNation(long key) implements Update {}
    public record DeleteCustomer(long key) implements Update {}
    public record DeleteOrder(long key) implements Update {}
    public record DeleteLineItem(long orderKey, int lineNumber) implements Update {}

    private final LocalDate start;
    private final LocalDate end;
    private final Map<Long, Nation> nations = new HashMap<>();
    private final Map<Long, Customer> customers = new HashMap<>();
    private final Map<Long, Order> orders = new HashMap<>();
    private final Map<Long, List<Customer>> customersByNation = new HashMap<>();
    private final Map<Long, List<Order>> ordersByCustomer = new HashMap<>();
    private final Map<Long, List<LineItem>> itemsByOrder = new HashMap<>();
    private final Map<String, LineItem> lineItems = new HashMap<>();
    private final Set<String> activeItems = new HashSet<>();
    private final Map<Long, BigDecimal> revenueByCustomer = new HashMap<>();

    public IncrementalQ10(LocalDate start) {
        this.start = start;
        this.end = start.plusMonths(3);
    }

    public List<RevenueDelta> apply(Update update) {
        if (update instanceof Nation nation) return insert(nation);
        if (update instanceof Customer customer) return insert(customer);
        if (update instanceof Order order) return insert(order);
        if (update instanceof LineItem item) return insert(item);
        if (update instanceof DeleteNation deletion) return deleteNation(deletion.key());
        if (update instanceof DeleteCustomer deletion) return deleteCustomer(deletion.key());
        if (update instanceof DeleteOrder deletion) return deleteOrder(deletion.key());
        if (update instanceof DeleteLineItem deletion) return deleteLineItem(deletion.orderKey(), deletion.lineNumber());
        throw new IllegalArgumentException("Unknown update " + update);
    }

    public List<RevenueDelta> insert(Nation nation) {
        requireNew(nations.putIfAbsent(nation.key(), nation), "nation", nation.key());
        var deltas = new ArrayList<RevenueDelta>();
        for (Customer customer : customersByNation.getOrDefault(nation.key(), List.of())) activate(customer, deltas);
        return deltas;
    }

    public List<RevenueDelta> insert(Customer customer) {
        requireNew(customers.putIfAbsent(customer.key(), customer), "customer", customer.key());
        customersByNation.computeIfAbsent(customer.nationKey(), ignored -> new ArrayList<>()).add(customer);
        var deltas = new ArrayList<RevenueDelta>();
        if (nations.containsKey(customer.nationKey())) activate(customer, deltas);
        return deltas;
    }

    public List<RevenueDelta> insert(Order order) {
        requireNew(orders.putIfAbsent(order.key(), order), "order", order.key());
        ordersByCustomer.computeIfAbsent(order.customerKey(), ignored -> new ArrayList<>()).add(order);
        var deltas = new ArrayList<RevenueDelta>();
        activate(order, deltas);
        return deltas;
    }

    public List<RevenueDelta> insert(LineItem item) {
        String key = item.orderKey() + ":" + item.lineNumber();
        requireNew(lineItems.putIfAbsent(key, item), "lineitem", key);
        itemsByOrder.computeIfAbsent(item.orderKey(), ignored -> new ArrayList<>()).add(item);
        var deltas = new ArrayList<RevenueDelta>();
        activate(item, deltas);
        return deltas;
    }

    public List<RevenueDelta> deleteNation(long key) {
        Nation nation = requirePresent(nations.get(key), "nation", key);
        var deltas = new ArrayList<RevenueDelta>();
        for (Customer customer : customersByNation.getOrDefault(key, List.of())) deactivate(customer, deltas);
        nations.remove(nation.key());
        return deltas;
    }

    public List<RevenueDelta> deleteCustomer(long key) {
        Customer customer = requirePresent(customers.get(key), "customer", key);
        var deltas = new ArrayList<RevenueDelta>();
        deactivate(customer, deltas);
        customers.remove(key);
        customersByNation.getOrDefault(customer.nationKey(), List.of()).removeIf(value -> value.key() == key);
        return deltas;
    }

    public List<RevenueDelta> deleteOrder(long key) {
        Order order = requirePresent(orders.get(key), "order", key);
        var deltas = new ArrayList<RevenueDelta>();
        deactivate(order, deltas);
        orders.remove(key);
        ordersByCustomer.getOrDefault(order.customerKey(), List.of()).removeIf(value -> value.key() == key);
        return deltas;
    }

    public List<RevenueDelta> deleteLineItem(long orderKey, int lineNumber) {
        String key = orderKey + ":" + lineNumber;
        LineItem item = requirePresent(lineItems.get(key), "lineitem", key);
        var deltas = new ArrayList<RevenueDelta>();
        deactivate(item, deltas);
        lineItems.remove(key);
        itemsByOrder.getOrDefault(orderKey, List.of()).removeIf(value -> value.lineNumber() == lineNumber);
        return deltas;
    }

    public Map<Long, BigDecimal> revenues() {
        return Map.copyOf(revenueByCustomer);
    }

    private void activate(Customer customer, List<RevenueDelta> deltas) {
        for (Order order : ordersByCustomer.getOrDefault(customer.key(), List.of())) activate(order, deltas);
    }

    private void activate(Order order, List<RevenueDelta> deltas) {
        if (!qualifies(order)) return;
        for (LineItem item : itemsByOrder.getOrDefault(order.key(), List.of())) activate(item, deltas);
    }

    private void activate(LineItem item, List<RevenueDelta> deltas) {
        Order order = orders.get(item.orderKey());
        if (order == null || !qualifies(order) || !"R".equals(item.returnFlag())) return;
        Customer customer = customers.get(order.customerKey());
        if (customer == null || !nations.containsKey(customer.nationKey())) return;
        if (activeItems.add(item.orderKey() + ":" + item.lineNumber())) {
            revenueByCustomer.merge(customer.key(), item.revenue(), BigDecimal::add);
            deltas.add(new RevenueDelta(customer.key(), item.revenue()));
        }
    }

    private void deactivate(Customer customer, List<RevenueDelta> deltas) {
        for (Order order : ordersByCustomer.getOrDefault(customer.key(), List.of())) deactivate(order, deltas);
    }

    private void deactivate(Order order, List<RevenueDelta> deltas) {
        for (LineItem item : itemsByOrder.getOrDefault(order.key(), List.of())) deactivate(item, deltas);
    }

    private void deactivate(LineItem item, List<RevenueDelta> deltas) {
        String itemKey = item.orderKey() + ":" + item.lineNumber();
        if (!activeItems.remove(itemKey)) return;
        Order order = orders.get(item.orderKey());
        Customer customer = customers.get(order.customerKey());
        BigDecimal amount = item.revenue().negate();
        revenueByCustomer.compute(customer.key(), (ignored, revenue) -> {
            BigDecimal updated = revenue.add(amount);
            return updated.signum() == 0 ? null : updated;
        });
        deltas.add(new RevenueDelta(customer.key(), amount));
    }

    private boolean qualifies(Order order) {
        return !order.date().isBefore(start) && order.date().isBefore(end);
    }

    private static void requireNew(Object previous, String table, Object key) {
        if (previous != null) throw new IllegalArgumentException("Duplicate " + table + " key " + key);
    }

    private static <T> T requirePresent(T value, String table, Object key) {
        if (value == null) throw new IllegalArgumentException("Missing " + table + " key " + key);
        return value;
    }

    public static void main(String[] args) {
        var q10 = new IncrementalQ10(LocalDate.parse("1993-10-01"));
        q10.insert(new LineItem(10, 1, new BigDecimal("100.00"), new BigDecimal("0.10"), "R"));
        q10.insert(new Order(10, 7, LocalDate.parse("1993-11-01")));
        q10.insert(new Customer(7, 3, "Customer#7"));
        if (!q10.revenues().isEmpty()) throw new AssertionError("Missing nation must keep tuple inactive");
        q10.insert(new Nation(3, "CHINA"));
        if (!new BigDecimal("90.0000").equals(q10.revenues().get(7L))) throw new AssertionError(q10.revenues());
        q10.insert(new LineItem(10, 2, new BigDecimal("50.00"), BigDecimal.ZERO, "N"));
        q10.insert(new Order(11, 7, LocalDate.parse("1994-01-01")));
        q10.insert(new LineItem(11, 1, new BigDecimal("999.00"), BigDecimal.ZERO, "R"));
        if (!new BigDecimal("90.0000").equals(q10.revenues().get(7L))) throw new AssertionError(q10.revenues());
        q10.deleteNation(3);
        if (!q10.revenues().isEmpty()) throw new AssertionError("Nation deletion did not retract revenue");
        q10.insert(new Nation(3, "CHINA"));
        q10.deleteLineItem(10, 1);
        if (!q10.revenues().isEmpty()) throw new AssertionError("Lineitem deletion did not retract revenue");
        System.out.println("Incremental Q10 insert/delete check OK: " + q10.revenues());
    }
}
