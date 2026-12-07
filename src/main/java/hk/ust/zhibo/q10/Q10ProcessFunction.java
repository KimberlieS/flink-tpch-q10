package hk.ust.zhibo.q10;

import java.time.LocalDate;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public final class Q10ProcessFunction extends KeyedProcessFunction<Integer, IncrementalQ10.Update, IncrementalQ10.RevenueDelta> {
    private final LocalDate start;
    private transient ValueState<IncrementalQ10> state;

    public Q10ProcessFunction(LocalDate start) {
        this.start = start;
    }

    @Override
    public void open(OpenContext context) {
        state = getRuntimeContext().getState(new ValueStateDescriptor<>(
                "q10", TypeInformation.of(IncrementalQ10.class)));
    }

    @Override
    public void processElement(IncrementalQ10.Update update, Context context,
                               Collector<IncrementalQ10.RevenueDelta> out) throws Exception {
        IncrementalQ10 engine = state.value();
        if (engine == null) engine = new IncrementalQ10(start);
        engine.apply(update).forEach(out::collect);
        // shortcut: this legacy path keeps deletion regression in one state; PartitionedQ10Job handles partitioned inserts.
        state.update(engine);
    }
}
