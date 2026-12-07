package hk.ust.zhibo.q10;

import java.util.List;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class EnvironmentCheck {
    private EnvironmentCheck() {}

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        List<Integer> output = env.fromData(1, 2, 3).map(n -> n * 2).executeAndCollect(3);
        if (!output.equals(List.of(2, 4, 6))) {
            throw new AssertionError("Unexpected Flink output: " + output);
        }
        System.out.println("Flink environment OK: " + output);
    }
}
