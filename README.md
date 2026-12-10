# Flink TPC-H Query 10

## Verify the local environment

```sh
./mvnw -q clean compile exec:exec
```

Expected final line:

```text
Flink environment OK: [2, 4, 6]
```

The project-local launcher uses Java 17 and Maven from `.tools/`; it does not change the system Java installation.

## Run the batch Query 10 baseline

The default uses the official validation quarter starting on `1993-10-01`:

```sh
./mvnw -q compile exec:exec -Dmain.class=hk.ust.zhibo.q10.BatchQ10
```

Pass a different data directory and quarter start when needed:

```sh
./mvnw -q compile exec:exec \
  -Dmain.class=hk.ust.zhibo.q10.BatchQ10 \
  -Dexec.args='data/sf001 1993-10-01'
```

## Verify incremental insert/delete processing

```sh
./mvnw -q compile exec:exec -Dmain.class=hk.ust.zhibo.q10.IncrementalQ10
./mvnw -q compile exec:exec -Dmain.class=hk.ust.zhibo.q10.TpchInsertionCheck
./mvnw -q compile exec:exec -Dmain.class=hk.ust.zhibo.q10.TpchRelationDeletionCheck
```

The second check deliberately replays tables in reverse dependency order (`LINEITEM`, `ORDERS`, `CUSTOMER`, `NATION`), compares the top result with the batch baseline, then deletes all nations and requires the maintained revenue to return to empty. The third check deletes and reinserts an active tuple from each of the four Q10 relations, requiring negative deltas on deletion and exact restoration afterward.

## Run the Flink insertion stream

```sh
./mvnw -q clean compile exec:exec -Dmain.class=hk.ust.zhibo.q10.FlinkInsertionJob
```

This legacy prototype runs 76,700 `SF=0.01` updates through one Flink operator and verifies the accumulated deltas against the batch baseline. It remains the compact deletion-regression path; the partitioned job below handles the insertion pipeline.

## Run the partitioned foreign-key DAG

```sh
./mvnw -q compile exec:exec -Dmain.class=hk.ust.zhibo.q10.PartitionedQ10Job
```

This pipeline partitions the three joins by `nationKey`, `customerKey`, and `orderKey` and uses Flink keyed state. At parallelism 1, 2, 4, and 8 it checks insertion Top 20 against DuckDB and compares the entire final revenue map for a mixed deletion/reinsertion workload with the single-state implementation. Delete events carry the old row for foreign-key routing. Timings include local Flink startup, execution, and client collection, excluding SQL validation and input preparation.

Pass a DBGEN data directory to run the same checks at another scale. For example, generate SF=0.1 with `dbgen -s 0.1` in a separate directory, then run:

```sh
./mvnw -q compile exec:exec -Dexec.args='-classpath %classpath hk.ust.zhibo.q10.PartitionedQ10Job data/sf01'
```

## Run the Flink insert/delete stream

```sh
./mvnw -q clean compile exec:exec -Dmain.class=hk.ust.zhibo.q10.FlinkUpdateJob
```

This runs the insert stream followed by 25 nation deletions. Query state is held in Flink managed `ValueState`; the test compares all 20 ranked customers and revenues with batch Q10, then requires the final revenue map to be empty.
