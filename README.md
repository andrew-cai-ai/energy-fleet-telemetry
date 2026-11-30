# Energy fleet telemetry

A Scala 2.13 service simulation built with Akka Streams 2.6.20. A second build uses Apache Pekko Streams 1.1.5 for the same graph and tests. Both builds use Reactive Streams demand. It maintains the latest power reading for each logical device and emits the fleet’s net power after each input. A pull-driven generator and a deliberately slow consumer make backpressure observable without a broker, network devices, or a database.

## Run

Install JDK 17 and sbt. The first build downloads the pinned Scala, stream runtime and test dependencies from Maven Central. The default project runs Akka Streams.

```sh
sbt -batch test
sbt -batch 'run 100 10 20 0'
sbt -batch 'run 1000 5 20 1000'
sbt -batch 'run 100000 10 20 0'
```

To run the same suite and smoke case on Apache Pekko, use `sbt -batch pekko/test 'pekko/run 100 10 20 0'`. Its build generates copies of the shared sources with the matching runtime imports. Each process loads only its selected stream runtime.

Arguments are the number of devices, readings per device, duplicate interval, and downstream rate limit in readings/sec. Zero disables duplicate injection or the rate limit, respectively. The second run above is a smoke test. The third applies a slow sink. The last configures 100,000 logical devices sharing one process. These commands can be run independently.

The executable checks accepted count, ignored count, active devices, and final net watts against the input formula. For the smoke test the expected result is **1,050 received, 1,000 accepted, 50 ignored, and 3,000 net watts**. The 100,000-device configuration mathematically yields 1,050,000 received, 1,000,000 accepted, 50,000 ignored, and 3,990,900 net watts. A mismatch fails the process. The test suite also covers stale events, state isolation, numeric overflow boundaries, invalid input, and downstream demand. The GitHub Actions workflow runs the suite and both unthrottled and throttled smoke cases separately for Akka and Pekko.

## Processing rules

The generator emits device IDs in round-robin order with a monotonically increasing sequence per device. Each Nth original reading is repeated when duplicate injection is enabled. Positive watts indicate generation and negative watts indicate consumption.

A stateful stream stage owns two arrays indexed by device ID. For a newer reading it subtracts the previous watts from the fleet total and adds the new watts. Duplicate and older sequences leave the total unchanged. This costs O(1) per record and O(configured device count) memory. State is fresh for each materialization. A device that resets its sequence requires an epoch or a new identity. State and output are in memory; the simulation does not model crash recovery or physical device connections.

An explicit 32-element backpressuring buffer separates the generator from the processing stage through an asynchronous boundary. Optional downstream shaping limits demand. Compare the final CSV columns for capped and uncapped runs: rate and peak outstanding readings will differ. Peak outstanding is the highest sampled difference between generated and sink-observed readings; it includes stage prefetch and is not an exact measure of buffer occupancy. The stage emits one snapshot per input, even for duplicates.

## Design trade-offs

The bounded buffer slows a pull-driven source when downstream demand falls. Dropping a device’s latest update could leave its old power contribution in the fleet total until that device reports again. A real gateway whose sensors cannot slow down would need a durable queue or an explicit loss policy. To accept sequence resets after a device reboots, a production design could add a monotonically increasing boot epoch, persist the latest (epoch, sequence) per device, and reject delayed updates from earlier boots. For a larger fleet, one possible extension is Akka Cluster Sharding by device ID. Each shard could publish its absolute subtotal with a durable version; the fleet aggregator would replace a shard’s contribution only on a newer version, keeping retried publications idempotent. Epoch handling and sharding are design extensions.

## Reproduce a throughput measurement

In GitHub, open **Actions → Verify telemetry stream**, select **Run workflow**, and choose the branch. Pushes and pull requests trigger the same workflow. Once the Akka job succeeds, the run summary shows median readings/sec. Download **akka-100k-benchmark** under **Artifacts** for the five raw samples in `runs.log`, the excluded setup run, the runner and JVM details, and the commit hash. The artifact is retained for 30 days. The Akka and Pekko correctness tests and smoke runs execute before benchmark reporting. Per-reading p99 latency is not instrumented.

Record CPU model, available cores, memory, OS, JDK version and heap settings. Run the uncapped 100,000-device workload once for setup, then measure five fresh runs with identical arguments. The forked JVM starts fresh on each run. Use the median reported received/sec and retain the raw output. This measures the synthetic in-process stream from materialization through final delivery, including JVM warm-up during processing; it excludes sbt startup, dependency resolution, external I/O and physical networking. No measured throughput is bundled.

The Akka implementation is under `src/main/scala/telemetry`. The slow-subscriber test in `FleetSuite` requests individual elements, checks that no additional snapshot arrives without demand, and then requests the rest.
