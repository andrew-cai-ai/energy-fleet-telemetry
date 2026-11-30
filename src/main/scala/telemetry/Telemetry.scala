package telemetry

import java.util.Locale
import java.util.concurrent.atomic.AtomicLong
import akka.actor.ActorSystem
import akka.stream.{Attributes, OverflowStrategy, SystemMaterializer, ThrottleMode}
import akka.stream.scaladsl.Sink
import scala.concurrent.Await
import scala.concurrent.duration._

object Telemetry {
  def main(args: Array[String]): Unit = {
    require(args.length <= 4, "usage: run [devices] [rounds] [duplicateEvery] [sinkRatePerSec]")
    val devices = args.lift(0).fold(100000)(_.toInt)
    val rounds = args.lift(1).fold(10)(_.toInt)
    val duplicateEvery = args.lift(2).fold(20)(_.toInt)
    val sinkRate = args.lift(3).fold(0)(_.toInt)
    require(devices > 0 && rounds > 0 && duplicateEvery >= 0 && sinkRate >= 0)

    implicit val system: ActorSystem = ActorSystem("energy-telemetry")
    implicit val mat: akka.stream.Materializer = SystemMaterializer(system).materializer
    try {
      val generated = new AtomicLong()
      val delivered = new AtomicLong()
      val peakOutstanding = new AtomicLong()
      val producer = Fleet.simulate(devices, rounds, duplicateEvery)
        .map { reading =>
          val outstanding = generated.incrementAndGet() - delivered.get()
          peakOutstanding.accumulateAndGet(outstanding, (a: Long, b: Long) => math.max(a, b))
          reading
        }
        .buffer(32, OverflowStrategy.backpressure)
        .async
        .via(Fleet.aggregate(devices))

      val output = if (sinkRate == 0) producer
        else producer.throttle(sinkRate, 1.second, 1, ThrottleMode.Shaping)
      val started = System.nanoTime()
      val last = Await.result(output.map { snapshot =>
        delivered.incrementAndGet()
        snapshot
      }.withAttributes(Attributes.inputBuffer(1, 1)).runWith(Sink.last), Duration.Inf)
      val elapsed = (System.nanoTime() - started) / 1e9
      val accepted = devices.toLong * rounds
      val ignored = if (duplicateEvery == 0) 0L else accepted / duplicateEvery
      val endRoundOffset = ((rounds - 1) % 5) * 10
      val expectedWatts = (0 until devices).iterator.map { id =>
        (((id % 101) - 50) * 20 + endRoundOffset).toLong
      }.sum
      require(last == Snapshot(accepted + ignored, accepted, ignored, devices, expectedWatts),
        s"output diverged from expected final fleet state: $last")
      require(generated.get() == last.seen && delivered.get() == last.seen, "event count mismatch")
      println("devices,rounds,received,accepted,ignored,net_watts,elapsed_seconds,received_per_second,peak_outstanding_observed")
      println(String.format(Locale.ROOT, "%d,%d,%d,%d,%d,%d,%.6f,%.1f,%d",
        Int.box(devices), Int.box(rounds), Long.box(last.seen), Long.box(last.accepted),
        Long.box(last.ignored), Long.box(last.netWatts), Double.box(elapsed),
        Double.box(last.seen / elapsed), Long.box(peakOutstanding.get())))
    } finally Await.result(system.terminate(), 15.seconds)
  }
}
