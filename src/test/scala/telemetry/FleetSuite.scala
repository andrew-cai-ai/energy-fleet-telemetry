package telemetry

import akka.actor.ActorSystem
import akka.stream.{Materializer, SystemMaterializer}
import akka.stream.scaladsl.{Sink, Source}
import akka.stream.testkit.scaladsl.TestSink
import scala.concurrent.Await
import scala.concurrent.duration._

class FleetSuite extends munit.FunSuite {
  implicit val system: ActorSystem = ActorSystem("fleet-tests")
  implicit val mat: Materializer = SystemMaterializer(system).materializer

  override def afterAll(): Unit = {
    Await.result(system.terminate(), 15.seconds)
    super.afterAll()
  }

  test("replace each device's contribution; ignore duplicates and out-of-order readings") {
    val data = List(Reading(0, 0, 50), Reading(1, 4, -20), Reading(0, 1, 40),
      Reading(0, 1, 88), Reading(1, 2, 500))
    val snapshots = Await.result(Source(data).via(Fleet.aggregate(2)).runWith(Sink.seq), 5.seconds)
    assertEquals(snapshots.map(_.netWatts).toList, List(50L, 30L, 20L, 20L, 20L))
    assertEquals(snapshots.last, Snapshot(5, 3, 2, 2, 20))
  }

  test("a new materialization owns independent state") {
    val graph = Fleet.simulate(3, 2, 2).via(Fleet.aggregate(3))
    for (_ <- 0 until 2) {
      val last = Await.result(graph.runWith(Sink.last), 5.seconds)
      assertEquals(last, Snapshot(9, 6, 3, 3, -2910))
    }
  }

  test("power deltas fit in Long across the full range of an Int sensor") {
    val extremes = List(Reading(0, 0, Int.MinValue), Reading(0, 1, Int.MaxValue))
    val last = Await.result(Source(extremes).via(Fleet.aggregate(1)).runWith(Sink.last), 5.seconds)
    assertEquals(last.netWatts, Int.MaxValue.toLong)
  }

  test("reject out-of-range IDs and negative sequence numbers") {
    val invalid = List(Reading(-1, 1, 0), Reading(2, 1, 0), Reading(0, -1, 0))
    invalid.foreach { reading =>
      intercept[IllegalArgumentException] {
        Await.result(Source.single(reading).via(Fleet.aggregate(2)).runWith(Sink.last), 5.seconds)
      }
    }
  }

  test("subscriber controls delivery one request at a time") {
    val probe = Fleet.simulate(1, 3, 0).via(Fleet.aggregate(1)).runWith(TestSink.probe[Snapshot])
    probe.ensureSubscription()
    probe.expectNoMessage(100.millis)
    probe.request(1)
    probe.expectNext(Snapshot(1, 1, 0, 1, -1000))
    probe.expectNoMessage(100.millis)
    probe.request(3)
    probe.expectNext(Snapshot(2, 2, 0, 1, -990))
    probe.expectNext(Snapshot(3, 3, 0, 1, -980))
    probe.expectComplete()
  }
}
