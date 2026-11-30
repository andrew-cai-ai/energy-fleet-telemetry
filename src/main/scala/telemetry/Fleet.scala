package telemetry

import akka.NotUsed
import akka.stream.scaladsl.{Flow, Source}

final case class Reading(device: Int, sequence: Long, watts: Int)
final case class Snapshot(seen: Long, accepted: Long, ignored: Long, activeDevices: Int, netWatts: Long)

object Fleet {
  val empty: Snapshot = Snapshot(0, 0, 0, 0, 0)

  /** A materialization represents one fleet. Sequence numbers must increase within a device's lifetime. */
  def aggregate(devices: Int): Flow[Reading, Snapshot, NotUsed] = {
    require(devices > 0, "device count must be positive")
    Flow[Reading].statefulMapConcat { () =>
      val latest = Array.fill[Long](devices)(-1L)
      val power = new Array[Int](devices)
      var summary = empty

      reading => {
        val id = reading.device
        require(id >= 0 && id < devices, s"device ID outside configured fleet: $id")
        require(reading.sequence >= 0, "sequence must be non-negative")

        if (reading.sequence <= latest(id)) {
          summary = summary.copy(seen = summary.seen + 1, ignored = summary.ignored + 1)
        } else {
          val first = latest(id) == -1L
          val delta = reading.watts.toLong - power(id).toLong
          latest(id) = reading.sequence
          power(id) = reading.watts
          summary = summary.copy(
            seen = summary.seen + 1,
            accepted = summary.accepted + 1,
            activeDevices = summary.activeDevices + (if (first) 1 else 0),
            netWatts = summary.netWatts + delta
          )
        }
        List(summary)
      }
    }
  }

  /** Round-robin logical devices. Positive watts denote generation and negative watts denote consumption. */
  def simulate(devices: Int, rounds: Int, duplicateEvery: Int): Source[Reading, NotUsed] = {
    require(devices > 0 && rounds > 0 && duplicateEvery >= 0)
    Source.fromIterator(() => (0 until rounds).iterator.flatMap { round =>
      (0 until devices).iterator.flatMap { id =>
        val sample = Reading(id, round.toLong, ((id % 101) - 50) * 20 + (round % 5) * 10)
        val ordinal = round.toLong * devices + id + 1
        if (duplicateEvery > 0 && ordinal % duplicateEvery == 0) Iterator(sample, sample)
        else Iterator.single(sample)
      }
    })
  }
}
