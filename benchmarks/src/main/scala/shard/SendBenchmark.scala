package shard

import java.util.concurrent.TimeUnit

import scala.compiletime.uninitialized

import org.openjdk.jmh.annotations._
import zio.{durationInt, Fiber, Runtime, Unsafe, ZIO}

@State(Scope.Thread)
@BenchmarkMode(Array(Mode.Throughput))
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 3, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 3, time = 3, timeUnit = TimeUnit.SECONDS)
@Fork(1)
class SendBenchmark {
  private var fiber: Fiber[Any, Any] = uninitialized

  @Setup
  def setup(): Unit =
    fiber = Unsafe.unsafe(implicit unsafe => Runtime.default.unsafe.run(Server.run.forkDaemon <* ZIO.sleep(3.seconds)).getOrThrow())

  @TearDown
  def tearDown(): Unit =
    Unsafe.unsafe(implicit unsafe => Runtime.default.unsafe.run(fiber.interrupt): Unit)

  @Benchmark
  def send(): Unit =
    Unsafe.unsafe(implicit unsafe => Runtime.default.unsafe.run(Client.send(100, 8)).getOrThrow())

  // 8 parallel server-streams, each receiving 100 messages → 800 messages per op
  @Benchmark
  def serverStream(): Unit =
    Unsafe.unsafe(implicit unsafe => Runtime.default.unsafe.run(Client.sendStream(8, 100, 8)).getOrThrow())
}
