package shard

import java.util.concurrent.ForkJoinPool

import scala.annotation.unused

import zio.{Config => _, _}
import zio.stream.ZStream

import shard.interfaces.Storage
import shard.kryo.given

object Server {
  enum Message[E, A] {
    case Ping(msg: String)                   extends Message[Nothing, String]
    case StreamPing(msg: String, count: Int) extends Message[Nothing, Streamed[Nothing, String]]
  }

  object PingPongEntity extends EntityType[Message]("ping-pong")

  private def behavior(@unused entityId: String): UIO[PingPongEntity.Handler] =
    ZIO.succeed(new PingPongEntity.Handler {
      def handle[E, A](message: Message[E, A]): IO[E, A] =
        message match {
          case Message.Ping(msg)              => ZIO.succeed(msg)
          case Message.StreamPing(msg, count) => ZIO.succeed(Streamed(ZStream.repeat(msg).take(count.toLong)))
        }
    })

  private val storage: ULayer[Storage] =
    ZLayer.succeed(new Storage {
      def getAssignments(role: Role): Task[Map[ShardId, Option[PodAddress]]]                       = ZIO.succeed(Map.empty)
      def saveAssignments(role: Role, assignments: Map[ShardId, Option[PodAddress]]): Task[Unit]   = ZIO.unit
      def assignmentsStream(role: Role): ZStream[Any, Throwable, Map[ShardId, Option[PodAddress]]] = ZStream.never
      def getPods: Task[Set[Pod]]                                                                  = ZIO.succeed(Set.empty)
      def savePods(pods: Set[Pod]): Task[Unit]                                                     = ZIO.unit
    })

  private val grpcConfig: ULayer[GrpcConfig] =
    ZLayer.succeed(GrpcConfig.default.copy(executor = Some(ForkJoinPool.commonPool())))

  val sharding: ZLayer[Config, Throwable, Sharding & GrpcConfig] =
    ZLayer.makeSome[Config, Sharding & GrpcConfig](
      storage,
      grpcConfig,
      ZLayer.succeed(Config.default) >>> ShardManagerClient.local,
      GrpcPods.live,
      Sharding.live
    )

  val run: Task[Unit] =
    ZIO
      .scoped[Sharding](
        for {
          _ <- Sharding.registerEntity(PingPongEntity)(behavior)
          _ <- Sharding.registerScoped
          _ <- ZIO.never
        } yield ()
      )
      .provide(
        ZLayer.succeed(Config.default),
        sharding,
        GrpcShardingService.live
      )
}
