package shard.kryo

import com.typesafe.config.{Config, ConfigFactory}
import io.altoo.serialization.kryo.scala.ScalaKryoSerializer

import shard.interfaces.MessageCodec
import shard.interfaces.MessageCodec.Codec

/**
  * A `MessageCodec` backed by Kryo, the same for every message type.
  * Import `shard.kryo.given` to use it with the default configuration.
  */
object KryoMessageCodec {

  /**
    * Shared `ScalaKryoSerializer` built from Typesafe Config's reference configuration.
    * The serializer manages a Kryo pool internally and is safe to share across the whole pod.
    */
  lazy val defaultSerializer: ScalaKryoSerializer =
    new ScalaKryoSerializer(ConfigFactory.defaultReference(), getClass.getClassLoader)

  /**
    * Create a Kryo codec that uses [[defaultSerializer]].
    */
  def default[Msg[_, _]]: MessageCodec[Msg] = fromSerializer(defaultSerializer)

  /**
    * Create a Kryo codec from the given Typesafe Config.
    * See https://github.com/altoo-ag/scala-kryo-serialization for the available options.
    */
  def fromConfig[Msg[_, _]](config: Config): MessageCodec[Msg] =
    fromSerializer(new ScalaKryoSerializer(config, getClass.getClassLoader))

  private def fromSerializer[Msg[_, _]](serializer: ScalaKryoSerializer): MessageCodec[Msg] =
    MessageCodec.uniform(
      Codec(value => serializer.serialize(value).get, bytes => serializer.deserialize[Any](bytes).get)
    )
}
