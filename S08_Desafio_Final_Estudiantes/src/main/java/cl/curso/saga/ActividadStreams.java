package cl.curso.saga;

import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.Stores;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.Properties;

@Configuration
@ConditionalOnProperty(name="lab.role",havingValue="pedidos")
class ActividadStreams {
 @Bean(initMethod="start",destroyMethod="close")
 KafkaStreams actividad(@Value("${lab.prefix}") String prefix,
                       @Value("${lab.run}") String run,
                       @Value("${spring.kafka.bootstrap-servers}") String kafka,
                       @Value("${spring.kafka.properties.schema.registry.url}") String registry,
                       @Value("${lab.streams-dir:/tmp/s08-streams}") String dir) {
   var avro=new GenericAvroSerde();
   avro.configure(Map.of("schema.registry.url",registry),false);
   var builder=new StreamsBuilder();
   KStream<String, GenericRecord> eventos=builder.stream(
           List.of(prefix+"-inventario-reservado",prefix+"-inventario-liberado"),
           Consumed.with(Serdes.String(),avro));
   eventos.filter((k,v)->v!=null)
       .selectKey((k,v)->v.get("productoId").toString()+"|"+v.getSchema().getName())
       .mapValues(v->v.get("eventoId").toString())
       .groupByKey(Grouped.with(Serdes.String(),Serdes.String()))
       .count(Materialized.<String,Long>as(Stores.inMemoryKeyValueStore("actividad-por-producto"))
           .withKeySerde(Serdes.String()).withValueSerde(Serdes.Long()).withCachingDisabled()
           )
       .toStream().mapValues(n->Long.toString(n))
       .to(prefix+"-actividad",Produced.with(Serdes.String(),Serdes.String()));
   var p=new Properties();
   p.put(StreamsConfig.APPLICATION_ID_CONFIG,prefix+"-actividad-"+run);
   p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,kafka);
   p.put(StreamsConfig.STATE_DIR_CONFIG,dir);
   p.put(StreamsConfig.REPLICATION_FACTOR_CONFIG,1);
   p.put("auto.offset.reset","earliest");
   p.put("consumer.session.timeout.ms",10000);
   p.put("consumer.heartbeat.interval.ms",2000);
   p.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG,500);
   return new KafkaStreams(builder.build(),p);
 }
}
