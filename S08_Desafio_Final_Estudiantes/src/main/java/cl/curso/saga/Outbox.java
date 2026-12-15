package cl.curso.saga;
import org.bson.Document;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Update;
import org.slf4j.LoggerFactory;
import java.util.concurrent.TimeUnit;

@Component
public class Outbox {
 final Store s;final Events ev;final KafkaTemplate<String,Object> kafka;
 Outbox(Store s,Events ev,KafkaTemplate<String,Object> kafka){this.s=s;this.ev=ev;this.kafka=kafka;}
 Document publish(String type,Document p) throws Exception{
   var m=kafka.send(ev.topic(type),p.getString("pedidoId"),ev.encode(type,p)).get(10,TimeUnit.SECONDS).getRecordMetadata();
   LoggerFactory.getLogger(getClass()).info("PUBLICADO tipo={} eventoId={} pedidoId={} topic={} particion={} offset={}",type,p.getString("eventoId"),p.getString("pedidoId"),m.topic(),m.partition(),m.offset());
   return new Document("topic",m.topic()).append("partition",m.partition()).append("offset",m.offset());
 }
 @Scheduled(fixedDelay=500)
 void poll(){for(var d:s.db.find(Query.query(Criteria.where("estado").is("PENDIENTE")).limit(20),Document.class,"outbox"))try{
   var m=publish(d.getString("tipo"),d.get("payload",Document.class));
   s.db.updateFirst(Query.query(Criteria.where("_id").is(d.getString("_id"))),new Update().set("estado","ENVIADO").set("metadata",m),"outbox");
 }catch(Exception e){LoggerFactory.getLogger(getClass()).warn("Outbox pendiente id={} causa={}",d.getString("_id"),e.getClass().getSimpleName());}}
}
