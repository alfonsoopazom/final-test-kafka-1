package cl.curso.saga;
import org.bson.Document;
import org.springframework.stereotype.Service;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.avro.generic.GenericRecord;
import org.springframework.data.mongodb.core.query.*;
import org.slf4j.LoggerFactory;

@Service
public class Saga {
 final Store s; final Events ev; final Compensacion comp; final Cache cache; final String role,run;final boolean gate;
 Saga(Store s,Events ev,Compensacion comp,Cache cache,@Value("${lab.role}") String role,@Value("${lab.run}") String run,@Value("${lab.gate-enabled}") boolean gate){this.s=s;this.ev=ev;this.comp=comp;this.cache=cache;this.role=role;this.run=run;this.gate=gate;}
 void requireRun(String id){if(!id.startsWith(run+"-"))throw new IllegalArgumentException("Identificador fuera del run");}
 void create(String id,String product,int qty,boolean approved){
  requireRun(id);requireRun(product);if(qty<=0)throw new IllegalArgumentException("Cantidad positiva requerida");
  s.tx.executeWithoutResult(st->{var p=new Document("_id",id).append("pedidoId",id).append("productoId",product).append("cantidad",qty).append("correlacionId",id+"-saga").append("reservaId",id+"-reserva").append("retiroAutorizado",approved).append("estado","PENDIENTE_RESERVA");s.insert("pedidos",p);s.out("SolicitarReserva",ev.message("SolicitarReserva",p,id+"-solicitud"));});
 }
 @KafkaListener(topics={"${lab.prefix}-solicitar-reserva","${lab.prefix}-liberar-reserva"},autoStartup="#{'${lab.role}' == 'inventario'}")
 void inventory(ConsumerRecord<String,GenericRecord> r){consume(r);}
 @KafkaListener(topics={"${lab.prefix}-inventario-reservado","${lab.prefix}-inventario-liberado"},autoStartup="#{'${lab.role}' == 'pedidos'}")
 void orders(ConsumerRecord<String,GenericRecord> r){consume(r);}
 void consume(ConsumerRecord<String,GenericRecord> r){
   var m=ev.decode(r.value());String id=m.getString("pedidoId"),type=r.value().getSchema().getName();
   requireRun(id);if(!id.equals(r.key())||!r.topic().equals(ev.topic(type)))throw new IllegalArgumentException("Clave/topic no coincide");
   try{s.tx.executeWithoutResult(st->{
     String eid=m.getString("eventoId");
     if(!alreadyProcessed(eid)){
       switch(type){case "SolicitarReserva"->reserve(m);case "InventarioReservado"->reserved(m);case "LiberarReserva"->{comp.release(s,ev,m);if(gate&&s.get("barreras",id)!=null)throw new TransientFailure();}case "InventarioLiberado"->comp.finish(s,m);default->throw new IllegalArgumentException("Tipo desconocido");}
       markProcessed(eid,id);
     }
     String receipt=r.topic()+":"+r.partition()+":"+r.offset();
     if(s.get("recepciones",receipt)==null)s.insert("recepciones",new Document("_id",receipt).append("pedidoId",id).append("eventoId",eid).append("tipo",type).append("correlacionId",m.getString("correlacionId")).append("reservaId",m.getString("reservaId")).append("topic",r.topic()).append("partition",r.partition()).append("offset",r.offset()).append("schema",r.value().getSchema().getFullName()));
   });}catch(TransientFailure e){s.db.upsert(Query.query(Criteria.where("_id").is(id)),new Update().inc("intentos",1),"fallos");throw e;}
   if(role.equals("pedidos"))cache.invalidate(id);
   LoggerFactory.getLogger(getClass()).info("CONSUMIDO tipo={} pedidoId={} eventoId={} correlacionId={} topic={} particion={} offset={}",type,id,m.getString("eventoId"),m.getString("correlacionId"),r.topic(),r.partition(),r.offset());
 }
 void reserve(Document m){
   String rid=m.getString("reservaId");if(s.get("reservas",rid)!=null){check(s.require("reservas",rid),m,true);return;}
   int qty=m.getInteger("cantidad");if(qty<=0)throw new IllegalArgumentException("Cantidad inválida");
   String prod=m.getString("productoId");int before=s.require("stock",prod).getInteger("disponible");s.stock(prod,-qty);
   var r=new Document(m).append("_id",rid).append("estado","RESERVADA").append("stockAntes",before).append("stockTrasReserva",before-qty);
   s.insert("reservas",r);s.out("InventarioReservado",ev.message("InventarioReservado",r,m.getString("pedidoId")+"-reservado"));
 }
 void reserved(Document m){var p=s.require("pedidos",m.getString("pedidoId"));check(p,m,true);if(!"PENDIENTE_RESERVA".equals(p.getString("estado")))return;comp.afterReservation(s,ev,p);}
 static void check(Document d,Document m,boolean qty){for(String field:new String[]{"pedidoId","correlacionId","reservaId"})if(!java.util.Objects.equals(d.getString(field),m.getString(field)))throw new IllegalArgumentException("Correlación inválida: "+field);if(qty&&(!java.util.Objects.equals(d.getString("productoId"),m.getString("productoId"))||!java.util.Objects.equals(d.getInteger("cantidad"),m.getInteger("cantidad"))))throw new IllegalArgumentException("Producto/cantidad no coincide");}
 boolean alreadyProcessed(String eid){return s.get("procesados",eid)!=null;}
 void markProcessed(String eid,String id){s.insert("procesados",new Document("_id",eid).append("pedidoId",id));}
 static class TransientFailure extends RuntimeException{}
}
