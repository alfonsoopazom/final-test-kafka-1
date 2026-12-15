package cl.curso.saga;
import java.util.Map;
import java.util.HashMap;
import java.time.Instant;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.bson.Document;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Value;

@Component
public class Events {
 static final Map<String,String> SUFFIX=Map.of("SolicitarReserva","solicitar-reserva","InventarioReservado","inventario-reservado","LiberarReserva","liberar-reserva","InventarioLiberado","inventario-liberado");
 private final Map<String,Schema> schemas=new HashMap<>();
 private final String prefix;
 Events(@Value("${lab.prefix}") String prefix) throws java.io.IOException {
   this.prefix=prefix;
   for(String t:SUFFIX.keySet())try(var in=new ClassPathResource("avro/"+t+".avsc").getInputStream()){schemas.put(t,new Schema.Parser().parse(in));}
 }
 String topic(String t){return prefix+"-"+SUFFIX.get(t);}
 Document message(String type,Document origin,String id){
   var p=new Document("eventoId",id).append("pedidoId",origin.getString("pedidoId"))
       .append("correlacionId",origin.getString("correlacionId")).append("fecha",Instant.now().toEpochMilli()).append("reservaId",origin.getString("reservaId"));
   if(type.equals("LiberarReserva"))p.append("motivo","RETIRO_NO_AUTORIZADO");
   else p.append("productoId",origin.getString("productoId")).append("cantidad",origin.getInteger("cantidad"));
   return p;
 }
 GenericRecord encode(String type,Document p){var r=new GenericData.Record(schemas.get(type)); for(var f:r.getSchema().getFields())r.put(f.name(),p.get(f.name()));return r;}
 Document decode(GenericRecord r){var p=new Document();for(var f:r.getSchema().getFields()){Object v=r.get(f.name());p.put(f.name(),v instanceof CharSequence?v.toString():v);}return p;}
}
