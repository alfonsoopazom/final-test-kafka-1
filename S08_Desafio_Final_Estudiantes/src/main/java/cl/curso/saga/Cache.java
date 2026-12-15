package cl.curso.saga;
import org.bson.Document;
import org.springframework.stereotype.Component;
import org.springframework.data.redis.core.StringRedisTemplate;
import java.time.Duration;

@Component
public class Cache {
 final Store s; final StringRedisTemplate redis;
 Cache(Store s,StringRedisTemplate redis){this.s=s;this.redis=redis;}
 String key(String id){return "s08:pedido:"+id;}
 void invalidate(String id){try{redis.delete(key(id));}catch(RuntimeException ignored){}}
 Document read(String id){
   try{String v=redis.opsForValue().get(key(id));if(v!=null)return new Document("pedidoId",id).append("estado",v).append("fuente","REDIS").append("ttl",redis.getExpire(key(id)));}catch(RuntimeException e){return mongo(id,"MONGO_FALLBACK");}
   var d=mongo(id,"MONGO");String state=d.getString("estado");
   if(java.util.Set.of("CONFIRMADO","CANCELADO").contains(state))try{redis.opsForValue().set(key(id),state,Duration.ofSeconds(60));d.append("ttl",redis.getExpire(key(id)));}catch(RuntimeException e){d.put("fuente","MONGO_FALLBACK");}
   return d;
 }
 Document mongo(String id,String source){return new Document("pedidoId",id).append("estado",s.require("pedidos",id).getString("estado")).append("fuente",source);}
}
