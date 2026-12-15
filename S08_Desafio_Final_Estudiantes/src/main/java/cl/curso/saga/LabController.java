package cl.curso.saga;
import org.bson.Document;
import org.springframework.web.bind.annotation.*;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.data.mongodb.core.query.*;
import org.springframework.dao.DuplicateKeyException;
import java.util.Map;

@RestController @RequestMapping("/lab")
public class LabController {
 final Saga saga; final Store s; final Outbox out; final Cache cache;
 LabController(Saga saga,Store s,Outbox out,Cache cache){this.saga=saga;this.s=s;this.out=out;this.cache=cache;}
 void role(String name){if(!name.equals(saga.role))throw new ResponseStatusException(HttpStatus.NOT_FOUND);}
 record Pedido(String pedidoId,String productoId,int cantidad,boolean retiroAutorizado){}
 record Stock(String productoId,int disponible){}
 @GetMapping("/ready") Map<String,Object> ready(){s.db.executeCommand(new Document("ping",1));return Map.of("role",saga.role,"run",saga.run);}
 @PostMapping("/stock") @ResponseStatus(HttpStatus.CREATED) void stock(@RequestBody Stock d){role("inventario");saga.requireRun(d.productoId());if(d.disponible()<0)throw new IllegalArgumentException("Stock inválido");s.insert("stock",new Document("_id",d.productoId()).append("disponible",d.disponible()));}
 @PostMapping("/pedidos") @ResponseStatus(HttpStatus.ACCEPTED) void create(@RequestBody Pedido p){role("pedidos");saga.create(p.pedidoId(),p.productoId(),p.cantidad(),p.retiroAutorizado());}
 @GetMapping("/pedidos/{id}") Document order(@PathVariable String id){role("pedidos");saga.requireRun(id);return cache.read(id);}
 @DeleteMapping("/cache/{id}") void clear(@PathVariable String id){role("pedidos");saga.requireRun(id);cache.invalidate(id);}
 @GetMapping("/inspect/{id}") Document inspect(@PathVariable String id){saga.requireRun(id);return new Document("pedido",s.get("pedidos",id)).append("reserva",s.get("reservas",id+"-reserva")).append("outbox",s.by("outbox","pedidoId",id)).append("recepciones",s.by("recepciones","pedidoId",id)).append("procesados",s.by("procesados","pedidoId",id)).append("fallos",s.get("fallos",id));}
 @GetMapping("/stock/{id}") Document getStock(@PathVariable String id){role("inventario");saga.requireRun(id);return s.require("stock",id);}
 @PostMapping("/replay/{id}") Document replay(@PathVariable String id,@RequestParam(defaultValue="false") boolean nuevo) throws Exception{
   role("pedidos");saga.requireRun(id);var d=s.require("outbox",id+"-liberar");if(!"ENVIADO".equals(d.getString("estado")))throw new IllegalStateException("Esperar ACK original");var p=new Document(d.get("payload",Document.class));if(nuevo)p.put("eventoId",id+"-liberar-nuevo");return out.publish("LiberarReserva",p);
 }
 @PutMapping("/gate/{id}") void gate(@PathVariable String id,@RequestParam boolean activo){role("inventario");saga.requireRun(id);if(!saga.gate)throw new ResponseStatusException(HttpStatus.FORBIDDEN);if(activo)s.save("barreras",new Document("_id",id));else s.db.remove(Query.query(Criteria.where("_id").is(id)),"barreras");}
 @ExceptionHandler(DuplicateKeyException.class) @ResponseStatus(HttpStatus.CONFLICT) Map<String,String> duplicate(){return Map.of("error","ID existente: usar run nuevo, no resetear datos");}
 @ExceptionHandler(IllegalArgumentException.class) @ResponseStatus(HttpStatus.BAD_REQUEST) Map<String,String> bad(IllegalArgumentException e){return Map.of("error",e.getMessage());}
}
