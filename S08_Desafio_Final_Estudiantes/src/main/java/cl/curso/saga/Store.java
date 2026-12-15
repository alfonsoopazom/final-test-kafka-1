package cl.curso.saga;
import org.bson.Document;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Bean;
import java.util.List;

@Component
public class Store {
 final MongoTemplate db; final TransactionTemplate tx;
 Store(MongoTemplate db,MongoTransactionManager manager){this.db=db;this.tx=new TransactionTemplate(manager);}
 @Bean ApplicationRunner prepareCollections(){return args->{for(String c:List.of("pedidos","stock","reservas","outbox","procesados","recepciones","fallos","barreras"))if(!db.collectionExists(c))db.createCollection(c);};}
 Document get(String c,String id){return db.findById(id,Document.class,c);}
 Document require(String c,String id){var d=get(c,id);if(d==null)throw new IllegalStateException(c+" inexistente: "+id);return d;}
 void insert(String c,Document d){db.insert(d,c);}
 void save(String c,Document d){db.save(d,c);}
 long change(String c,String id,String from,String to){return db.updateFirst(Query.query(Criteria.where("_id").is(id).and("estado").is(from)),new Update().set("estado",to),c).getModifiedCount();}
 void stock(String id,int delta){
   var criteria=Criteria.where("_id").is(id);if(delta<0)criteria.and("disponible").gte(-delta);
   if(db.updateFirst(Query.query(criteria),new Update().inc("disponible",delta),"stock").getModifiedCount()!=1)throw new IllegalStateException("Stock inexistente o insuficiente: "+id);
 }
 List<Document> by(String c,String key,String value){return db.find(Query.query(Criteria.where(key).is(value)),Document.class,c);}
 void out(String type,Document p){insert("outbox",new Document("_id",p.getString("eventoId")).append("pedidoId",p.getString("pedidoId")).append("tipo",type).append("payload",p).append("estado","PENDIENTE"));}
}
