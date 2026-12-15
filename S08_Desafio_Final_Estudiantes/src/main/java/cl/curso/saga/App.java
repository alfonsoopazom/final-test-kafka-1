package cl.curso.saga;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.util.backoff.FixedBackOff;

@SpringBootApplication @EnableScheduling
public class App {
 public static void main(String[] args){SpringApplication.run(App.class,args);}
 @Bean MongoTransactionManager mongoTx(MongoDatabaseFactory f){return new MongoTransactionManager(f);}
 @Bean DefaultErrorHandler kafkaErrors(){
   // Laboratorio: conservar el registro pendiente; intervención humana en errores permanentes.
   var h=new DefaultErrorHandler(new FixedBackOff(1000L,FixedBackOff.UNLIMITED_ATTEMPTS));
   return h;
 }
}
