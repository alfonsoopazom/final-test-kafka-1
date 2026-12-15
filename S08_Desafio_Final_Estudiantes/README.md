# Sesión 8 · Desafío final: una reserva que debe liberarse

**Tiempo total: 150 minutos.** Este ZIP trae datos sintéticos, contratos y el flujo normal. No se necesita código, archivos, resultados ni cuentas de otras sesiones.

La plataforma reserva productos antes de comprobar la autorización de retiro. Si se rechaza, debe devolver la cantidad que realmente reservó. Un comando duplicado no puede devolver unidades dos veces. Su objetivo es defenderlo con estados, stock y evidencia de Kafka; una captura de “arrancó” o un ACK no bastan.

## 1. Arranque y línea base (00–25)

Requisitos: Docker con Compose v2, Python 3.9+, terminal y editor. En Windows use WSL con Docker Desktop integrado o sustituya `python3` por `py -3` en PowerShell. Antes de clase ejecute una vez `preparar`: descarga imágenes y dependencias públicas. No se pide iniciar sesión ni cargar claves. Después de precargar, los servicios del ejercicio corren en la máquina. Si Docker no tiene el stack listo, trabaje en dupla con un equipo habilitado.

Desde la carpeta que contiene `local.py`:

```bash
python3 local.py preparar aula
python3 local.py iniciar aula
python3 local.py contratos aula
python3 local.py probar aula normal
```

El arranque deja seis contenedores; el registro muestra cuatro subjects Avro. A1 debe quedar CONFIRMADO, reserva RESERVADA y stock 16 (20 − 4). Abra el JSON que imprime el script. Identifique topic, partición y offset de una recepción; siga `pedidoId`, `correlacionId` y `reservaId` entre Pedidos e Inventario. Piense: ¿qué prueba el ACK de Kafka y qué no?

## 2. Complete tres decisiones (25–75)

Abra `src/main/java/cl/curso/saga/Compensacion.java`. No modifique infraestructura, contratos, el flujo normal ni el stock a mano.

1. **Pedidos:** al recibir la confirmación de reserva y detectar retiro no autorizado, deje el pedido en el estado pendiente adecuado y guarde el comando `LiberarReserva` en Outbox. Use motivo `RETIRO_NO_AUTORIZADO` e ID lógico estable. Pista: `Store.change` informa cuántos documentos cambió. Guarde también el motivo en el pedido; en el payload es un campo Avro obligatorio. Use la transacción existente, no un envío Kafka directo.
2. **Inventario:** verifique la identidad de la reserva. Solo una transición válida desde RESERVADA permite tocar stock. La cantidad sale de la reserva persistida, no del comando. Prepare el evento `InventarioLiberado` en el mismo cambio local.
3. **Pedidos:** después de consumir el resultado correlacionado, cierre solo desde el estado pendiente correcto. No cancele al recibir el ACK del comando. Conserve el estado ante una reentrega.

Pista si se atasca: marque en papel quién posee cada estado y qué mensaje recibe antes de cambiarlo. La deduplicación por `eventoId` ya tiene una base en `Saga.java`; una reserva ya liberada necesita protección incluso si llega un comando con ID nuevo.

## 3. Pruebe, observe y explique (75–130)

Complete las aserciones de `check`, `check_replay` y `check_cache` en `scripts/pruebas.py`, luego:

```bash
python3 local.py recompilar aula
python3 local.py probar aula
python3 local.py logs aula
python3 local.py metricas aula
```

El script crea IDs nuevos para cada corrida y entrega el directorio de evidencia por consola. Use el sufijo del lote de su A2 para localizar la proyección correcta entre corridas. Si pidió un número de registros que no existe, el lector de métricas termina por tiempo de espera; eso no prueba que no haya mensajes.

| Caso | Qué mirar |
|---|---|
| A1 · Retiro autorizado | CONFIRMADO, RESERVADA, stock 16. |
| A2 · Retiro rechazado | El stock bajó de 15 a 10 al reservar; tras la liberación vuelve a 15. Reserva LIBERADA, pedido CANCELADO y mismo correlacionId. |
| A3 · Reentrega | Mismo eventoId de liberación en otro offset. Stock 15, misma reserva y un solo evento de resultado en Outbox. |
| Caché | Lectura fría MONGO y luego REDIS con TTL positivo; estado CANCELADO. Redis no decide stock. |
| Kafka Streams | Encuentre para el A-CABLE de su lote un conteo de InventarioReservado y otro de InventarioLiberado. Explique por qué la proyección de actividad no modifica ni certifica el stock. |

Opcional: `python3 local.py probar aula extra` ejecuta A1–A5 en un lote nuevo. A4 usa otro eventoId para la misma reserva. A5 activa una falla transitoria: compruebe PENDIENTE_COMPENSACION y stock 9 antes de retomar; luego CANCELADO y stock 11. Complete `check_pending` para afirmar ese resultado.

## 4. Entrega y defensa breve (130–150)

Entregue `Compensacion.java`, `scripts/pruebas.py` y una copia de `plantilla_evidencias.md` completa con resultados esperados, observados o no ejecutados. Incluya un offset original y otro de reentrega, estado y stock de Mongo, evidencia de Redis y una línea de Streams. Cierre con dos frases: por qué un ACK no equivale a una cancelación, y por qué un conteo de eventos no equivale a un inventario.

Criterios: 40% flujo y compensación; 25% idempotencia; 25% evidencias de Kafka, Avro, Mongo, Redis y Streams; 10% explicación. No incluya datos personales, credenciales ni evidencia de otra sesión.

`python3 local.py parar aula` detiene solo este laboratorio, sin borrar volúmenes. El kit docente y el estudiantil usan los mismos puertos de host por defecto; ejecute uno a la vez o use tres puertos distintos con `S08_PEDIDOS_PORT`, `S08_INVENTARIO_PORT`, `S08_REGISTRY_PORT` en todos los comandos.
