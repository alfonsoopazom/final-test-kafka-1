package cl.curso.saga;

import org.bson.Document;
import org.springframework.stereotype.Component;

@Component
public class Compensacion {

    void afterReservation(Store s, Events ev, Document p) {
        String id = p.getString("pedidoId");
        boolean autorizado = Boolean.TRUE.equals(p.getBoolean("retiroAutorizado"));
        if (autorizado) {
            if (s.change("pedidos", id, "PENDIENTE_RESERVA", "CONFIRMADO") != 1)
                throw new IllegalStateException("Conflicto");
            return;
        }
        if (s.change("pedidos", id, "PENDIENTE_RESERVA", "PENDIENTE_COMPENSACION") != 1)
            throw new IllegalStateException("Conflicto");
        p.append("motivo", "RETIRO_NO_AUTORIZADO").append("estado", "PENDIENTE_COMPENSACION");
        s.save("pedidos", p);
        s.out("LiberarReserva", ev.message("LiberarReserva", p, id + "-liberar"));
    }

    void release(Store s, Events ev, Document m) {
        var r = s.require("reservas", m.getString("reservaId"));
        Saga.check(r, m, false);
        String estado = r.getString("estado");
        if ("LIBERADA".equals(estado)) return;
        if (!"RESERVADA".equals(estado)) throw new IllegalStateException("Estado de reserva inválido: " + estado);
        if (s.change("reservas", r.getString("_id"), "RESERVADA", "LIBERADA") != 1)
            throw new IllegalStateException("Conflicto");
        r.append("estado", "LIBERADA");
        s.save("reservas", r);
        s.stock(r.getString("productoId"), r.getInteger("cantidad"));
        s.out("InventarioLiberado", ev.message("InventarioLiberado", r, r.getString("pedidoId") + "-liberado"));
    }

    void finish(Store s, Document m) {
        String id = m.getString("pedidoId");
        var p = s.require("pedidos", id);
        Saga.check(p, m, true);
        if ("CANCELADO".equals(p.getString("estado"))) return;
        s.change("pedidos", id, "PENDIENTE_COMPENSACION", "CANCELADO");
    }
}
