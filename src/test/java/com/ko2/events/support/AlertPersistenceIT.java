package com.ko2.events.support;

import com.ko2.events.model.AlertEntry;
import com.ko2.events.model.AuditEntry;
import com.ko2.events.repository.AlertEntryRepository;
import com.ko2.events.repository.AuditEntryRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.PageRequest;

import java.time.LocalDateTime;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Nacio el 2026-11-28, con el paso de MySQL (Aiven) a Postgres. Fija dos cosas
 * que, hasta ese dia, ningun test podia ver porque la bateria corria con
 * create-drop sobre las tablas que Hibernate deducia de las entidades, y no
 * sobre las de produccion:
 *
 * <ul>
 *   <li><b>Una alerta se puede guardar.</b> La alert_events de Aiven tenia un
 *   event_type NOT NULL sin valor por defecto que AlertEntry no rellena: cada
 *   save() habria fallado con ERROR 1364. Ningun test guardaba una alerta
 *   contra una base de verdad (AlertConsumerTest usa un mock del repositorio).
 *   Reproducido: este test, contra una copia del esquema de Aiven, da rojo.</li>
 *   <li><b>findByUsername no distingue mayusculas</b>, como con la collation
 *   utf8mb4_0900_ai_ci de MySQL. En Postgres solo lo hace la collation de
 *   db/schema-postgres.sql.</li>
 * </ul>
 *
 * <p>Usuarios con UUID: la base es compartida por toda la bateria, y otros
 * tests escriben en las mismas tablas.
 */
class AlertPersistenceIT extends EventsIntegrationTest {

    @Autowired
    private AlertEntryRepository alertas;

    @Autowired
    private AuditEntryRepository auditoria;

    @Test
    @DisplayName("una alerta se guarda y se lee de la tabla real")
    void unaAlertaSeGuarda() {
        String usuario = "alerta-" + UUID.randomUUID();
        LocalDateTime ahora = LocalDateTime.of(2026, 11, 28, 12, 0);

        alertas.saveAndFlush(AlertEntry.builder()
                .username(usuario)
                .requestCount(11)
                .windowStart(ahora.minusMinutes(1))
                .detectedAt(ahora)
                .build());

        var pagina = alertas.findByUsernameOrderByDetectedAtDesc(usuario, PageRequest.of(0, 10));
        assertThat(pagina.getContent()).singleElement()
                .satisfies(a -> assertThat(a.getRequestCount()).isEqualTo(11));
    }

    @Test
    @DisplayName("buscar la auditoria de un usuario no distingue mayusculas, como en MySQL")
    void auditoriaPorUsuarioSinMayusculas() {
        String usuario = "audit-" + UUID.randomUUID();
        auditoria.saveAndFlush(AuditEntry.builder()
                .eventType("USER_LOGIN")
                .username(usuario)
                .timestamp(LocalDateTime.of(2026, 11, 28, 12, 0))
                .build());

        var pagina = auditoria.findByUsernameOrderByTimestampDesc(usuario.toUpperCase(), PageRequest.of(0, 10));

        assertThat(pagina.getContent()).hasSize(1);
    }
}
