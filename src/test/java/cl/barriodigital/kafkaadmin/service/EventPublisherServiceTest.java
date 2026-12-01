package cl.barriodigital.kafkaadmin.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import cl.barriodigital.kafkaadmin.config.PublishingProperties;
import cl.barriodigital.kafkaadmin.dto.PublishEventRequest;
import cl.barriodigital.kafkaadmin.dto.PublishedEventResponse;
import cl.barriodigital.kafkaadmin.exception.InvalidKafkaRequestException;
import cl.barriodigital.kafkaadmin.exception.KafkaOperationException;
import tools.jackson.databind.json.JsonMapper;

class EventPublisherServiceTest {

    private static final PublishingProperties PROPERTIES =
            new PublishingProperties(List.of("requests.events", "audit.timeline"), Duration.ofMillis(200));

    private MockProducer<String, String> producer;
    private EventPublisherService service;

    @BeforeEach
    void setUp() {
        producer = new MockProducer<>(true, new StringSerializer(), new StringSerializer());
        service = new EventPublisherService(producer, PROPERTIES, JsonMapper.builder().build());
    }

    private static Map<String, Object> payload() {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("eventId", "abc");
        payload.put("requestId", 15);
        payload.put("previousStatus", null);
        payload.put("status", "ADMITIDO");
        return payload;
    }

    @Test
    void publicaElPayloadTalCualConSuClave() {
        PublishedEventResponse response =
                service.publish(new PublishEventRequest("requests.events", "15", payload()));

        assertThat(producer.history()).hasSize(1);
        var record = producer.history().get(0);
        assertThat(record.topic()).isEqualTo("requests.events");
        assertThat(record.key()).isEqualTo("15");
        // Se compara el contenido, no el texto: el orden de los campos del JSON no importa a los consumidores.
        assertThat(JsonMapper.builder().build().readValue(record.value(), Map.class)).isEqualTo(payload());
        assertThat(response.topic()).isEqualTo("requests.events");
        assertThat(response.key()).isEqualTo("15");
    }

    @Test
    void publicaEnElSegundoTopicoPermitido() {
        service.publish(new PublishEventRequest("audit.timeline", "15", payload()));

        assertThat(producer.history()).extracting(r -> r.topic()).containsExactly("audit.timeline");
    }

    @Test
    void rechazaUnTopicoQueNoEstaPermitidoYNoPublicaNada() {
        assertThatThrownBy(() -> service.publish(new PublishEventRequest("otro.topico", "15", payload())))
                .isInstanceOf(InvalidKafkaRequestException.class)
                .hasMessageContaining("otro.topico");

        assertThat(producer.history()).isEmpty();
    }

    @Test
    void siKafkaRechazaElMensajeResponde502() {
        producer.errorNext(new RuntimeException("sin réplicas suficientes"));

        assertThatThrownBy(() -> service.publish(new PublishEventRequest("requests.events", "15", payload())))
                .isInstanceOf(KafkaOperationException.class)
                .hasMessageContaining("sin réplicas suficientes");
    }

    @Test
    void siKafkaNoConfirmaAntesDelPlazoResponde502() {
        MockProducer<String, String> silent = new MockProducer<>(false, new StringSerializer(), new StringSerializer());
        EventPublisherService slow = new EventPublisherService(silent, PROPERTIES, JsonMapper.builder().build());

        assertThatThrownBy(() -> slow.publish(new PublishEventRequest("requests.events", "15", payload())))
                .isInstanceOf(KafkaOperationException.class)
                .hasMessageContaining("no respondió a tiempo");
    }
}
