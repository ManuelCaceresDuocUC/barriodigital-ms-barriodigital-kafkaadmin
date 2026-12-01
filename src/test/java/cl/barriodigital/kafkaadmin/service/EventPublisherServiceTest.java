package cl.barriodigital.kafkaadmin.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import cl.barriodigital.kafkaadmin.config.PublishingProperties;
import cl.barriodigital.kafkaadmin.dto.PublishEventRequest;
import cl.barriodigital.kafkaadmin.dto.PublishedEventResponse;
import cl.barriodigital.kafkaadmin.exception.InvalidKafkaRequestException;
import cl.barriodigital.kafkaadmin.exception.KafkaOperationException;
import tools.jackson.databind.json.JsonMapper;

class EventPublisherServiceTest {

    private static final PublishingProperties PROPERTIES =
            new PublishingProperties(List.of("requests.events", "audit.timeline"), Duration.ofMillis(200));

    private Producer<String, String> producer;
    private EventPublisherService service;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        producer = mock(Producer.class);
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

    private static RecordMetadata confirmation(String topic, int partition, long offset) {
        RecordMetadata metadata = mock(RecordMetadata.class);
        when(metadata.topic()).thenReturn(topic);
        when(metadata.partition()).thenReturn(partition);
        when(metadata.offset()).thenReturn(offset);
        return metadata;
    }

    @SuppressWarnings("unchecked")
    private ArgumentCaptor<ProducerRecord<String, String>> publishedRecord(String topic) {
        RecordMetadata metadata = confirmation(topic, 1, 7);
        when(producer.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(metadata));
        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        service.publish(new PublishEventRequest(topic, "15", payload()));
        verify(producer).send(captor.capture());
        return captor;
    }

    @Test
    void publicaElPayloadTalCualConSuClave() {
        ProducerRecord<String, String> record = publishedRecord("requests.events").getValue();

        assertThat(record.topic()).isEqualTo("requests.events");
        assertThat(record.key()).isEqualTo("15");
        // Se compara el contenido, no el texto: el orden de los campos del JSON no importa a los consumidores.
        assertThat(JsonMapper.builder().build().readValue(record.value(), Map.class)).isEqualTo(payload());
    }

    @Test
    @SuppressWarnings("unchecked")
    void respondeConLaUbicacionQueConfirmoKafka() {
        RecordMetadata metadata = confirmation("requests.events", 2, 42);
        when(producer.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(metadata));

        PublishedEventResponse response = service.publish(new PublishEventRequest("requests.events", "15", payload()));

        assertThat(response).isEqualTo(new PublishedEventResponse("requests.events", "15", 2, 42));
    }

    @Test
    void publicaEnElSegundoTopicoPermitido() {
        assertThat(publishedRecord("audit.timeline").getValue().topic()).isEqualTo("audit.timeline");
    }

    @Test
    void rechazaUnTopicoQueNoEstaPermitidoYNoPublicaNada() {
        assertThatThrownBy(() -> service.publish(new PublishEventRequest("otro.topico", "15", payload())))
                .isInstanceOf(InvalidKafkaRequestException.class)
                .hasMessageContaining("otro.topico");

        verifyNoInteractions(producer);
    }

    @Test
    @SuppressWarnings("unchecked")
    void siKafkaRechazaElMensajeResponde502() {
        when(producer.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("sin réplicas suficientes")));

        assertThatThrownBy(() -> service.publish(new PublishEventRequest("requests.events", "15", payload())))
                .isInstanceOf(KafkaOperationException.class)
                .hasMessageContaining("sin réplicas suficientes");
    }

    @Test
    @SuppressWarnings("unchecked")
    void siSendFallaDeFormaSincronaResponde502() {
        when(producer.send(any(ProducerRecord.class))).thenThrow(new IllegalStateException("sin metadatos"));

        assertThatThrownBy(() -> service.publish(new PublishEventRequest("requests.events", "15", payload())))
                .isInstanceOf(KafkaOperationException.class)
                .hasMessageContaining("sin metadatos");
    }

    @Test
    @SuppressWarnings("unchecked")
    void siKafkaNoConfirmaAntesDelPlazoResponde502() {
        when(producer.send(any(ProducerRecord.class))).thenReturn(new CompletableFuture<RecordMetadata>());

        assertThatThrownBy(() -> service.publish(new PublishEventRequest("requests.events", "15", payload())))
                .isInstanceOf(KafkaOperationException.class)
                .hasMessageContaining("no respondió a tiempo");
    }
}
