package cl.barriodigital.kafkaadmin.service;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.stereotype.Service;

import cl.barriodigital.kafkaadmin.config.PublishingProperties;
import cl.barriodigital.kafkaadmin.dto.PublishEventRequest;
import cl.barriodigital.kafkaadmin.dto.PublishedEventResponse;
import cl.barriodigital.kafkaadmin.exception.InvalidKafkaRequestException;
import cl.barriodigital.kafkaadmin.exception.KafkaOperationException;
import lombok.extern.slf4j.Slf4j;
import tools.jackson.databind.json.JsonMapper;

/**
 * Único punto por el que los microservicios publican en Kafka: la conexión, el formato JSON y los tópicos
 * permitidos viven aquí y no se repiten en cada servicio. Espera la confirmación de Kafka (acks=all) para
 * responder, de modo que quien llama sabe si el evento quedó guardado.
 */
@Slf4j
@Service
public class EventPublisherService {

    private final Producer<String, String> producer;
    private final PublishingProperties publishing;
    private final JsonMapper json;

    public EventPublisherService(Producer<String, String> producer, PublishingProperties publishing, JsonMapper json) {
        this.producer = producer;
        this.publishing = publishing;
        this.json = json;
    }

    public PublishedEventResponse publish(PublishEventRequest request) {
        if (!publishing.allows(request.topic())) {
            throw new InvalidKafkaRequestException("El tópico '" + request.topic() + "' no está permitido para publicar");
        }
        String body = serialize(request);
        RecordMetadata metadata = send(request, body);
        log.info("Evento publicado: tópico={}, clave={}, partición={}, offset={}",
                metadata.topic(), request.key(), metadata.partition(), metadata.offset());
        return new PublishedEventResponse(metadata.topic(), request.key(), metadata.partition(), metadata.offset());
    }

    private String serialize(PublishEventRequest request) {
        try {
            return json.writeValueAsString(request.payload());
        } catch (RuntimeException ex) {
            throw new InvalidKafkaRequestException("El payload no se pudo convertir a JSON");
        }
    }

    private RecordMetadata send(PublishEventRequest request, String body) {
        String action = "publicar en '" + request.topic() + "'";
        try {
            return producer.send(new ProducerRecord<>(request.topic(), request.key(), body))
                    .get(publishing.sendTimeout().toMillis() + 1_000, TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new KafkaOperationException("No se pudo " + action + ": la operación fue interrumpida", ex);
        } catch (TimeoutException ex) {
            throw new KafkaOperationException("No se pudo " + action + ": Kafka no respondió a tiempo", ex);
        } catch (ExecutionException ex) {
            Throwable cause = ex.getCause() == null ? ex : ex.getCause();
            throw new KafkaOperationException("No se pudo " + action + ": " + cause.getMessage(), cause);
        } catch (RuntimeException ex) {
            // send() también puede fallar de forma síncrona (por ejemplo, sin metadatos del clúster a tiempo).
            throw new KafkaOperationException("No se pudo " + action + ": " + ex.getMessage(), ex);
        }
    }
}
