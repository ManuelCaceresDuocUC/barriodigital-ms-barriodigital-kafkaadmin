package cl.barriodigital.kafkaadmin.dto;

/** Dónde quedó el evento: tópico, clave, partición y offset confirmados por Kafka. */
public record PublishedEventResponse(String topic, String key, int partition, long offset) {
}
