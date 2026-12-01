package cl.barriodigital.kafkaadmin.dto;

import java.util.Map;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

/**
 * Evento que un microservicio pide publicar. El contenido se publica tal cual: quien llama arma su mensaje
 * (con su eventId, hora y campos) y este servicio solo lo entrega al tópico con la clave indicada.
 */
public record PublishEventRequest(
        @NotBlank(message = "El tópico es obligatorio")
        @Size(max = 249, message = "El tópico no puede superar los 249 caracteres")
        String topic,
        @NotBlank(message = "La clave es obligatoria")
        @Size(max = 255, message = "La clave no puede superar los 255 caracteres")
        String key,
        @NotNull(message = "El payload es obligatorio")
        Map<String, Object> payload) {
}
