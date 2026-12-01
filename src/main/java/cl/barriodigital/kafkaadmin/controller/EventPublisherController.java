package cl.barriodigital.kafkaadmin.controller;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import cl.barriodigital.kafkaadmin.dto.PublishEventRequest;
import cl.barriodigital.kafkaadmin.dto.PublishedEventResponse;
import cl.barriodigital.kafkaadmin.service.EventPublisherService;
import io.swagger.v3.oas.annotations.Hidden;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;

/**
 * Publicación de eventos para los demás microservicios (uso interno, no del frontend). No exige token:
 * solo se alcanza por la red de Docker, porque el BFF únicamente reenvía las rutas {@code /api/**}.
 * Responde 202 cuando Kafka confirmó el evento, 400 si los datos o el tópico no son válidos y 502 si
 * Kafka no responde.
 */
@Hidden
@RestController
@RequestMapping("/internal/events")
@RequiredArgsConstructor
public class EventPublisherController {

    private final EventPublisherService service;

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public PublishedEventResponse publish(@Valid @RequestBody PublishEventRequest request) {
        return service.publish(request);
    }
}
