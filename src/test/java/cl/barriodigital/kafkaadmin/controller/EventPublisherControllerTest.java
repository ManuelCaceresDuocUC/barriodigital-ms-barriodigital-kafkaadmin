package cl.barriodigital.kafkaadmin.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import cl.barriodigital.kafkaadmin.dto.PublishEventRequest;
import cl.barriodigital.kafkaadmin.dto.PublishedEventResponse;
import cl.barriodigital.kafkaadmin.exception.GlobalExceptionHandler;
import cl.barriodigital.kafkaadmin.exception.InvalidKafkaRequestException;
import cl.barriodigital.kafkaadmin.exception.KafkaOperationException;
import cl.barriodigital.kafkaadmin.service.EventPublisherService;

class EventPublisherControllerTest {

    private static final String BODY =
            "{\"topic\":\"requests.events\",\"key\":\"15\",\"payload\":{\"requestId\":15,\"crew\":{\"name\":\"A\"}}}";

    private EventPublisherService service;
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        service = mock(EventPublisherService.class);
        mvc = MockMvcBuilders.standaloneSetup(new EventPublisherController(service))
                .setControllerAdvice(new GlobalExceptionHandler()).build();
    }

    @Test
    void publicaYResponde202ConLaUbicacionDelEvento() throws Exception {
        when(service.publish(any())).thenReturn(new PublishedEventResponse("requests.events", "15", 1, 7));

        mvc.perform(post("/internal/events").contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.topic").value("requests.events"))
                .andExpect(jsonPath("$.partition").value(1))
                .andExpect(jsonPath("$.offset").value(7));

        ArgumentCaptor<PublishEventRequest> captor = ArgumentCaptor.forClass(PublishEventRequest.class);
        verify(service).publish(captor.capture());
        org.assertj.core.api.Assertions.assertThat(captor.getValue().payload()).containsKey("crew");
    }

    @Test
    void rechazaUnaClaveVaciaSinLlamarAlServicio() throws Exception {
        mvc.perform(post("/internal/events").contentType(MediaType.APPLICATION_JSON)
                .content("{\"topic\":\"requests.events\",\"key\":\" \",\"payload\":{}}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value(org.hamcrest.Matchers.containsString("key")));

        verifyNoInteractions(service);
    }

    @Test
    void rechazaUnPayloadAusente() throws Exception {
        mvc.perform(post("/internal/events").contentType(MediaType.APPLICATION_JSON)
                .content("{\"topic\":\"requests.events\",\"key\":\"15\"}"))
                .andExpect(status().isBadRequest());

        verifyNoInteractions(service);
    }

    @Test
    void unTopicoNoPermitidoEs400() throws Exception {
        when(service.publish(any())).thenThrow(new InvalidKafkaRequestException("El tópico 'x' no está permitido"));

        mvc.perform(post("/internal/events").contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value(org.hamcrest.Matchers.containsString("no está permitido")));
    }

    @Test
    void siKafkaNoRespondeEs502() throws Exception {
        when(service.publish(any())).thenThrow(new KafkaOperationException("Kafka no respondió a tiempo",
                new RuntimeException()));

        mvc.perform(post("/internal/events").contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isBadGateway());
    }
}
