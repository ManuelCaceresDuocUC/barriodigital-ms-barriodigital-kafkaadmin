package cl.barriodigital.kafkaadmin.config;

import java.time.Duration;
import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.Assert;

/**
 * Publicación de eventos para los demás microservicios: tópicos permitidos y tiempo máximo de espera por la
 * confirmación de Kafka. Un productor o tópico nuevo se agrega aquí, sin escribir código de publicación.
 */
@ConfigurationProperties(prefix = "barriodigital.kafkaadmin.publishing")
public record PublishingProperties(List<String> topics, Duration sendTimeout) {

    public PublishingProperties {
        topics = topics == null ? List.of() : List.copyOf(topics);
        sendTimeout = sendTimeout == null ? Duration.ofSeconds(5) : sendTimeout;
        Assert.isTrue(!sendTimeout.isNegative() && !sendTimeout.isZero(), "send-timeout debe ser mayor que cero");
    }

    public boolean allows(String topic) {
        return topics.contains(topic);
    }
}
