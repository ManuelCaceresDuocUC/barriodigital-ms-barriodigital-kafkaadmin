package cl.barriodigital.kafkaadmin.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;

class PublishingPropertiesTest {

    @Test
    void permiteSoloLosTopicosConfigurados() {
        PublishingProperties properties = new PublishingProperties(List.of("requests.events"), null);

        assertThat(properties.allows("requests.events")).isTrue();
        assertThat(properties.allows("audit.timeline")).isFalse();
    }

    @Test
    void sinConfiguracionNoPermiteNingunTopicoYUsaCincoSegundos() {
        PublishingProperties properties = new PublishingProperties(null, null);

        assertThat(properties.topics()).isEmpty();
        assertThat(properties.sendTimeout()).isEqualTo(Duration.ofSeconds(5));
    }

    @Test
    void rechazaUnPlazoQueNoEsPositivo() {
        assertThatThrownBy(() -> new PublishingProperties(List.of(), Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
