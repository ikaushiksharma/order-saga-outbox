package com.portfolio.saga.common.config;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

@Configuration
public class JacksonConfig {

    /**
     * Event serialisation settings, chosen for forward compatibility across independently deployed
     * services.
     */
    @Bean
    @Primary
    @ConditionalOnMissingBean(name = "sagaObjectMapper")
    public ObjectMapper sagaObjectMapper() {
        return new ObjectMapper()
                // Instant/Duration as ISO-8601 strings rather than epoch arrays.
                .registerModule(new JavaTimeModule())
                .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                // Crucial for rolling deploys: a producer running new code may add a field before
                // consumers are updated. Failing on unknown properties would break every consumer
                // the moment a producer is deployed first.
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    }
}
