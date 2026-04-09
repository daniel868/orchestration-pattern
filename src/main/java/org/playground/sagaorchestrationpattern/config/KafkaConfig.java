package org.playground.sagaorchestrationpattern.config;

import io.micrometer.observation.ObservationRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
@ConditionalOnProperty(value = "spring.kafka.enabled", havingValue = "true")
@Slf4j
public class KafkaConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> orchestrationListener(ConsumerFactory<String, String> orchestrationListenerConsumer,
                                                                                         final CommonErrorHandler errorHandler,
                                                                                         final ObservationRegistry observationRegistry) {
        var listener = new ConcurrentKafkaListenerContainerFactory<String, String>();
        listener.setConsumerFactory(orchestrationListenerConsumer);
        listener.setBatchListener(true);
        listener.setCommonErrorHandler(errorHandler);
        listener.getContainerProperties().setObservationEnabled(true);
        return listener;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> singleRecordOrchestrationListener(ConsumerFactory<String, String> orchestrationListenerConsumer,
                                                                                                     final CommonErrorHandler errorHandler,
                                                                                                     final ObservationRegistry observationRegistry) {
        var listener = new ConcurrentKafkaListenerContainerFactory<String, String>();
        listener.setConsumerFactory(orchestrationListenerConsumer);
        listener.setBatchListener(false);
        listener.setCommonErrorHandler(errorHandler);
        ContainerProperties containerProperties = listener.getContainerProperties();
        containerProperties.setObservationEnabled(true);
        containerProperties.setObservationRegistry(observationRegistry);
        return listener;
    }

    @Bean
    public ConsumerFactory<String, String> orchestrationListenerConsumer(final KafkaProperties kafkaProperties) {
        final var consumerProperties = kafkaProperties.buildConsumerProperties();
        return new DefaultKafkaConsumerFactory<>(consumerProperties);
    }

    @Bean
    public ProducerFactory<String, String> producerFactory(final KafkaProperties kafkaProperties) {
        final var producerProperties = kafkaProperties.buildProducerProperties();
        return new DefaultKafkaProducerFactory<>(producerProperties);
    }

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate(final ProducerFactory<String, String> producerFactory,
                                                       final ObservationRegistry observationRegistry) {
        final KafkaTemplate<String, String> kafkaTemplate = new KafkaTemplate<>(producerFactory);
        kafkaTemplate.setObservationEnabled(true);
        kafkaTemplate.setObservationRegistry(observationRegistry);
        return kafkaTemplate;
    }

    @Bean
    public CommonErrorHandler commonErrorHandler(){
        BackOff backOff = new FixedBackOff(3000L, 3);
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(backOff);
        errorHandler.setRetryListeners(((record, ex, deliveryAttempt) -> {
            log.info("Retrying record {} on delivery attempt {}", record.value(), deliveryAttempt);
        }));
        return errorHandler;
    }
}
