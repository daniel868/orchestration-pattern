package org.playground.sagaorchestrationpattern.config;

import io.micrometer.observation.ObservationRegistry;
import jakarta.jms.ConnectionFactory;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jms.config.DefaultJmsListenerContainerFactory;
import org.springframework.jms.connection.CachingConnectionFactory;
import org.springframework.jms.core.JmsTemplate;

@Configuration
@ConditionalOnProperty(value = "spring.jms.enabled", havingValue = "true")
public class JmsConfig {

    @Bean(name = "cachingConnectionFactory")
    public ConnectionFactory cachingConnectionFactory(final ConnectionFactory connectionFactory) {
        CachingConnectionFactory cachingConnectionFactory = new CachingConnectionFactory();
        cachingConnectionFactory.setTargetConnectionFactory(connectionFactory);
        cachingConnectionFactory.setSessionCacheSize(2);
        return cachingConnectionFactory;
    }

    @Bean(name = "connectionFactory")
    public ConnectionFactory connectionFactory() {
        final ActiveMQConnectionFactory connectionFactory = new ActiveMQConnectionFactory();
        connectionFactory.setBrokerURL("tcp://localhost:61616");
        connectionFactory.setUserName("admin");
        connectionFactory.setPassword("admin");
        return connectionFactory;
    }

    @Bean(name = "jmsListenerFactory")
    public DefaultJmsListenerContainerFactory jmsListenerFactory(final ConnectionFactory cachingConnectionFactory,
                                                                          final ObservationRegistry observationRegistry) {
        DefaultJmsListenerContainerFactory listenerContainerFactory = new DefaultJmsListenerContainerFactory();
        listenerContainerFactory.setConnectionFactory(cachingConnectionFactory);
        listenerContainerFactory.setObservationRegistry(observationRegistry);
        return listenerContainerFactory;
    }

    @Bean
    public JmsTemplate jmsTemplate(final ConnectionFactory cachingConnectionFactory,
                                   final ObservationRegistry observationRegistry){
        JmsTemplate jmsTemplate = new JmsTemplate(cachingConnectionFactory);
        jmsTemplate.setObservationRegistry(observationRegistry);
        return jmsTemplate;
    }
}
