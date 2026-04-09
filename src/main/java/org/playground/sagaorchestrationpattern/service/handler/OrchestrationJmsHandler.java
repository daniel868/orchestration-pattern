package org.playground.sagaorchestrationpattern.service.handler;

import jakarta.jms.JMSException;
import jakarta.jms.TextMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jms.annotation.JmsListener;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.stereotype.Service;

@ConditionalOnProperty(value = "spring.jms.enabled", havingValue = "true")
@Slf4j
@Service
@RequiredArgsConstructor
public class OrchestrationJmsHandler {
    private final JmsTemplate jmsTemplate;

    @JmsListener(destination = "test.tracing.saga.queue", containerFactory = "jmsListenerFactory")
    public void onMessageReceived(final TextMessage message) throws JMSException {
        log.info("Received message {}", message.getText());
        jmsTemplate.convertAndSend("prepay.payment", "response");
    }
}
