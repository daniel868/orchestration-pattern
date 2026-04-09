package org.playground.sagaorchestrationpattern.service.handler;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.logstash.logback.marker.EmptyLogstashMarker;
import net.logstash.logback.marker.LogstashMarker;
import net.logstash.logback.marker.Markers;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.logging.log4j.MarkerManager;
import org.slf4j.Marker;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

@Service
@Slf4j
@ConditionalOnProperty(value = "spring.kafka.enabled", havingValue = "true")
@RequiredArgsConstructor
public class OrchestrationKafkaHandler {
    private final Tracer tracer;
    private final Propagator propagator;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @KafkaListener(topics = "payment.process", containerFactory = "orchestrationListener")
    public void onBatchMessageReceived(List<ConsumerRecord<String, String>> records) {
        log.info("Received records with size: {}", records.size());
        for (int i = 0; i < records.size(); i++) {
            ConsumerRecord<String, String> record = records.get(i);

            var extractedContext = propagator.extract(record.headers(), (headers, key) -> {
                var header = headers.lastHeader(key);
                return header != null ? new String(header.value()) : null;
             }).start();


            Span kafkaSpan = tracer.nextSpan(extractedContext).name("kafka.process.record");

            try (Tracer.SpanInScope ws = tracer.withSpan(kafkaSpan)) {
                LogstashMarker batchRecordNumber = Markers.append("batch_record_number", i)
                        .and(Markers.append("time_processing",System.currentTimeMillis()));
                log.info(batchRecordNumber, "Processing batch record {}", record.value());
                final ProducerRecord<String, String> producerRecord = new ProducerRecord<>("payment.feedback", UUID.randomUUID().toString());
                kafkaTemplate.send(producerRecord);
            } catch (Exception e) {
                kafkaSpan.error(e);
                throw e;
            } finally {
                kafkaSpan.end();
                extractedContext.end();
            }
//            if (i == 1) {
//                throw new BatchListenerFailedException("Error processing record ", i);
//            }
        }
    }

    @KafkaListener(topics = "payment.feedback", containerFactory = "singleRecordOrchestrationListener")
    @RetryableTopic(
            attempts = "3",
            backoff = @Backoff(delay = 3000)
    )
    public void onMessageReceived(final ConsumerRecord<String, String> record,
                                  @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        log.info("Received record with key {} on topic {}", record.key(), topic);
    }

    @DltHandler
    public void handleFailedRecords(ConsumerRecord<String, String> failedRecord,
                                    @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        log.info("Received failed record {} on topic {}", failedRecord.value(), topic);
    }
}
