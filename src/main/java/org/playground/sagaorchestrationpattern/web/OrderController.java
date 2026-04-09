package org.playground.sagaorchestrationpattern.web;

import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.playground.sagaorchestrationpattern.config.RequestContext;
import org.playground.sagaorchestrationpattern.service.orchestration.OrchestrationService;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Function;
import java.util.stream.Collectors;

@RestController
@AllArgsConstructor
@Slf4j
public class OrderController {

    private final OrchestrationService orchestrationService;
    private final Executor threadPoolTaskExecutor;
    private final KafkaTemplate<String,String>kafkaTemplate;

    @GetMapping("/order")
    public Map<String, String> handleNewOrder() throws ExecutionException, InterruptedException {
        final LinkedBlockingQueue<CompletableFuture<String>> linkedBlockingQueue = new LinkedBlockingQueue<>();
        for (int i = 0; i < 10; i++) {
            CompletableFuture<String> rs = orchestrationService.handleNewOrder()
                    .exceptionallyAsync(throwable -> {
                        log.error("Error while getting: {}", throwable.getMessage() + "on thread: " + Thread.currentThread().getName());
                        return "error_response";
                    });
            linkedBlockingQueue.add(rs);
        }
        List<String> rs = new ArrayList<>();
        while (!linkedBlockingQueue.isEmpty()) {
            CompletableFuture<?> peek = linkedBlockingQueue.peek();
            if (peek.isDone()) {
                String value = linkedBlockingQueue.poll().get();
                rs.add(value);
            }
        }
        return Map.of("rs", String.join(",", rs));
    }

    @GetMapping(value = "/orderV2")
    public Map<String, String> handleOrdersV2() throws Exception {
        final List<String> rs = new ArrayList<>();
        final List<CompletableFuture<String>> jobs = new ArrayList<>();
        CompletableFuture<String> stringCompletableFuture = orchestrationService.handleNewOrderV2();
        stringCompletableFuture.whenComplete((result, error) -> {
            if (error != null) {
                log.error("Error while finishing the response", error);
            }
        });
        jobs.add(stringCompletableFuture);
        CompletableFuture.allOf(jobs.toArray(new CompletableFuture[]{})).join();
        return Map.of("rs", String.join(",", rs));
    }

    @GetMapping(value = "/orderV3")
    public Map<String, String> handleOrdersV3() throws Exception {
        final List<String> rs = new ArrayList<>();
        final List<CompletableFuture<String>> jobs = new ArrayList<>();
        log.info("Start processing....");
        for (int i = 0; i < 10; i++) {
//            final ProducerRecord<String, String> singleRecord = new ProducerRecord<>("payment.feedback",UUID.randomUUID().toString());
            final ProducerRecord<String, String> batchRecord = new ProducerRecord<>("payment.process",UUID.randomUUID().toString());
//            kafkaTemplate.send(singleRecord);
            kafkaTemplate.send(batchRecord);
            final var job = CompletableFuture.supplyAsync(() -> {
                RequestContext.initRequestContext(UUID.randomUUID().toString(), System.currentTimeMillis());
                return UUID.randomUUID().toString();
            }, threadPoolTaskExecutor).thenCompose(result -> {
                log.info("Combining the async for result {} on thread {}", result, Thread.currentThread().getName());
                return orchestrationService.handleNewOrder();
            }).exceptionallyAsync(throwable -> {
                log.error("Error while getting: {}", throwable.getMessage() + "on thread: " + Thread.currentThread().getName());
                return "error_response";
            }).whenComplete((result, exception) -> {
                rs.add(result);
            });
            jobs.add(job);
        }
        CompletableFuture.allOf(jobs.toArray(new CompletableFuture[]{})).join();
        return Map.of("rs", String.join(",", rs));
    }
}
