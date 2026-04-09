package org.playground.sagaorchestrationpattern.service.orchestration;

import io.github.resilience4j.bulkhead.annotation.Bulkhead;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.timelimiter.annotation.TimeLimiter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.playground.sagaorchestrationpattern.config.RequestContext;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

@Service
@Slf4j
public class OrchestrationService {

    @Bulkhead(name = "orderService", type = Bulkhead.Type.THREADPOOL)
    @TimeLimiter(name = "orderService")
    public CompletableFuture<String> handleNewOrder() {
        log.info("Running on thread: {}", Thread.currentThread().getName());
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        return CompletableFuture.completedFuture("test-with-id" + RequestContext.getRequestContextId().id());
    }


    @Bulkhead(name = "handleNewOrderV2")
    @CircuitBreaker(name = "handleNewOrderV2")
    public CompletableFuture<String> handleNewOrderV2() {
        log.info("Executing on thread: {}", Thread.currentThread().getName());
        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            log.error("Error on thread: {}", Thread.currentThread().getName());
            throw new RuntimeException(e);
        }
        return CompletableFuture.completedFuture("test-v2-with-id" + RequestContext.getRequestContextId().id());
    }

    public String handleNewOrderException(Object o, Exception bulkheadFullException) {
        return "test";
    }
}
