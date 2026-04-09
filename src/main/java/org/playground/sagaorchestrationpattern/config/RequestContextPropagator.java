package org.playground.sagaorchestrationpattern.config;

import io.github.resilience4j.core.ContextPropagator;
import lombok.extern.slf4j.Slf4j;

import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Supplier;

@Slf4j
public class RequestContextPropagator implements ContextPropagator<RequestsContextPayload> {
    @Override
    public Supplier<Optional<RequestsContextPayload>> retrieve() {
        log.info("Getting request track-Id from thread: {}", Thread.currentThread().getName());
        return () -> Optional.ofNullable(RequestContext.getRequestContextId());
    }

    @Override
    public Consumer<Optional<RequestsContextPayload>> copy() {
        return context -> {
            log.info("Copy request track-Id {} on thread: {}", context.get(), Thread.currentThread().getName());
            context.ifPresent(requestsContextPayload -> RequestContext.initRequestContext(requestsContextPayload.id(),
                    requestsContextPayload.start())
            );
        };
    }

    @Override
    public Consumer<Optional<RequestsContextPayload>> clear() {
        return context -> {
            log.info("Clearing request track-Id on thread: {}", Thread.currentThread().getName());
            context.ifPresent(s -> RequestContext.clear());
        };
    }
}
