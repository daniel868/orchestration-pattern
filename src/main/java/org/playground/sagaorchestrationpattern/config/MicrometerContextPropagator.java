package org.playground.sagaorchestrationpattern.config;

import brave.ScopedSpan;
import brave.Span;
import brave.Tracer;
import brave.Tracing;
import brave.propagation.TraceContext;
import io.github.resilience4j.core.ContextPropagator;

import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Supplier;

public class MicrometerContextPropagator implements ContextPropagator<TraceContext> {
    ThreadLocal<ScopedSpan> scopedSpanThreadLocal = new ThreadLocal<>();

    @Override
    public Supplier<Optional<TraceContext>> retrieve() {
        return this::getCurrentContext;
    }

    @Override
    public Consumer<Optional<TraceContext>> copy() {
        return c->{
            if (c.isEmpty()) {
                return;
            }
            TraceContext traceContext = c.get();
            ScopedSpan resilience4jSpan = getTracer()
                    .map(t -> t.startScopedSpanWithParent("Resilience", traceContext))
                    .orElse(null);
            scopedSpanThreadLocal.set(resilience4jSpan);
        };
    }

    @Override
    public Consumer<Optional<TraceContext>> clear() {
        return t -> {
            try {
                ScopedSpan resilience4jSpan = scopedSpanThreadLocal.get();
                if (resilience4jSpan != null) {
                    resilience4jSpan.finish();
                }
            } finally {
                scopedSpanThreadLocal.remove();
            }
        };
    }

    private static Optional<Tracer> getTracer() {
        return Optional.ofNullable(Tracing.current())
                .map(Tracing::tracer);
    }

    private Optional<TraceContext> getCurrentContext() {
        return getTracer()
                .map(Tracer::currentSpan)
                .map(Span::context);
    }
}
