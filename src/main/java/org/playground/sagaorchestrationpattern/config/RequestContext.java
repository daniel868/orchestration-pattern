package org.playground.sagaorchestrationpattern.config;

import org.springframework.web.context.request.RequestContextHolder;

public class RequestContext {
    private static final ThreadLocal<RequestsContextPayload> CURRENT_REQUEST_CONTEXT = new ThreadLocal<>();

    public static void initRequestContext(final String id,
                                          final Long start) {
        CURRENT_REQUEST_CONTEXT.set(new RequestsContextPayload(id, start));
    }

    public static RequestsContextPayload getRequestContextId() {
        return CURRENT_REQUEST_CONTEXT.get();
    }

    public static void clear() {
        CURRENT_REQUEST_CONTEXT.remove();
    }
}