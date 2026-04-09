package org.playground.sagaorchestrationpattern.config;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.ModelAndView;

import java.util.UUID;

@Slf4j
public class HttpHandlerConfig implements HandlerInterceptor {
    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws Exception {
        log.info("Starting request....");
        String ivUserHeader = request.getHeader("iv-user");
        log.info("iv-user: {}", ivUserHeader);
        RequestContext.initRequestContext(UUID.randomUUID().toString(), System.currentTimeMillis());
        return true;
    }

    @Override
    public void postHandle(HttpServletRequest request, HttpServletResponse response, Object handler, ModelAndView modelAndView) throws Exception {
        log.info("Finishing request with duration....{}", System.currentTimeMillis() - RequestContext.getRequestContextId().start());
        RequestContext.clear();
    }
}
