package org.playground.sagaorchestrationpattern.config;

import ch.qos.logback.classic.util.ContextInitializer;
import io.micrometer.context.ContextRegistry;
import io.micrometer.context.ContextSnapshotFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.TaskDecorator;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import java.util.concurrent.Executor;

@Configuration
public class AppConfig implements WebMvcConfigurer {
    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(new HttpHandlerConfig());
    }

    @Bean
    public TaskDecorator tracingDecorator() {
        ContextSnapshotFactory factory = ContextSnapshotFactory.builder()
                .contextRegistry(ContextRegistry.getInstance())
                .build();
        return runnable -> factory.captureAll().wrap(runnable);
    }

    @Bean
    public Executor threadPoolTaskExecutor(final TaskDecorator taskDecorator) {
        ThreadPoolTaskExecutor threadPoolTaskExecutor = new ThreadPoolTaskExecutor();
        threadPoolTaskExecutor.setMaxPoolSize(20);
        threadPoolTaskExecutor.setCorePoolSize(10);
        threadPoolTaskExecutor.setKeepAliveSeconds(60);
        threadPoolTaskExecutor.setThreadNamePrefix("threadPoolTaskExecutor-");
        threadPoolTaskExecutor.setTaskDecorator(taskDecorator);
        threadPoolTaskExecutor.initialize();

        return threadPoolTaskExecutor;
    }
}
