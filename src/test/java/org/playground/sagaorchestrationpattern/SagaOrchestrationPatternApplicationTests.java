package org.playground.sagaorchestrationpattern;

import org.junit.jupiter.api.Test;
import org.playground.sagaorchestrationpattern.service.orchestration.OrchestrationService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultHandlers.log;
import static org.springframework.test.web.servlet.result.MockMvcResultHandlers.print;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest()
@Import({OrchestrationService.class})
class SagaOrchestrationPatternApplicationTests {

    @Autowired
    private MockMvc mockMvc;

    @Test
    void contextLoads() throws Exception {
        List<CompletableFuture<?>> jobs = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            CompletableFuture<ResultActions> resultActionsCompletableFuture = CompletableFuture.supplyAsync(() -> {
                try {
                    return mockMvc.perform(get("/orderV2"))
                            .andDo(print())
                            .andExpect(status().isOk());
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
            jobs.add(resultActionsCompletableFuture);
        }

        CompletableFuture.allOf(jobs.toArray(new CompletableFuture[0])).join();
    }


    @Test
    void test2() throws Exception {
        mockMvc.perform(get("/orderV3"))
                .andDo(print())
                .andExpect(status().isOk());
    }
}
