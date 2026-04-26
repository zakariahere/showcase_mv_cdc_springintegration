package com.elzakaria.kafkacustomintegrationpoller.config;


import com.elzakaria.kafkacustomintegrationpoller.config.integration.KafkaCdcMessageSource;
import com.elzakaria.kafkacustomintegrationpoller.model.OrderIntegrationPayload;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.dsl.IntegrationFlow;
import org.springframework.integration.handler.LoggingHandler.Level;

import java.util.List;

@Configuration
@Slf4j
public class MyFlowConfiguration {
    @Bean
    public IntegrationFlow myFlow(KafkaCdcMessageSource kakaMessageSource) {
        return IntegrationFlow.from(kakaMessageSource)
                .log(Level.INFO)
                .handle(message -> {
                    // IN order
                    var orders = (List<OrderIntegrationPayload>) message.getPayload();
                    orders.forEach(ip -> log.info(ip.toString()));
                })
                .get();
    }
}
