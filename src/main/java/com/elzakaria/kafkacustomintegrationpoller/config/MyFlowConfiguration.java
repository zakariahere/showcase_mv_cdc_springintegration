package com.elzakaria.kafkacustomintegrationpoller.config;


import com.elzakaria.kafkacustomintegrationpoller.config.integration.KafkaCdcMessageSource;
import com.elzakaria.kafkacustomintegrationpoller.model.OrderIntegrationPayload;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.integration.dsl.IntegrationFlow;
import org.springframework.integration.handler.LoggingHandler.Level;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;

import java.util.List;

@Configuration
@Profile("!acker & !striped")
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

                    // We get the acknowledgement here in order to tell the broker that this offset is now handled.
                    var acknowledgment = (Acknowledgment) message.getHeaders().get(KafkaHeaders.ACKNOWLEDGMENT);
                    acknowledgment.acknowledge();
                })
                .get();
    }
}
