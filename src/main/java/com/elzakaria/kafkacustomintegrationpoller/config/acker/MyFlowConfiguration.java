package com.elzakaria.kafkacustomintegrationpoller.config.acker;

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
@Profile("acker")
@Slf4j
public class MyFlowConfiguration {

    @Bean
    public IntegrationFlow ackerFlow(KafkaCdcMessageSource kafkaSource) {
        return IntegrationFlow.from(kafkaSource)
                .log(Level.INFO)
                .handle(message -> {
                    var orders = (List<OrderIntegrationPayload>) message.getPayload();
                    orders.forEach(ip -> log.info(ip.toString()));

                    // L'acknowledge ici envoie juste l'offset sur une queue,
                    // le commitSync réel est fait par le thread Acker
                    var acknowledgment = (Acknowledgment) message.getHeaders().get(KafkaHeaders.ACKNOWLEDGMENT);
                    acknowledgment.acknowledge();
                })
                .get();
    }
}
