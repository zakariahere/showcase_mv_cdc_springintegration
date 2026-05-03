package com.elzakaria.kafkacustomintegrationpoller.config.striped;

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
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Configuration
@Profile("striped")
@Slf4j
public class MyFlowConfiguration {

    @Bean
    public IntegrationFlow stripedFlow(KafkaCdcMessageSource kafkaSource, StripedProcessor stripedProcessor) {
        return IntegrationFlow.from(kafkaSource)
                .log(Level.INFO)
                .handle(message -> {
                    @SuppressWarnings("unchecked")
                    var orders = (List<OrderIntegrationPayload>) message.getPayload();

                    // Group by partition stripe
                    Map<Integer, List<OrderIntegrationPayload>> byStripe = orders.stream()
                            .collect(Collectors.groupingBy(
                                    o -> o.getPartition() % StripedProcessor.WORKER_COUNT));

                    log.info("Dispatching {} orders across {} stripes", orders.size(), byStripe.size());

                    stripedProcessor.startBatch(byStripe.size());

                    for (var entry : byStripe.entrySet()) {
                        int stripe = entry.getKey();
                        List<OrderIntegrationPayload> stripeOrders = entry.getValue();
                        stripedProcessor.execute(stripe, () -> {
                            stripeOrders.forEach(ip -> log.info(ip.toString()));
                        });
                    }

                    try {
                        boolean finished = stripedProcessor.await(30, TimeUnit.SECONDS);
                        if (finished) {
                            var acknowledgment = (Acknowledgment) message.getHeaders().get(KafkaHeaders.ACKNOWLEDGMENT);
                            acknowledgment.acknowledge();
                        } else {
                            log.error("Batch timed out — not committing offsets. Records will be re-delivered.");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        log.error("Batch interrupted — not committing offsets");
                    }
                })
                .get();
    }
}
