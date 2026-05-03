package com.elzakaria.kafkacustomintegrationpoller.config.run;


import com.elzakaria.kafkacustomintegrationpoller.model.OrderNotif;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.jspecify.annotations.NonNull;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class RunConfig {

    @Bean
    public KafkaTemplate<String, OrderNotif> kafkaTemplate() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        configProps.put(ProducerConfig.ACKS_CONFIG, "all");
        // On peut aussi ajouter des réglages de sécurité pour le producteur
        configProps.put(ProducerConfig.RETRIES_CONFIG, 3);

        // 1. On crée le sérialiseur manuellement pour plus de contrôle
        JsonSerializer<OrderNotif> valueSerializer = new JsonSerializer<>();
        // On désactive l'envoi des headers de type si on veut être indépendant du package côté Consumer
        // valueSerializer.setAddTypeInfo(false);

        // 2. On passe les instances (StringSerializer et notre valueSerializer) à la factory
        DefaultKafkaProducerFactory<String, OrderNotif> factory = new DefaultKafkaProducerFactory<>(
                configProps,
                new StringSerializer(),
                valueSerializer
        );

        return new KafkaTemplate<>(factory);
    }

    @Bean
    public CommandLineRunner runShowcase(KafkaTemplate<String, OrderNotif> kafkaTemplate) {
        return args -> {
            showcasePairComplete(kafkaTemplate);
            //showcaseDeleteOnly(kafkaTemplate);
            //showcaseInsertOnly(kafkaTemplate);
        };
    }

    private void showcasePairComplete(@NonNull KafkaTemplate<String, OrderNotif> kafkaTemplate) {

        var orderNotif = new OrderNotif();
        orderNotif.setId(13);
        orderNotif.setOp_val("0");
        orderNotif.setName("before");

        var orderNotif2 = new OrderNotif();
        orderNotif2.setId(13);
        orderNotif2.setOp_val("1");
        orderNotif2.setName("after");

        var orderNotif3 = new OrderNotif();
        orderNotif3.setId(14);
        orderNotif3.setOp_val("0");
        orderNotif3.setName("before");


        var orderNotif4 = new OrderNotif();
        orderNotif4.setId(14);
        orderNotif4.setOp_val("1");
        orderNotif4.setName("after");

        kafkaTemplate.send("myflowtopic", String.valueOf(orderNotif.getId()), orderNotif);
        kafkaTemplate.send("myflowtopic", String.valueOf(orderNotif2.getId()), orderNotif2);
        kafkaTemplate.send("myflowtopic", String.valueOf(orderNotif3.getId()), orderNotif3);
        kafkaTemplate.send("myflowtopic", String.valueOf(orderNotif4.getId()), orderNotif4);
    }

    private void showcaseDeleteOnly(@NonNull KafkaTemplate<String, OrderNotif> kafkaTemplate) {
        var orderNotif = new OrderNotif();
        orderNotif.setId(13);
        orderNotif.setOp_val("0");
        orderNotif.setName("before");

        kafkaTemplate.send("myflowtopic", "123", orderNotif);
    }

    private void showcaseInsertOnly(@NonNull KafkaTemplate<String, OrderNotif> kafkaTemplate) {
        var orderNotif = new OrderNotif();
        orderNotif.setId(13);
        orderNotif.setOp_val("1");
        orderNotif.setName("after");

        kafkaTemplate.send("myflowtopic", "123", orderNotif);
    }
}
