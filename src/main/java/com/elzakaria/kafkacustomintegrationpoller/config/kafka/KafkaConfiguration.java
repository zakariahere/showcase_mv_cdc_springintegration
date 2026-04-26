package com.elzakaria.kafkacustomintegrationpoller.config.kafka;

import com.elzakaria.kafkacustomintegrationpoller.model.OrderNotif;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConfiguration {

    @Bean
    public Consumer<String, OrderNotif> kafkaConsumer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "flow-group-id");
        // Crucial : on désactive l'auto-commit car on gère l'offset manuellement dans le flow
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");

        // Préparation du Deserializer avec les Trusted Packages
        JsonDeserializer<OrderNotif> valueDeserializer = new JsonDeserializer<>(OrderNotif.class);
        valueDeserializer.addTrustedPackages("*"); // On fait confiance à tout le monde pour le test
        valueDeserializer.setUseTypeHeaders(false); // Optionnel : force le type OrderNotif même si les headers diffèrent

        // Création du Consumer
        return new DefaultKafkaConsumerFactory<>(
                props,
                new StringDeserializer(),
                valueDeserializer
        ).createConsumer();
    }
}
