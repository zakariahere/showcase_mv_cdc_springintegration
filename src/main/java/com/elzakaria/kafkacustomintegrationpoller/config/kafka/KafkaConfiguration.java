package com.elzakaria.kafkacustomintegrationpoller.config.kafka;

import com.elzakaria.kafkacustomintegrationpoller.model.OrderNotif;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.Map;

import static org.apache.kafka.clients.consumer.ConsumerConfig.*;

@Configuration
public class KafkaConfiguration {

    @Bean
    public ConsumerFactory<String, OrderNotif> kafkaConsumerConfig() {
        return new DefaultKafkaConsumerFactory<>(Map.of(
                BOOTSTRAP_SERVERS_CONFIG, "localhost:9092",
                GROUP_ID_CONFIG, "flow-group-id",
                KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class
        ));
    }


    @Bean
    public Consumer<String, OrderNotif> kafkaConsumer(ConsumerFactory<String, OrderNotif> kafkaConsumerConfig) {
        return kafkaConsumerConfig.createConsumer();
    }
}
