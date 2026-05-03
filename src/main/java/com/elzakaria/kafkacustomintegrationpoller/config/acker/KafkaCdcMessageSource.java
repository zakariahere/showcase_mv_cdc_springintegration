package com.elzakaria.kafkacustomintegrationpoller.config.acker;

import com.elzakaria.kafkacustomintegrationpoller.model.OrderIntegrationPayload;
import com.elzakaria.kafkacustomintegrationpoller.model.OrderNotif;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.jspecify.annotations.Nullable;
import org.springframework.context.annotation.Profile;
import org.springframework.integration.endpoint.AbstractMessageSource;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Component
@Profile("acker")
@Slf4j
public class KafkaCdcMessageSource extends AbstractMessageSource<OrderNotif> {

    private final Acker acker;
    private long lastSeekOffset = -1;
    private int seekRetryCount = 0;

    public KafkaCdcMessageSource(Acker acker) {
        this.acker = acker;
    }

    @Override
    public String getComponentType() {
        return "cdc-orders-message-source-acker";
    }

    @Override
    protected @Nullable Object doReceive() {
        // All consumer access goes through the Acker thread
        ConsumerRecords<String, OrderNotif> records = acker.poll(Duration.ofMillis(1000));

        if (records.isEmpty()) {
            return null;
        }

        List<ConsumerRecord<String, OrderNotif>> allRecords = new ArrayList<>();
        records.forEach(allRecords::add);

        int processLimit = allRecords.size();
        ConsumerRecord<String, OrderNotif> last = allRecords.get(processLimit - 1);
        TopicPartition tp = new TopicPartition(last.topic(), last.partition());

        if ("0".equals(last.value().getOp_val())) {

            ConsumerRecords<String, OrderNotif> nextCheck = acker.poll(Duration.ofMillis(500));

            if (!nextCheck.isEmpty()) {
                nextCheck.forEach(allRecords::add);
                processLimit = allRecords.size();
                seekRetryCount = 0;
            } else {
                if (lastSeekOffset == last.offset()) {
                    seekRetryCount++;
                } else {
                    lastSeekOffset = last.offset();
                    seekRetryCount = 0;
                }

                if (seekRetryCount >= 3) {
                    log.warn("Blocage détecté sur l'offset {}. Traité comme DELETE simple.", last.offset());
                    seekRetryCount = 0;
                } else {
                    log.info("Fin de batch sur op_val=0 à l'offset {}. Seek arrière (tentative {}/3).", last.offset(), seekRetryCount + 1);
                    acker.seek(tp, last.offset());
                    processLimit--;

                    if (processLimit == 0) return null;
                }
            }
        } else {
            lastSeekOffset = -1;
            seekRetryCount = 0;
        }

        var consolidated = new LinkedHashMap<Integer, OrderIntegrationPayload>();

        for (int i = 0; i < processLimit; i++) {
            var record = allRecords.get(i);
            var notif = record.value();

            consolidated.computeIfAbsent(notif.getId(), OrderIntegrationPayload::new)
                    .addNotif(notif);
        }

        // Fire-and-forget commit via Acker queue — commitSync runs on acker thread
        var lastProcessedRecord = allRecords.get(processLimit - 1);
        long offsetToCommit = lastProcessedRecord.offset() + 1;

        Acknowledgment ack = () -> acker.enqueueCommit(Map.of(
                new TopicPartition(lastProcessedRecord.topic(), lastProcessedRecord.partition()),
                new OffsetAndMetadata(offsetToCommit)
        ));

        return MessageBuilder.withPayload(new ArrayList<>(consolidated.values()))
                .setHeader(KafkaHeaders.ACKNOWLEDGMENT, ack)
                .build();
    }

}
