package com.elzakaria.kafkacustomintegrationpoller.config.acker;

import com.elzakaria.kafkacustomintegrationpoller.model.OrderNotif;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.*;

sealed interface AckerOp permits PollOp, SeekOp, CommitOp {
}

record PollOp(Duration timeout, CompletableFuture<ConsumerRecords<String, OrderNotif>> reply) implements AckerOp {
}

record SeekOp(TopicPartition tp, long offset, CompletableFuture<Void> reply) implements AckerOp {
}

record CommitOp(Map<TopicPartition, OffsetAndMetadata> offsets, int retryCount) implements AckerOp {
}

@Component
@Profile("acker")
@Slf4j
public class Acker implements DisposableBean {

    private static final int MAX_COMMIT_RETRIES = 3;
    private static final int QUEUE_CAPACITY = 100;

    private final Consumer<String, OrderNotif> consumer;
    private final BlockingQueue<AckerOp> opQueue = new LinkedBlockingQueue<>(QUEUE_CAPACITY);
    private final ExecutorService executor = Executors.newSingleThreadExecutor(
            r -> new Thread(r, "kafka-acker")
    );

    public Acker(Consumer<String, OrderNotif> consumer) {
        this.consumer = consumer;
        this.executor.submit(this::drainLoop);
    }

    // Called from poller thread — submits poll request and blocks until result
    public ConsumerRecords<String, OrderNotif> poll(Duration timeout) {
        var reply = new CompletableFuture<ConsumerRecords<String, OrderNotif>>();
        try {
            if (!opQueue.offer(new PollOp(timeout, reply), 5, TimeUnit.SECONDS)) {
                log.warn("Acker queue full, poll skipped");
                return ConsumerRecords.empty();
            }
            return reply.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return ConsumerRecords.empty();
        } catch (ExecutionException e) {
            log.error("Poll failed on acker thread", e.getCause());
            return ConsumerRecords.empty();
        }
    }

    // Called from poller thread — submits seek request and blocks until done
    public void seek(TopicPartition tp, long offset) {
        var reply = new CompletableFuture<Void>();
        try {
            if (!opQueue.offer(new SeekOp(tp, offset, reply), 5, TimeUnit.SECONDS)) {
                log.warn("Acker queue full, seek skipped for offset {}", offset);
                return;
            }
            reply.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Seek interrupted for offset {}", offset);
        } catch (ExecutionException e) {
            log.error("Seek failed for offset {}", offset, e.getCause());
        }
    }

    // Called from ack callback — fire-and-forget, retried internally on failure
    public void enqueueCommit(Map<TopicPartition, OffsetAndMetadata> offsets) {
        try {
            if (!opQueue.offer(new CommitOp(offsets, 0), 5, TimeUnit.SECONDS)) {
                log.error("Acker queue full, commit dropped for offsets: {}", offsets);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Commit enqueue interrupted for offsets: {}", offsets);
        }
    }

    private void drainLoop() {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                AckerOp op = opQueue.take();
                switch (op) {
                    case PollOp(Duration t, var reply) -> {
                        try {
                            reply.complete(consumer.poll(t));
                        } catch (Exception e) {
                            reply.completeExceptionally(e);
                        }
                    }
                    case SeekOp(TopicPartition tp, long offset, var reply) -> {
                        try {
                            consumer.seek(tp, offset);
                            reply.complete(null);
                        } catch (Exception e) {
                            reply.completeExceptionally(e);
                        }
                    }
                    case CommitOp(Map<TopicPartition, OffsetAndMetadata> offsets, int retry) -> {
                        try {
                            consumer.commitSync(offsets);
                            log.debug("Acker committed: {}", offsets);
                        } catch (Exception e) {
                            if (retry < MAX_COMMIT_RETRIES) {
                                log.warn("Commit failed (retry {}/{}), re-enqueuing: {}", retry + 1, MAX_COMMIT_RETRIES, offsets, e);
                                opQueue.add(new CommitOp(offsets, retry + 1));
                            } else {
                                log.error("Commit failed after {} retries, dropping offset: {}", MAX_COMMIT_RETRIES, offsets, e);
                            }
                        }
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    @Override
    public void destroy() throws Exception {
        executor.shutdownNow();
        executor.awaitTermination(5, TimeUnit.SECONDS);
    }
}
