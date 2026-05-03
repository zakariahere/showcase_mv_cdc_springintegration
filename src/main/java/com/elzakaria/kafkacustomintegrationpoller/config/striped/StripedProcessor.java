package com.elzakaria.kafkacustomintegrationpoller.config.striped;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

@Component
@Profile("striped")
@Slf4j
public class StripedProcessor implements DisposableBean {

    static final int WORKER_COUNT = 3;

    private final ExecutorService[] workers = new ExecutorService[WORKER_COUNT];
    private volatile CountDownLatch batchLatch;

    public StripedProcessor() {
        for (int i = 0; i < WORKER_COUNT; i++) {
            final int stripe = i;
            workers[i] = Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "partition-worker-" + stripe);
                t.setDaemon(true);
                return t;
            });
        }
    }

    public void startBatch(int partitionCount) {
        this.batchLatch = new CountDownLatch(partitionCount);
    }

    public void execute(int stripe, Runnable task) {
        workers[stripe].submit(() -> {
            try {
                task.run();
            } finally {
                batchLatch.countDown();
            }
        });
    }

    public boolean await(long timeout, TimeUnit unit) throws InterruptedException {
        return batchLatch.await(timeout, unit);
    }

    @Override
    public void destroy() {
        for (int i = 0; i < WORKER_COUNT; i++) {
            workers[i].shutdownNow();
        }
    }
}
