import consumer.BatchMessageConsumer;
import consumer.SingleMessageConsumer;
import model.Message;
import producer.MessageProducer;

import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class Application {
    private static final String TOPIC_NAME = "my-topic";
    private static final String SINGLE_CONSUMER_GROUP = "single-consumer-group";
    private static final String BATCH_CONSUMER_GROUP = "batch-consumer-group";

    public static void main(String[] args) {
        MessageProducer producer = new MessageProducer();
        SingleMessageConsumer singleConsumer = new SingleMessageConsumer(SINGLE_CONSUMER_GROUP, TOPIC_NAME);
        BatchMessageConsumer batchConsumer = new BatchMessageConsumer(BATCH_CONSUMER_GROUP, TOPIC_NAME);

        Thread singleConsumerThread = new Thread(singleConsumer);
        Thread batchConsumerThread = new Thread(batchConsumer);
        singleConsumerThread.start();
        batchConsumerThread.start();

        ScheduledExecutorService executor = Executors.newScheduledThreadPool(1);
        executor.scheduleAtFixedRate(() -> {
            Message message = new Message(
                    UUID.randomUUID().toString(),
                    "Тестовое сообщение " + System.currentTimeMillis(),
                    System.currentTimeMillis()
            );
            producer.sendMessage(TOPIC_NAME, message);
        }, 0, 1, TimeUnit.SECONDS);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            executor.shutdown();
            try {
                executor.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            producer.close();
            singleConsumer.close();
            batchConsumer.close();
        }));
    }
}
