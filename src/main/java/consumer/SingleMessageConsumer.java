package consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import model.Message;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

@Slf4j
public class SingleMessageConsumer implements Runnable {
    private final KafkaConsumer<String, String> consumer;
    private final ObjectMapper mapper = new ObjectMapper();
    private final String topic;
    private volatile boolean running = true;

    public SingleMessageConsumer(String groupId, String topic) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9094,localhost:9095,localhost:9096");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "1000");

        this.consumer = new KafkaConsumer<>(props);
        this.topic = topic;
    }

    @Override
    public void run() {
        consumer.subscribe(Collections.singletonList(topic));

        while (running) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
            for (var record : records) {
                try {
                    Message message = mapper.readValue(record.value(), Message.class);
                    log.info("SingleMessageConsumer получил сообщение {}", message);
                } catch (WakeupException e) {
                    log.info("SingleMessageConsumer получил сигнал wakeup, завершаем работу...");
                } catch (Exception e) {
                    log.error("Ошибка десериализации в SingleMessageConsumer", e);
                }
            }
        }

        try {
            consumer.close(Duration.ofSeconds(5));
        } catch (Exception e) {
            log.warn("Ошибка закрытия SingleMessageConsumer", e);
        }
    }

    public void close() {
        running = false;
        if (consumer != null) {
            try {
                consumer.wakeup();
            } catch (Exception e) {
                log.error("Ошибка при вызове wakeup");
            }
        }
    }
}
