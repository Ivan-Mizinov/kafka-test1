package consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import model.Message;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

@Slf4j
public class BatchMessageConsumer implements Runnable {
    private final KafkaConsumer<String, String> consumer;
    private final ObjectMapper mapper = new ObjectMapper();
    private final String topic;
    private volatile boolean running = true;

    public BatchMessageConsumer(String groupId, String topic) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9094,localhost:9095,localhost:9096");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, "1024");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "100");
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "5000");

        this.consumer = new KafkaConsumer<>(props);
        this.topic = topic;
    }

    @Override
    public void run() {
        consumer.subscribe(Collections.singletonList(topic));

        while (running) {
            try {
                List<ConsumerRecord<String, String>> batch = new ArrayList<>();

                while (batch.size() < 10) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(10));
                    if (records.isEmpty()) {
                        continue;
                    }
                    for (ConsumerRecord<String, String> record : records) {
                        batch.add(record);
                        if (batch.size() >= 10) {
                            break;
                        }
                    }
                }

                log.info("BatchMessageConsumer получил пачку из {} сообщений", batch.size());
                List<ConsumerRecord<String, String>> processedRecords = new ArrayList<>();

                for (ConsumerRecord<String, String> record : batch) {
                    try {
                        Message message = mapper.readValue(record.value(), Message.class);
                        log.info("BatchMessageConsumer обработал сообщение: {}", message);
                        processedRecords.add(record);
                    } catch (Exception e) {
                        log.error("Ошибка десериализации в BatchMessageConsumer для сообщения: {}", record.value(), e);
                    }
                }

                if (!processedRecords.isEmpty()) {
                    try {
                        consumer.commitSync();
                        log.info("BatchMessageConsumer закоммитил оффсет для пачки из {} сообщений", processedRecords.size());
                    } catch (Exception e) {
                        log.error("Ошибка коммита оффсета в BatchMessageConsumer", e);
                    }
                }
            } catch (WakeupException e) {
                log.info("BatchMessageConsumer получил сигнал wakeup, завершаем работу...");
            } catch (Exception e) {
                log.error("Ошибка в BatchMessageConsumer", e);
            }
        }

        try {
            consumer.close(Duration.ofSeconds(5));
        } catch (Exception e) {
            log.warn("Ошибка закрытия BatchMessageConsumer", e);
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
