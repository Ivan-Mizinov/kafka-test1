package producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import model.Message;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class MessageProducer {
    private final KafkaProducer<String, String> producer;
    private final ObjectMapper mapper = new ObjectMapper();

    public MessageProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9094,localhost:9095,localhost:9096");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");

        this.producer = new KafkaProducer<>(props);
    }

    public void sendMessage(String topic, Message message) {
        try {
            String jsonMessage = mapper.writeValueAsString(message);
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, message.getId(), jsonMessage);

            System.out.println("Отправляем сообщение: " + jsonMessage + " на топик: " + topic);
            producer.send(record, new Callback() {
                @Override
                public void onCompletion(RecordMetadata recordMetadata, Exception e) {
                    if (e == null) {
                        System.out.println("Сообщение успешно отправлено в партицию " + recordMetadata.partition() +
                                " с оффсетом " + recordMetadata.offset());
                    } else {
                        System.err.println("Ошибка отправки сообщения: " + e.getMessage());
                    }
                }
            });
        } catch (Exception e) {
            System.err.println("Ошибка сериализации сообщения: " + e.getMessage());
        }
    }

    public void close() {
        producer.flush();
        producer.close();
    }
}
