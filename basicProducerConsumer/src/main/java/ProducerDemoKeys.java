import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class ProducerDemoKeys {
    private static final Logger log = LoggerFactory.getLogger(ProducerDemoKeys.class);

    public static void main(String[] args) {
        log.info("Hello World");

        //create Producer Properties
        Properties properties = new Properties();
        properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        //create Producer
        KafkaProducer<String, String> producer = new KafkaProducer<>(properties);

        for (int i = 0; i < 10; i++) {
            String topic = "demo_java";
            String value = "hello world " + i;
            String key = "id_" + i;

            //create Producer Record
            ProducerRecord<String, String> producerRecord = new ProducerRecord<>(topic, key, value);

            //send data - asynchronous operation
            producer.send(producerRecord, (recordMetadata, e) -> {
                if (e == null) {
                    log.info("Received new metadata \n" +
                            "topic: " + recordMetadata.topic() +
                            "\n Key: " + producerRecord.key() +
                            "\n Partition " + recordMetadata.partition() +
                            "\n Offset " + recordMetadata.offset() +
                            "\n Timestamp " + recordMetadata.timestamp());
                } else {
                    log.error("error while producing ", e);
                }
            });
        }

        //flush data - sync
        producer.flush();
        producer.close();
    }
}