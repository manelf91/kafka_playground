import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class ConsumerDemoTestOffset {
    private static final Logger log = LoggerFactory.getLogger(ConsumerDemoTestOffset.class);

    public static void main(String[] args) {
        log.info("Hello World");

        //create Consumer Properties
        Properties properties = new Properties();
        properties.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        properties.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "my-third-app");
        properties.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties);

        //get reference to the current thread
        final Thread mainThread = Thread.currentThread();

        //add shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread() {
            public void run() {
                log.info("Detected a shutdown");
                consumer.wakeup();

                //join main thread to allow execution of the code in the main thread
                try {
                    mainThread.join();
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }
            }
        });

        try {
            //subscribe
            consumer.subscribe(Collections.singleton("demo_java_4"));

            //poll for new data
            ConsumerRecords<String, String> records;
            while(true) {
                records = consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {
                    log.info("key: " + record.key() + ", value: " + record.value());
                    log.info("Partition: " + record.partition() + ", Offset: " + record.offset());
                }
                if (!records.isEmpty()) {
                    break;
                }
            }

            Thread.sleep(2000);

            log.info("JUST WOKE UP!");

            //poll for new data
            records = consumer.poll(Duration.ofMillis(1000));
            for (ConsumerRecord<String, String> record : records) {
                log.info("key: " + record.key() + ", value: " + record.value());
                log.info("Partition: " + record.partition() + ", Offset: " + record.offset());
            }

        } catch (WakeupException we) {
            log.info("wakeup exception!");
            //we ignore. expected
        } catch (Exception e) {
            log.error("unexpected exception");
        } finally {
            log.info("consumer is going to gracefully close");
            consumer.close();
            log.info("consumer is now gracefully closed");
        }
    }
}