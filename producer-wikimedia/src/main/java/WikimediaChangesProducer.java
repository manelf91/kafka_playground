import com.launchdarkly.eventsource.EventSource;
import com.launchdarkly.eventsource.HttpConnectStrategy;
import com.launchdarkly.eventsource.MessageEvent;
import com.launchdarkly.eventsource.StreamException;
import com.launchdarkly.eventsource.background.BackgroundEventHandler;
import com.launchdarkly.eventsource.background.BackgroundEventSource;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import java.net.URI;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

public class WikimediaChangesProducer {
    public static void main(String[] args) throws InterruptedException {
        System.out.println("Wikimedia Changes Producer is running...");

        //create Producer Properties
        Properties properties = new Properties();
        properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        //set high throughput producer config
        properties.setProperty(ProducerConfig.LINGER_MS_CONFIG, "20");
        properties.setProperty(ProducerConfig.BATCH_SIZE_CONFIG, Integer.toString(32*1024));
        properties.setProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");


        //create Producer
        KafkaProducer<String, String> producer = new KafkaProducer<>(properties);

        //create Producer Record
        String topic = "wikimedia.recentchange";
        String url = "https://stream.wikimedia.org/v2/stream/mediawiki.recentchange";

        // Create the HttpConnectStrategy with custom settings
        HttpConnectStrategy connectStrategy = HttpConnectStrategy.http(URI.create(url))
                .connectTimeout(10, TimeUnit.SECONDS)
                .readTimeout(10, TimeUnit.SECONDS)
                .header("Accept", "text/event-stream")
                .header("User-Agent", "WikimediaKafkaProducer/1.0 (https://github.com/yourusername/kafka-producer-wikimedia; your.email@example.com) okhttp-eventsource/4.1.1");


        // Create the EventSource.Builder with the connect strategy
        EventSource.Builder eventSourceBuilder = new EventSource.Builder(connectStrategy);
        BackgroundEventHandler eventHandler = new MyEventHandler(producer, topic);
        try (BackgroundEventSource eventSource = new BackgroundEventSource.Builder(eventHandler, eventSourceBuilder).build()) {

            eventSource.start();

            TimeUnit.MINUTES.sleep(10);
        }
    }
}
