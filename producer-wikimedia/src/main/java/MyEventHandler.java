import com.launchdarkly.eventsource.background.BackgroundEventHandler;
import com.launchdarkly.eventsource.MessageEvent;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MyEventHandler implements BackgroundEventHandler {

    private final KafkaProducer<String, String> producer;
    private final String topic;
    private final Logger log = LoggerFactory.getLogger(MyEventHandler.class);

    public MyEventHandler(KafkaProducer<String, String> producer, String topic) {
        this.producer = producer;
        this.topic = topic;
    }

    @Override
    public void onOpen() {
        //nothing here
    }

    @Override
    public void onClosed() {
        producer.close();
    }

    @Override
    public void onMessage(String event, MessageEvent messageEvent) {
        //async code
        producer.send(new ProducerRecord<>(topic, messageEvent.getData()));
        log.info("Data received!: " + messageEvent.getData());
    }

    @Override
    public void onComment(String comment) {
        //nothing here
    }

    @Override
    public void onError(Throwable t) {
        log.error("Error in stream reading", t);
    }
}
