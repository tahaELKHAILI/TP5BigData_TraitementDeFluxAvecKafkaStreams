package ma.enset.restapi.consumer;

import ma.enset.restapi.services.ClickCountService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class ClickCountConsumer {

    private final ClickCountService service;

    public ClickCountConsumer(ClickCountService service) {
        this.service = service;
    }

    @KafkaListener(topics = "click-counts", groupId = "rest-consumer")
    public void consume(ConsumerRecord<String, String> record) {
        service.update(record.key(), record.value());
    }
}
