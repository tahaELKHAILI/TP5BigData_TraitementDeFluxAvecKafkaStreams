package ma.enset.webapp.services;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class clickProducer {
    private final KafkaTemplate<String, String> kafkaTemplate;

    public clickProducer(KafkaTemplate<String,String> kafkaTemplate){
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendClick(String userID){
        kafkaTemplate.send("clicks", userID, "click");
    }
}
