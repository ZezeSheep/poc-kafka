package br.com.zezesheep.poc_kafka_consumer.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class MyConsumer {

    private static final Logger log = LoggerFactory.getLogger(MyConsumer.class);

    @KafkaListener(topics = "my-topic", groupId = "spring-consumer-group")
    public void consumir(String message) {
        log.info("Message received: {}", message);
    }
    
}
