package br.com.zezesheep.poc_kafka_consumer.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

@Component
public class MyConsumer {

    private static final Logger log = LoggerFactory.getLogger(MyConsumer.class);

    private final Counter mensagensConsumidasCounter;

    public MyConsumer(MeterRegistry registry) {
        // Cria um contador chamado "kafka_mensagens_processadas_total"
        this.mensagensConsumidasCounter = Counter.builder("kafka.processed.messages")
                .description("Total de mensagens consumidas e processadas pelo listener")
                .tag("topic", "my-topic")
                .register(registry);
    }

    @KafkaListener(topics = "my-topic", groupId = "spring-consumer-group")
    public void consumir(String message) {
        log.info("Message received: {}", message);
        mensagensConsumidasCounter.increment();
    }
    
}
