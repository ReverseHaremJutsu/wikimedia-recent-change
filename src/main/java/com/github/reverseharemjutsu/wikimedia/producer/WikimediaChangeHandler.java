package com.github.reverseharemjutsu.wikimedia.producer;

import com.launchdarkly.eventsource.MessageEvent;
import com.launchdarkly.eventsource.background.BackgroundEventHandler;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class WikimediaChangeHandler implements BackgroundEventHandler {

    // logger instance
    private static final Logger log = LoggerFactory.getLogger(WikimediaChangeHandler.class.getSimpleName());

    // Producer<String, String>
    KafkaProducer<String,String> kafkaProducer;

    // Kafka topic
    String topic;

    // constructor
    public WikimediaChangeHandler(KafkaProducer<String,String> kafkaProducer, String topic) {
        this.kafkaProducer = kafkaProducer;
        this.topic = topic;
    }

    // when stream is opened
    @Override
    public void onOpen() {
        // nothing here
    }

    // when stream is closed
    @Override
    public void onClosed() {
        kafkaProducer.close();
    }

    // when stream receives a message coming from the HTTP stream
    @Override
    public void onMessage(String s, MessageEvent messageEvent) {
        log.info(messageEvent.getData());

        // asynchronous
        kafkaProducer.send(new ProducerRecord<>(topic, messageEvent.getData()));

        // asynchronous
        // publish with no key in record
        kafkaProducer.send(new ProducerRecord<>(topic, messageEvent.getData()), (metadata, exception) -> {
            if (exception != null) {
                log.error("Failed to send message", exception);
            } else {
                log.debug("Message sent to topic {}, partition {}", metadata.topic(), metadata.partition());
            }
        });

    }

    @Override
    public void onComment(String s) {
        // nothing here
    }

    @Override
    public void onError(Throwable throwable) {
        log.error("Error in reading stream", throwable);
    }
}
