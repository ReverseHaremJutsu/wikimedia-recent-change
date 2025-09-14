package com.github.reverseharemjutsu.wikimedia.producer;

import com.launchdarkly.eventsource.ConnectStrategy;
import com.launchdarkly.eventsource.EventSource;
import com.launchdarkly.eventsource.background.BackgroundEventHandler;
import com.launchdarkly.eventsource.background.BackgroundEventSource;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import okhttp3.Headers;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

// default producer partitioner when key != null, is the murmur algo hashing algo which is dependent on the numOfPartitions
// so careful when increasing partitions as it affects the hash result

// two configs to look into max.block.ms & buffer.memory

public class WikimediaChangeProducer {

    // logger instance
    private static final Logger log = LoggerFactory.getLogger(WikimediaChangeProducer.class.getSimpleName());

    private static KafkaProducer<String, String> createKafkaProducer() throws IOException {

        Properties properties = new Properties();
        try (InputStream input = WikimediaChangeProducer.class
                .getClassLoader()
                .getResourceAsStream("producer/producer.properties")) {
            if (input == null) throw new RuntimeException("Cannot find producer.properties");
            properties.load(input);
        }

        return new KafkaProducer<>(properties);
    }

    private static EventSource.Builder createWikimediaEventSourceBuilder(String url) {
        URI uri = URI.create(url);

        // set custom headers
        Headers headers = new Headers.Builder()
                .add("User-Agent", "WikimediaRecentChanges/1.0 (example@example.com)")
                .build();

        // EventSourceBuilder with headers
        // note: EventSource.Builder constructor changed from the old one
        return new EventSource.Builder(
                ConnectStrategy.http(uri)
                        .headers(headers)
                        .connectTimeout(10, TimeUnit.SECONDS)
        );
    }

    public static void main(String[] args) throws InterruptedException, IOException {

        String topic = "wikimedia-recentchange";
        String url = "https://stream.wikimedia.org/v2/stream/recentchange";

        // initialize Kafka producer
        KafkaProducer<String, String> producer = createKafkaProducer();

        // initialize Kafka producer event handler
        BackgroundEventHandler eventHandler = new WikimediaChangeHandler(producer,topic);

        // initialize Wikimedia event source builder
        EventSource.Builder eventSourceBuilder = createWikimediaEventSourceBuilder(url);

        // initialize background event source
        BackgroundEventSource.Builder builder = new BackgroundEventSource.Builder(eventHandler,eventSourceBuilder);
        BackgroundEventSource backgroundEventSource = builder.build();

        // start the event source (Wikimedia) + event handler (Kafka producer) in the background
        backgroundEventSource.start();

        // latch to block main thread
        CountDownLatch latch = new CountDownLatch(1);

        // shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down event source...");
            try {
                backgroundEventSource.close();
            } catch (Exception e) {
                log.error("Failed to close event source", e);
            } finally {
                latch.countDown();
            }
        }));

        // block main thread until latch is released
        try (backgroundEventSource){
            latch.await(); // waits forever until countDown() is called
        } catch (InterruptedException e) {
            log.error("Application interrupted", e);
            Thread.currentThread().interrupt();
        } finally {
            producer.close();
            backgroundEventSource.close();
        }
    }
}
