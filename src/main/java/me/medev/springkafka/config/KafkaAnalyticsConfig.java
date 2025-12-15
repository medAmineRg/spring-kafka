package me.medev.springkafka.config;

import me.medev.springkafka.entities.PageEvent;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.function.Function;

@Configuration
public class KafkaAnalyticsConfig {

    // Analytics: Count page visits per page
    @Bean
    public Function<KStream<String, PageEvent>, KStream<String, Long>> pageEventAnalytics() {
        return (input) -> input
                .map((key, value) -> new KeyValue<>(value.getName(), value))
                .groupByKey(Grouped.with(Serdes.String(),
                        Serdes.serdeFrom(new JsonSerializer<>(), new JsonDeserializer<>(PageEvent.class))))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(10)))
                .count(Materialized.as("page-count-store"))
                .toStream()
                .map((key, value) -> {
                    System.out.println(
                            "📈 Analytics: Page [" + key.key() + "] visited " + value + " times in last 10 seconds");
                    return new KeyValue<>(key.key(), value);
                });
    }
}
