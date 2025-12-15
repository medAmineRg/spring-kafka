package me.medev.springkafka;

import me.medev.springkafka.entities.PageEvent;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

import java.util.Date;
import java.util.Random;
import java.util.function.Consumer;
import java.util.function.Supplier;

@SpringBootApplication
public class SpringKafkaApplication {

    public static void main(String[] args) {
        SpringApplication.run(SpringKafkaApplication.class, args);
    }

    // Producer: Generate random page events every second
    @Bean
    public Supplier<PageEvent> pageEventSupplier() {
        return () -> {
            String[] pages = { "/home", "/products", "/about", "/contact", "/blog" };
            String[] users = { "user1", "user2", "user3", "user4", "user5" };
            Random random = new Random();

            return PageEvent.builder()
                    .name(pages[random.nextInt(pages.length)])
                    .user(users[random.nextInt(users.length)])
                    .date(new Date())
                    .duration(random.nextInt(9000) + 1000) // 1-10 seconds
                    .build();
        };
    }

    // Consumer: Display page events in console
    @Bean
    public Consumer<PageEvent> pageEventConsumer() {
        return (event) -> {
            System.out.println("===============================");
            System.out.println("📊 Page Visit Event Received:");
            System.out.println("   Page: " + event.getName());
            System.out.println("   User: " + event.getUser());
            System.out.println("   Duration: " + event.getDuration() + "ms");
            System.out.println("   Time: " + event.getDate());
            System.out.println("===============================");
        };
    }
}
