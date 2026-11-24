package ru.itmo.highload.producerservice;

import java.nio.file.Path;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import ru.itmo.highload.producerservice.generator.RunExpectations;

@SpringBootApplication
public class ProducerServiceApplication {

    public static void main(String[] args) throws InterruptedException {
        try (var context = SpringApplication.run(ProducerServiceApplication.class, args)) {
            Path file = Path.of(context.getEnvironment().getRequiredProperty("producer.run-file"));
            context.getBean(ProducerRun.class).publish(RunExpectations.read(file));
        }
    }

}
