package ru.itmo.highload.producerservice;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import lombok.SneakyThrows;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import ru.itmo.highload.common.Event;
import ru.itmo.highload.producerservice.generator.RunExpectations;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

@ExtendWith(OutputCaptureExtension.class)
class ProducerRunTest {

    @Test
    @SneakyThrows
    void retriesTheIdenticalEventAfterFailedDeliveryBeforeSendingTheNextSequence() {
        KafkaTemplate<String, Event> kafka = mock();
        CompletableFuture<SendResult<String, Event>> failure =
                CompletableFuture.failedFuture(new TimeoutException("delivery timed out"));

        when(kafka.send(eq("events"), eq("42"), any(Event.class)))
                .thenReturn(failure).thenReturn(CompletableFuture.completedFuture(null));

        var run = new RunExpectations("retry", List.of(new RunExpectations.User(42, 2)));
        new ProducerRun(kafka, 1, "user_id", 100).publish(run);

        var sent = ArgumentCaptor.forClass(Event.class);
        verify(kafka, times(3)).send(eq("events"), eq("42"), sent.capture());
        assertThat(sent.getAllValues()).extracting(Event::seq).containsExactly(1L, 1L, 2L);
        assertThat(sent.getAllValues().get(1)).isSameAs(sent.getAllValues().getFirst());
    }

    @Test
    @SneakyThrows
    void stopBetweenSelectingAndSendingTheLastGenerator(CapturedOutput output) {
        KafkaTemplate<String, Event> kafka = mock();
        var producer = new ProducerRun(kafka, 1, "user_id", 100);
        RunExpectations.User user = mock();
        when(user.eventCount()).thenReturn(1L);
        var run = new RunExpectations("before-send", List.of(user));
        // next() reads the user id while preparing the event, before entering send().
        when(user.userId()).thenAnswer(invocation -> {
            producer.stop();
            return 1L;
        });

        producer.publish(run);

        verifyNoInteractions(kafka);
        assertThat(output).contains("Run stopped run=before-send producer=1 acknowledged=0")
                .doesNotContain("Run complete");
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    @SneakyThrows
    void stopFlushesPendingDeliveryAndReportsOnlyAcknowledgedEvents(int expected, CapturedOutput output) {
        KafkaTemplate<String, Event> kafka = mock();
        var producer = new ProducerRun(kafka, 1, "user_id", 100);
        var run = new RunExpectations("in-flight", List.of(new RunExpectations.User(1, expected)));
        var submitted = new CountDownLatch(1);
        var delivery = new CompletableFuture<SendResult<String, Event>>();
        when(kafka.send(eq("events"), eq("1"), any(Event.class))).thenAnswer(invocation -> {
            submitted.countDown();
            return delivery;
        });
        doAnswer(invocation -> delivery.complete(null)).when(kafka).flush();

        try (var executor = Executors.newSingleThreadExecutor()) {
            var published = executor.submit(() -> {
                producer.publish(run);
                return null;
            });
            try {
                assertThat(submitted.await(5, TimeUnit.SECONDS)).isTrue();
                producer.stop();
                published.get(5, TimeUnit.SECONDS);
            } finally {
                delivery.complete(null);
            }
        }

        verify(kafka).flush();
        verify(kafka).send(eq("events"), eq("1"), any(Event.class));
        String status = expected == 1 ? "complete" : "stopped";
        assertThat(output).contains("Run " + status + " run=in-flight producer=1 acknowledged=1");
    }

}
