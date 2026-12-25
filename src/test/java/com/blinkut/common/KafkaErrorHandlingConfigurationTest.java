package com.blinkut.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.core.JsonParseException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;

class KafkaErrorHandlingConfigurationTest {
    @Test
    @SuppressWarnings("unchecked")
    void routesNonRetryablePoisonPillStraightToDlqSamePartition() {
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        Consumer<Object, Object> consumer = mock(Consumer.class);
        List<PartitionInfo> dlqPartitions = IntStream.range(0, 8)
                .mapToObj(p -> new PartitionInfo("blinkut.events.v1.dlq", p, null, null, null))
                .toList();
        when(consumer.partitionsFor(any(String.class), any())).thenReturn(dlqPartitions);

        KafkaErrorHandlingConfiguration config = new KafkaErrorHandlingConfiguration();
        DefaultErrorHandler handler = config.kafkaErrorHandler(kafkaTemplate, "blinkut.events.v1");
        assertNotNull(handler);

        ConsumerRecord<Object, Object> record = new ConsumerRecord<>(
                "blinkut.events.v1", 7, 42L, "store-1:prod-1", "{bad-json");
        handler.handleOne(
                new JsonParseException(null, "invalid json"),
                record,
                consumer,
                mock(MessageListenerContainer.class));

        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());
        assertEquals("blinkut.events.v1.dlq", captor.getValue().topic());
        assertEquals(7, captor.getValue().partition());
        assertEquals("store-1:prod-1", captor.getValue().key());
        assertEquals("{bad-json", captor.getValue().value());
    }
}
