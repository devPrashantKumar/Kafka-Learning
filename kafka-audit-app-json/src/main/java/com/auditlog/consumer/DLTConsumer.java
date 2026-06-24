package com.auditlog.consumer;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

/**
 * Dead Letter Topic (DLT) Consumer.
 *
 * Listens for messages that exhausted all retry attempts in AuditLoggerConsumer.
 * Spring Kafka's DeadLetterPublishingRecoverer attaches these headers to every
 * dead-lettered record:
 *
 *   kafka_dlt-exception-fqcn         exception class name
 *   kafka_dlt-exception-message      exception message
 *   kafka_dlt-original-topic         source topic
 *   kafka_dlt-original-partition     source partition
 *   kafka_dlt-original-offset        source offset
 *
 * We consume raw bytes (Object) so deserialization failures are also handled —
 * if JSON parsing itself failed, there's no POJO to deserialize into.
 *
 * TODO:
 *   1. Alert on-call  → snsClient.publish(...) / slackClient.send(...)
 *   2. Persist for replay → dltRepository.save(new DltRecord(record))
 *   3. Increment metric  → meterRegistry.counter("kafka.dlt.messages").increment()
 */
@Slf4j
@Service
public class DLTConsumer {

    @KafkaListener(
            topics           = "${kafka.topics.user-activity-dlt}",
            groupId          = "dlt-monitor-group",
            containerFactory = "auditLoggerContainerFactory"
    )
    public void consume(ConsumerRecord<String, Object> record, Acknowledgment ack) {

        String originalTopic     = header(record, "kafka_dlt-original-topic");
        String originalPartition = header(record, "kafka_dlt-original-partition");
        String originalOffset    = header(record, "kafka_dlt-original-offset");
        String exceptionClass    = header(record, "kafka_dlt-exception-fqcn");
        String exceptionMessage  = header(record, "kafka_dlt-exception-message");

        log.error("""
                [DLT] ☠️  Dead-lettered message:
                  Key               : {}
                  Original Topic    : {}
                  Original Partition: {}
                  Original Offset   : {}
                  Exception         : {}
                  Message           : {}
                  Payload           : {}
                """,
                record.key(),
                originalTopic, originalPartition, originalOffset,
                exceptionClass, exceptionMessage,
                record.value());

        // TODO: alert + persist + metric

        ack.acknowledge();
    }

    private String header(ConsumerRecord<?, ?> record, String name) {
        var h = record.headers().lastHeader(name);
        return h != null ? new String(h.value()) : "N/A";
    }
}
