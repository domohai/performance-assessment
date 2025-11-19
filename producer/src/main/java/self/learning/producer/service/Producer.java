package self.learning.producer.service;

import com.nab.frauddetect.kafka.MerchantTransactionEventKey;
import com.nab.frauddetect.kafka.merchant.transaction.MerchantTransactionEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
@RequiredArgsConstructor
public class Producer {
    private final KafkaTemplate<MerchantTransactionEventKey, MerchantTransactionEvent> producer;
    
    @Value("${spring.kafka.producer.topic}")
    private String topicName;
    
    public void send(MerchantTransactionEvent record, String messageId) {
        try {
            MerchantTransactionEventKey eventKey = MerchantTransactionEventKey.newBuilder().setMerchantTransactionId(messageId).build();
            CompletableFuture<SendResult<MerchantTransactionEventKey, MerchantTransactionEvent>> future = producer.send(topicName, eventKey, record);
            producer.flush();
            SendResult<MerchantTransactionEventKey, MerchantTransactionEvent> result = future.get();
            if (log.isDebugEnabled()) {
                log.debug("Status=success, partition={}, offset={}", result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
            }
        } catch (Exception e) {
            log.error("Error while sending message", e);
        }
    }
}
