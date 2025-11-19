package self.learning.producer.controller;

import com.nab.frauddetect.kafka.merchant.transaction.MerchantTransactionEvent;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import org.apache.avro.Schema;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.JsonDecoder;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificRecordBase;
import org.springframework.core.io.ClassPathResource;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import self.learning.producer.service.Producer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.springframework.http.MediaType.APPLICATION_JSON_VALUE;

@RestController
@RequestMapping(produces = APPLICATION_JSON_VALUE)
@RequiredArgsConstructor
public class ProduceMessageController {
    private final Producer producer;
    
    @PostMapping(value = "/v{version}/publish")
    public Callable<ResponseEntity<String>> produceAThousandMessages(
            @RequestParam(name = "times") final int times,
            @PathVariable(name = "version") final int version
    ) throws IOException, ExecutionException, InterruptedException {
        MerchantTransactionEvent merchantTransactionEvent = parseAndLoad("json-example/MerchantTransactionEvent-1.json", MerchantTransactionEvent.class, MerchantTransactionEvent.getClassSchema());
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (int i = 0; i < times; i++) {
            CompletableFuture<Void> future = CompletableFuture.runAsync(() -> sendAThousandMessages(merchantTransactionEvent));
            futures.add(future);
        }
        CompletableFuture<Void> combinedFuture = CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]));
        combinedFuture.get();
        return () -> ResponseEntity.status(HttpStatus.OK).build();
    }
    
    private void sendAThousandMessages(final MerchantTransactionEvent merchantTransactionEvent) {
        for (int i = 0; i < 10; i++) {
            String messageId = UUID.randomUUID().toString();
            merchantTransactionEvent.setId(messageId);
            merchantTransactionEvent.getData().getMerchantTransactionEventBody().setEbnumber(getEbNumber());
            merchantTransactionEvent.getData().getMerchantTransactionEventBody().setEncryptedPan(messageId);
            producer.send(merchantTransactionEvent, messageId);
        }
    }
    
    public String getEbNumber() {
        return "eb-" + (int) ((Math.random() * 999) + 1);
    }
    
    private static <T extends SpecificRecordBase> T parseAndLoad(String filePath, Class<T> clazz, Schema schema) throws IOException {
        return jsonToAvro(loadJsonFile(filePath), clazz, schema);
    }
    
    private static String loadJsonFile(String filePath) throws IOException {
        return Files.readString(new ClassPathResource(filePath).getFile().toPath(), StandardCharsets.UTF_8);
    }

    @SneakyThrows
    private static <T> T jsonToAvro(String jsonString, Class<T> clazz, Schema schema) {
        JsonDecoder decoder = DecoderFactory.get().jsonDecoder(schema, jsonString);
        SpecificDatumReader<T> reader = new SpecificDatumReader<>(clazz);
        return reader.read(null, decoder);
    }
}
