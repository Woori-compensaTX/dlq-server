package com.fisa.check;

import com.fisa.dto.ExchangeRequestDTO;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fisa.dto.DepositDTO;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class CHKConsumer {

    private final KafkaTemplate<String, Object[]> kafkaTemplate;
    private final KafkaTemplate<String, String> kafkaTemplateString;
    private final ObjectMapper objectMapper;

    private static final int MAX_DELAY = 20; // 40초 누적 시 DLQ로
    private static final int DELAY_UNIT = 10; // 10초씩 증가

    @Autowired
    public CHKConsumer(
        KafkaTemplate<String, Object[]> kafkaTemplate,
        KafkaTemplate<String, String> kafkaTemplateString,
        ObjectMapper objectMapper
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.kafkaTemplateString = kafkaTemplateString;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topicPattern = ".*\\.CHK", groupId = "fisa")
    public void consumeCHK(ConsumerRecord<String, Object[]> record) throws Exception {
        System.out.println("---------------------------------------------------------------");
        Object[] arr = record.value();

        // Object[] 구조: [ExchangeRequestDTO, DepositDTO, Info, delay]
        int delay = Integer.parseInt(arr[4].toString());

        Object[] newObjects = new Object[]{arr[0], arr[1], arr[2], arr[3], delay + DELAY_UNIT}; // delay만 증가

        if (delay >= MAX_DELAY) {
            String json = objectMapper.writeValueAsString(newObjects);
            kafkaTemplateString.send(record.topic() + ".DLQ", json);
            log.warn("[CHK-알림] 최대 지연 시간 초과, DLQ로 전송: {}", record.topic());
        } else {
            Thread thread = new Thread(() -> {
                try {
                    Thread.sleep(delay * 1000L); // delay 초만큼 대기

                    String originTopic = record.topic().replace(".CHK", ".CHKS");
                    kafkaTemplate.send(originTopic, newObjects);

                    log.info("[CHK-재시도] delay={}초 후 재전송 완료", delay);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.error("스레드가 인터럽트되었습니다.", e);
                }
            });
            thread.start();
        }
    }
}
