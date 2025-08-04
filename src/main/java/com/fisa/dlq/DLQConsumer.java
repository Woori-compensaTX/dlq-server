package com.fisa.dlq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fisa.dto.DepositDTO;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Service;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.messaging.handler.annotation.Header;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

@Slf4j
@Service
public class DLQConsumer {

    private final SlackNotifier slackNotifier;
    private final ObjectMapper objectMapper;

    @Autowired
    public DLQConsumer(
        SlackNotifier slackNotifier,
        ObjectMapper objectMapper
    ) {
        this.slackNotifier = slackNotifier;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topicPattern = ".*\\.DLQ$", groupId = "dlq-consumer")
    public void consumeDLQ(
        String message,
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
        @Header(KafkaHeaders.OFFSET) long offset
    ) {
        // 1. 방어코드
        if (!topic.endsWith(".DLQ")) {
            log.warn("[DLQ-SKIP] 잘못된 DLQ 토픽명: {}", topic);
            return;
        }

        // 2. 원본 토픽명 추출
        String originTopic = topic.substring(0, topic.length() - 4);

        // 3. 시각 포맷팅
        String now = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));

        try {
            // 5. 슬랙 메시지 포맷 (retryCount는 선택)
            String slackMsg = String.format(
                "[DLQ-알림]\n" +
                "서비스(토픽): %s\n" +
                "실패 시각: %s\n" +
                "카프카 위치: partition=%d, offset=%d\n" +
                "원본 메시지: %s\n" +
                "상태: DLQ 도착 (최종실패)",
                originTopic,
                now,
                partition,
                offset,
                message
            );

            log.error("[DLQ-FAIL] {} → {} | 메시지: {}", topic, originTopic, message);
            slackNotifier.sendSlackMessage(slackMsg);

        } catch (Exception e) {
            // 역직렬화 실패 등 예외
            log.error("[DLQ-ERROR] {} | DLQ 메시지 처리중 예외 | {}", topic, e.getMessage());
            String nowErr = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
            String alertMsg = String.format(
                "[DLQ-ERROR]\n" +
                "토픽: %s\n" +
                "파티션/오프셋: %d/%d\n" +
                "실패 시각: %s\n" +
                "에러: %s\n" +
                "원본 메시지: %s",
                topic, partition, offset, nowErr, e.getMessage(), message
            );
            slackNotifier.sendSlackMessage(alertMsg);
        }
    }
}
