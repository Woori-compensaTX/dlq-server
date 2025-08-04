package com.fisa.dto;

import java.time.LocalDateTime;
import java.util.UUID;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;

@AllArgsConstructor
@NoArgsConstructor
@Getter
@Setter
@ToString
public class DepositDTO {
    private UUID guid; 
    private String userid = "1";
    private String accountid; // 계좌번호
    private int amount; // 금액
    private LocalDateTime date;

    // 🔥 DLQ 무한루프 방지용 (DLQ 재처리 시 증가)
    private int retryCount = 0; // 기본값 0 (안 들어오면 0)
}
