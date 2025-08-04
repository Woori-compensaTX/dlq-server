package com.fisa.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class CheckMessageDTO {
    private String url;
    private String compServerName;
    private ExchangeRequestDTO requestDTO;
    private DepositDTO compTransDTO;
    private int retryCount;
}