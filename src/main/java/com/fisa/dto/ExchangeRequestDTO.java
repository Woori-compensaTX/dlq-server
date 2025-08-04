package com.fisa.dto;

import lombok.Data;

@Data
public class ExchangeRequestDTO {
    private String guid;
    private String userId;
    private int amount;

}