package com.fisa;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class DlqServerApplication {

	public static void main(String[] args) {
		SpringApplication.run(DlqServerApplication.class, args);
	}

}
