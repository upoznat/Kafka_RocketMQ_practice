package com.practice.bettingsettlement.exception;

public class BettingApplicationException extends RuntimeException {

    public BettingApplicationException(String message) {
        super(message);
    }

    public BettingApplicationException(String message, Throwable cause) {
        super(message, cause);
    }
}
