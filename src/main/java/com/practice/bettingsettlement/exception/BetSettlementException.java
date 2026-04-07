package com.practice.bettingsettlement.exception;

public class BetSettlementException extends BettingApplicationException {

    public BetSettlementException(String message) {
        super(message);
    }

    public BetSettlementException(String message, Throwable cause) {
        super(message, cause);
    }
}
