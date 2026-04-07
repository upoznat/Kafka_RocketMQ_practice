package com.practice.bettingsettlement.exception;

public class ResourceNotFoundException extends BettingApplicationException {

    public ResourceNotFoundException(String resourceName, Object identifier) {
        super(String.format("%s not found with identifier: %s", resourceName, identifier));
    }
}
