package com.practice.bettingsettlement.rest.dto;

import javax.validation.constraints.NotBlank;

public record EventOutcomeRequest(

        @NotBlank(message = "eventId must not be blank")
        String eventId,

        @NotBlank(message = "eventName must not be blank")
        String eventName,

        @NotBlank(message = "eventWinnerId must not be blank")
        String eventWinnerId
) {}
