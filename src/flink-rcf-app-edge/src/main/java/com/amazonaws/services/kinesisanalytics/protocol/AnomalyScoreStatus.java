/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.protocol;

public enum AnomalyScoreStatus {

    VALID("VALID", "Score is computed and valid", true),

    COLD_START_WARMING("COLD_START_WARMING", "RCF model is warming up (shingle buffer not full), score unavailable", false),

    INPUT_INVALID("INPUT_INVALID", "Input data is invalid or missing, score cannot be computed", false),

    MODEL_ERROR("MODEL_ERROR", "Model internal error during scoring", false),

    NOT_APPLICABLE("NOT_APPLICABLE", "Score is not applicable for this measurement group", false);

    private final String code;
    private final String description;
    private final boolean scoreAvailable;

    AnomalyScoreStatus(String code, String description, boolean scoreAvailable) {
        this.code = code;
        this.description = description;
        this.scoreAvailable = scoreAvailable;
    }

    public String getCode() {
        return code;
    }

    public String getDescription() {
        return description;
    }

    public boolean isScoreAvailable() {
        return scoreAvailable;
    }

    public static AnomalyScoreStatus fromCode(String code) {
        if (code == null) {
            return NOT_APPLICABLE;
        }
        for (AnomalyScoreStatus status : values()) {
            if (status.code.equalsIgnoreCase(code)) {
                return status;
            }
        }
        return NOT_APPLICABLE;
    }
}
