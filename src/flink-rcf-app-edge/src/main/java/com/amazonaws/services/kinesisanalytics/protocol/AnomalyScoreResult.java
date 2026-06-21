/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.protocol;

import java.io.Serializable;

public class AnomalyScoreResult implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String SENTINEL_VALUE = "-1.0";
    public static final double SENTINEL_DOUBLE = -1.0;

    private final double score;
    private final AnomalyScoreStatus status;
    private final String statusCode;
    private final String statusDescription;
    private final boolean scoreAvailable;

    private AnomalyScoreResult(double score, AnomalyScoreStatus status) {
        this.score = score;
        this.status = status;
        this.statusCode = status.getCode();
        this.statusDescription = status.getDescription();
        this.scoreAvailable = status.isScoreAvailable();
    }

    public static AnomalyScoreResult valid(double score) {
        return new AnomalyScoreResult(score, AnomalyScoreStatus.VALID);
    }

    public static AnomalyScoreResult coldStart() {
        return new AnomalyScoreResult(SENTINEL_DOUBLE, AnomalyScoreStatus.COLD_START_WARMING);
    }

    public static AnomalyScoreResult inputInvalid() {
        return new AnomalyScoreResult(SENTINEL_DOUBLE, AnomalyScoreStatus.INPUT_INVALID);
    }

    public static AnomalyScoreResult modelError() {
        return new AnomalyScoreResult(SENTINEL_DOUBLE, AnomalyScoreStatus.MODEL_ERROR);
    }

    public static AnomalyScoreResult notApplicable() {
        return new AnomalyScoreResult(SENTINEL_DOUBLE, AnomalyScoreStatus.NOT_APPLICABLE);
    }

    public double getScore() {
        return score;
    }

    public String getScoreAsString() {
        return Double.toString(score);
    }

    public AnomalyScoreStatus getStatus() {
        return status;
    }

    public String getStatusCode() {
        return statusCode;
    }

    public String getStatusDescription() {
        return statusDescription;
    }

    public boolean isScoreAvailable() {
        return scoreAvailable;
    }

    public String toCompactString() {
        if (scoreAvailable) {
            return getScoreAsString();
        }
        return SENTINEL_VALUE;
    }

    public static boolean isSentinelValue(String value) {
        if (value == null) {
            return true;
        }
        String trimmed = value.trim();
        return SENTINEL_VALUE.equals(trimmed)
                || "NA".equalsIgnoreCase(trimmed)
                || "N/A".equalsIgnoreCase(trimmed)
                || "null".equalsIgnoreCase(trimmed)
                || trimmed.isEmpty();
    }

    public static double safeParseDouble(String value) {
        return safeParseDouble(value, SENTINEL_DOUBLE);
    }

    public static double safeParseDouble(String value, double defaultValue) {
        if (isSentinelValue(value)) {
            return defaultValue;
        }
        try {
            return Double.parseDouble(value.trim());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }
}
