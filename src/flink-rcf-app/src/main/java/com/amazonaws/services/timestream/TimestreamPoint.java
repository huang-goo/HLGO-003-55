/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.timestream;

import com.amazonaws.services.timestreamwrite.model.MeasureValueType;

import java.util.HashMap;
import java.util.Map;

public class TimestreamPoint {
	private String measureName;
	private MeasureValueType measureValueType;
	private String measureValue;
	private long time;
	private String timeUnit;
	private Map<String, String> dimensions;

	public TimestreamPoint() {
		this.dimensions = new HashMap<>();
	}

	public TimestreamPoint(TimestreamPoint anotherPoint, String measureName, String measureValue,
			MeasureValueType measureValueType) {
		this.time = anotherPoint.time;
		this.timeUnit = anotherPoint.timeUnit;
		this.dimensions = new HashMap<>(anotherPoint.dimensions);
		this.measureName = measureName;
		ResolvedValue resolved = resolveValueAndType(measureName, measureValue, measureValueType);
		this.measureValueType = resolved.type;
		this.measureValue = resolved.value;
	}

	public TimestreamPoint(TimestreamPoint anotherPoint) {
		this(anotherPoint, anotherPoint.measureName, anotherPoint.measureValue, anotherPoint.measureValueType);
	}

	private static class ResolvedValue {
		final String value;
		final MeasureValueType type;

		ResolvedValue(String value, MeasureValueType type) {
			this.value = value;
			this.type = type;
		}
	}

	private static boolean isStatusField(String measureName) {
		return measureName != null
				&& (measureName.endsWith("_status")
				|| measureName.endsWith("_status_desc")
				|| measureName.endsWith("_available"));
	}

	private static ResolvedValue resolveValueAndType(String measureName, String rawValue,
			MeasureValueType hintedType) {
		String value = rawValue == null ? "" : rawValue;
		if (isStatusField(measureName)) {
			return new ResolvedValue(value, MeasureValueType.VARCHAR);
		}
		if (hintedType == MeasureValueType.DOUBLE) {
			try {
				Double.parseDouble(value);
				return new ResolvedValue(value, MeasureValueType.DOUBLE);
			} catch (NumberFormatException e) {
				return new ResolvedValue(sanitizeForDouble(value), MeasureValueType.DOUBLE);
			}
		}
		if (hintedType == MeasureValueType.VARCHAR) {
			return new ResolvedValue(value, MeasureValueType.VARCHAR);
		}
		try {
			Double.parseDouble(value);
			return new ResolvedValue(value, MeasureValueType.DOUBLE);
		} catch (NumberFormatException e) {
			return new ResolvedValue(value, MeasureValueType.VARCHAR);
		}
	}

	private static String sanitizeForDouble(String value) {
		if (value == null || value.isEmpty()) {
			return "-1.0";
		}
		String trimmed = value.trim();
		String upper = trimmed.toUpperCase();
		switch (upper) {
			case "NA":
			case "N/A":
			case "NULL":
			case "NAN":
			case "NONE":
				return "-1.0";
			default:
				try {
					Double.parseDouble(trimmed);
					return trimmed;
				} catch (NumberFormatException e) {
					return "-1.0";
				}
		}
	}

	public static TimestreamPoint safeCreate(TimestreamPoint anotherPoint, String measureName, String measureValue) {
		return new TimestreamPoint(anotherPoint, measureName, measureValue, null);
	}

	public String getMeasureName() {
		return measureName;
	}

	public void setMeasureName(String measureValue) {
		this.measureName = measureValue;
	}

	public String getMeasureValue() {
		return measureValue;
	}

	public void setMeasureValue(String measureValue) {
		this.measureValue = measureValue;
	}

	public MeasureValueType getMeasureValueType() {
		return measureValueType;
	}

	public void setMeasureValueType(MeasureValueType measureValueType) {
		this.measureValueType = measureValueType;
	}

	public void setMeasureValueType(String measureValueType) {
		this.measureValueType = MeasureValueType.fromValue(measureValueType.toUpperCase());
	}

	public long getTime() {
		return time;
	}

	public void setTime(long time) {
		this.time = time;
	}

	public String getTimeUnit() {
		return timeUnit;
	}

	public void setTimeUnit(String timeUnit) {
		this.timeUnit = timeUnit;
	}

	public Map<String, String> getDimensions() {
		return dimensions;
	}

	public void setDimensions(Map<String, String> dims) {
		this.dimensions = new HashMap<>(dims);
	}

	public void addDimension(String dimensionName, String dimensionValue) {
		dimensions.put(dimensionName, dimensionValue);
	}

	@Override
	public String toString() {
		return "TimestreamPoint{" + "measureName='" + measureName + '\'' + ", measureValueType=" + measureValueType
				+ ", measureValue='" + measureValue + '\'' + ", time=" + time + ", timeUnit='" + timeUnit + '\''
				+ ", dimensions=" + dimensions + '}';
	}
}
