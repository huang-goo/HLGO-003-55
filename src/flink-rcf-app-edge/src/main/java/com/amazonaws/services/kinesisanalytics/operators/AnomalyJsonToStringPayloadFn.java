/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.operators;


import com.amazonaws.services.kinesisanalytics.StreamingJob;
import com.amazonaws.services.kinesisanalytics.protocol.AnomalyScoreResult;
import com.amazonaws.services.timestream.TimestreamPoint;
import com.amazonaws.services.timestreamwrite.model.MeasureValueType;
import com.google.common.reflect.TypeToken;
import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@SuppressWarnings("serial")
public class AnomalyJsonToStringPayloadFn extends RichMapFunction<String, String> {
	protected final ParameterTool parameter;
	private final Logger logger = LoggerFactory.getLogger(getClass());
	private transient Gson gson;
	
	public AnomalyJsonToStringPayloadFn(ParameterTool parameter) {
    	this.parameter = parameter;
    }

	StreamingJob overallAnomalyRunner1;
	StreamingJob overallAnomalyRunner2;
	StreamingJob overallAnomalyRunner3;
	
	@Override
	public void open(Configuration parameters) throws Exception {
		overallAnomalyRunner1 = new StreamingJob(parameter);
		overallAnomalyRunner2 = new StreamingJob(parameter);
		overallAnomalyRunner3 = new StreamingJob(parameter);
		gson = new Gson();
		super.open(parameters);
	}

	private static enum measureTypes {
		CONTINUOUS, SAMPLED_REACTOR_FEED_STREAM6, SAMPLED_PURGE_GAS_ANALYSIS_STREAM9, SAMPLED_PRODUCT_ANALYSIS_STREAM11;
	}

	public static ArrayList<String> tepMeasureVariables(measureTypes val) {
		ArrayList<String> cont_process_measurements = new ArrayList<String>();
		ArrayList<String> reactor_feed_analysis_stream6 = new ArrayList<String>();
		ArrayList<String> purge_gas_analysis_stream9 = new ArrayList<String>();
		ArrayList<String> product_analysis_stream11 = new ArrayList<String>();
		for (int i = 1; i <= 41; i++) {
			if (i <= 22)
				cont_process_measurements.add("xmeas_" + i);
			if (i >= 23 && i <= 28)
				reactor_feed_analysis_stream6.add("xmeas_" + i);
			if (i >= 29 && i <= 36)
				purge_gas_analysis_stream9.add("xmeas_" + i);
			if (i >= 37 && i <= 41)
				product_analysis_stream11.add("xmeas_" + i);
		}
		switch (val) {
		case CONTINUOUS:
			return cont_process_measurements;
		case SAMPLED_REACTOR_FEED_STREAM6:
			return reactor_feed_analysis_stream6;
		case SAMPLED_PURGE_GAS_ANALYSIS_STREAM9:
			return purge_gas_analysis_stream9;
		case SAMPLED_PRODUCT_ANALYSIS_STREAM11:
			return product_analysis_stream11;
		}
		return null;
	}

	private void putAnomalyResult(Map<String, Object> outputMap, String keyPrefix,
			AnomalyScoreResult result) {
		outputMap.put(keyPrefix, result.isScoreAvailable() ? result.getScore() : null);
		outputMap.put(keyPrefix + "_str", result.getScoreAsString());
		outputMap.put(keyPrefix + "_status", result.getStatusCode());
		outputMap.put(keyPrefix + "_status_desc", result.getStatusDescription());
		outputMap.put(keyPrefix + "_available", result.isScoreAvailable());
	}
	
	@Override
	public String map(String jsonString) {
			HashMap<String, Object> map = new Gson().fromJson(jsonString,
					new TypeToken<HashMap<String, JsonElement>>() {
					}.getType());
			Map<String, String> analyzedMeasures1 = new HashMap<>(map.size());
			Map<String, String> analyzedMeasures2 = new HashMap<>(map.size());
			Map<String, String> analyzedMeasures3 = new HashMap<>(map.size());

			Map<String, Object> outputMap = new LinkedHashMap<>(map.size() + 16);
			outputMap.put("proc_time_ms", Instant.now().toEpochMilli());
			
			ArrayList<String> group1 = tepMeasureVariables(measureTypes.SAMPLED_REACTOR_FEED_STREAM6);
			ArrayList<String> group2 = tepMeasureVariables(measureTypes.SAMPLED_PURGE_GAS_ANALYSIS_STREAM9);
			ArrayList<String> group3 = tepMeasureVariables(measureTypes.SAMPLED_PRODUCT_ANALYSIS_STREAM11);

			
			for (Map.Entry<String, Object> entry : map.entrySet()) {
				String key = entry.getKey();
				String value = entry.getValue().toString();
				if(group1.contains(key)) {
					analyzedMeasures1.put(key, value);
					}
				if(group2.contains(key)) {
					analyzedMeasures2.put(key, value);
					}
				if(group3.contains(key)) {
					analyzedMeasures3.put(key, value);
					}
				outputMap.put(key, AnomalyScoreResult.safeParseDouble(value, Double.NaN));
				outputMap.put(key + "_str", value);
				}
			
			
			Double[] measureDoubleValues1 = new Double[analyzedMeasures1.size()];
			int i=0;
			for (Map.Entry<String, String> entry : analyzedMeasures1.entrySet()) {
				Double val = Double.parseDouble(entry.getValue());
				measureDoubleValues1[i]=val;
				i++;
			}
			AnomalyScoreResult anomalyScore1 = overallAnomalyRunner1.run(measureDoubleValues1);
			putAnomalyResult(outputMap, "anomaly_score_stream6", anomalyScore1);
			
			
			Double[] measureDoubleValues2 = new Double[analyzedMeasures2.size()];
			i=0;
			for (Map.Entry<String, String> entry : analyzedMeasures2.entrySet()) {
				Double val = Double.parseDouble(entry.getValue());
				measureDoubleValues2[i]=val;
				i++;
			}
			AnomalyScoreResult anomalyScore2 = overallAnomalyRunner2.run(measureDoubleValues2);
			putAnomalyResult(outputMap, "anomaly_score_stream9", anomalyScore2);


			Double[] measureDoubleValues3 = new Double[analyzedMeasures3.size()];
			i=0;
			for (Map.Entry<String, String> entry : analyzedMeasures3.entrySet()) {
				Double val = Double.parseDouble(entry.getValue());
				measureDoubleValues3[i]=val;
				i++;
			}
			AnomalyScoreResult anomalyScore3 = overallAnomalyRunner3.run(measureDoubleValues3);
			putAnomalyResult(outputMap, "anomaly_score_stream_11", anomalyScore3);

			

			String response = gson.toJson(outputMap);
			return response;
		
	}
}
