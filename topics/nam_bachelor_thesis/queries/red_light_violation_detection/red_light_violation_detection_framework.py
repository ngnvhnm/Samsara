import sys
import os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
import glob
import logging
import time
import base64
import requests
import random
import datetime
import ujson

import numpy as np
import cv2 as cv

from pyflink.common import Encoder, Types, Time, WatermarkStrategy, Duration
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.file_system import FileSource, StreamFormat, FileSink, OutputFileConfig, RollingPolicy
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, KafkaSink, KafkaRecordSerializationSchema, KafkaSource
from pyflink.datastream.functions import MapFunction, ReduceFunction, ProcessWindowFunction, ProcessAllWindowFunction, FilterFunction, ProcessFunction
from pyflink.datastream.window import TumblingEventTimeWindows, TumblingProcessingTimeWindows

from llm_call import prompt_llm

with open('./config.json') as f:
    config = ujson.load(f)

FPS = config["system"]["input_fps"]
WINDOW_SIZE = config["system"]["window_size"]
SKIP_AMOUNT = config["system"]["skip_amount"]

LLM = config["LLM"]


### MAP FUNCTIONS #########
class MapDecodeStream(MapFunction):
    
    def map(self, encoded_data):

        decoded_data = ujson.loads(encoded_data)
        
        # Decode the image  
        decoded_image = base64.b64decode(decoded_data["frame"])
        np_data = np.fromstring(decoded_image,np.uint8)
        image = cv.imdecode(np_data, cv.IMREAD_UNCHANGED)
        
        return {
            "image" : image,
            "frame_id": decoded_data["frame_id"],
            "annotation" : {
                "violated_plate": decoded_data["violated_plate"].upper()
            },
            "sent" : decoded_data["sent"],
            "in" : time.time()
        }

class FrameSkipper(FilterFunction):
    def __init__(self, skip_rate):
        self.skip_rate = skip_rate
    # skip every 10th frame
    def filter(self, data):
        rate = FPS / self.skip_rate
        if data["frame_id"] % rate == 0:
            return True
        return False

class MapLLMExtraction(MapFunction): 
    def __init__(self, prompt):
        self.prompt = prompt

    def map(self, data):

        global LLM
        
        llm = ""

        start = time.time()

        
        if LLM == "Test":
            choices = ("None", "QRF6J24", "plate")
            answer = choices[np.random.randint(len(choices), size=1)[0]]
            llm = "test"
            time.sleep(0.25)        

        else:
            llm = LLM
            answer = prompt_llm(llm, data["image"],self.prompt)

        end = time.time()
      
        """
            Possible answers of the LLM:
                - Both the car color and the plate were visible: answer should contain a string with car color and license plate
                  separated by a whitespace;
                - When color is not visible: instead of the color, return the string "color"
                - When plate is not totally not visible (we accept partial plates): return the string "plate"
                - When no car is visible: return the string "skip"
        """

        data["llm_time"] = end-start
        data["llm"] = llm
        data["error"] = False #Check if answer was invalid
        data["error_reason"] = "" #Why answer was invalid
        data["violated_car_presence"] = "" #Is there a violated car in the image?
        data["violated_car_plate"] = "" #Plate of the car

        split_answer = answer.upper().split()
        if len(split_answer) == 1:

            if split_answer[0] == "None":
                data["violated_car_presence"] = "NO"
            else: 
                data["violated_car_presence"] = "YES"
                data["violated_car_plate"] = split_answer[0]

        else: #any other case is an error
            data["error"] = True
            data["error_reason"] = "LLM answer is longer than 1 word"

        data["image"] = "" #remove the image as it is not needed

        return data

    
"""
In theory, this function should be a filter that discards data if
the plate does not start with a given signature. However, since we need
to compute performance and accuracy, we propagate all data to the sink and compute performances accordingly. 
"""
class ViolatedPlateFilter(FilterFunction):

    def __init__(self, partial_plate):
        self.partial_plate = partial_plate

    def filter(self, data):
        if data["violated_car_plate"] == "NONE" or data["violated_car_plate"] == "PLATE":
            return False
        return True #FilterFunction works with predicates. Return True for values that should be retained 

        """
        """

class MapAddMetrics(MapFunction):
    def map(self, data):


        result = {}

        result["Query"] = "red_light_violation_detection_framework"
        result["LLM"] = data["llm"] 

        result["Error"] = data["error"]
        result["Error_reason"] = data["error_reason"]

        result["Result"] = {"violated_plate": data["violated_car_plate"]}        
        result["Car Presence"] = data["violated_car_presence"]
        result["Ground Truth"] = data["annotation"]

        result["Sent"] = data["sent"]

        result["Frame Latency"] = time.time() - data["in"]
        result["LLM Latency"] = data["llm_time"]


        return result 

class ReduceWindowResults(ReduceFunction):

    def reduce(self, value1, value2):
        if LLM == "Test": #If we are debugging just output everything for inspection
            return {
                "Query": value1["Query"],
                "LLM": [*value1["LLM"], *value2["LLM"]],

                "Error": [*value1["Error"], *value2["Error"]],
                "Error_reason": [*value1["Error_reason"], *value2["Error_reason"]],

                "Ingested": [*value1["Ingested"], *value2["Ingested"]],
                "Result" : [*value1["Result"], *value2["Result"]],
                "Car Presence": [*value1["Car Presence"], *value2["Car Presence"]],
                "Ground Truth" : [*value1["Ground Truth"], *value2["Ground Truth"]],
                "Frame Latency": [*value1["Frame Latency"], *value2["Frame Latency"]],
                "LLM Latency" : [*value1["LLM Latency"], *value2["LLM Latency"]],
                "Frame ID": [*value1["Frame ID"], *value2["Frame ID"]]
            }
        else:
           return {
                "Query": value1["Query"],
                "Result" : [*value1["Result"], *value2["Result"]], #We will do the real "reduction" later when computing performances
                "Ground Truth" : [*value1["Ground Truth"], *value2["Ground Truth"]],
                "Ingested": [*value1["Ingested"], *value2["Ingested"]], #Ingestion time to help us compute the window latency
                "Frame Latency": [*value1["Frame Latency"], *value2["Frame Latency"]],
                "LLM Latency" : [*value1["LLM Latency"], *value2["LLM Latency"]],
            } 


class MapDistinctPlates(MapFunction):
    def map(self, data): 

        unique_plates = set()
        for dic in data["Result"]:
            unique_plates.add(dic["violated_plate"]) #already checks for uniqueness

        data["Result"] = list(unique_plates)
        return data   
###########################

env = StreamExecutionEnvironment.get_execution_environment()

#env.add_jars("file:///opt/flink/lib/flink-connector-kafka-3.4.0-1.20.jar", "file:///opt/flink/lib/kafka-clients-3.4.0.jar")

prompt_extraction = """
Analyze the image and follow these rules: If no car is visible, stop. If a car is visible, determine if the car is violating a red light, if yes return its license plate. For license plate: if any part of it is readable, return it as a string in capitals; if not readable, return the string "plate"; if there is no red light violation, return the string "None". Output exactly a single final string with the result from license plate analysis if a red light violation is given in the frame and no punctuation. Do not add any extra text or explanation. Examples of valid outputs (do not copy, take as an example): ABC1234; plate; None.
"""

car_plate_pattern= "ABC"

kafka_source = KafkaSource.builder()\
    .set_bootstrap_servers("localhost:9092")\
    .set_group_id("nam")\
    .set_topics("nam_bachelor_thesis")\
    .set_value_only_deserializer(SimpleStringSchema())\
    .build()

watermark_strategy = WatermarkStrategy.for_monotonous_timestamps().with_timestamp_assigner(lambda event, _ : ujson.loads(event)["timestamp"]) \
                                        .with_idleness(Time.seconds(5))

video_stream = env.from_source(kafka_source, watermark_strategy, "Kafka Source")

# DECODE STREAM ###
decoded_video_stream = video_stream.map(MapDecodeStream())

skipped_video_stream = decoded_video_stream.filter(FrameSkipper(SKIP_AMOUNT))

llm_answer_extract = skipped_video_stream.map(MapLLMExtraction(prompt_extraction))

filtered_stream = llm_answer_extract.filter(ViolatedPlateFilter(car_plate_pattern))

result_stream = filtered_stream.map(MapAddMetrics()) \
                                    .window_all(TumblingEventTimeWindows.of(Time.seconds(15))) \
                                    .reduce(ReduceWindowResults()) \
                                    .map(MapDistinctPlates())
                

kafka_sink = KafkaSink.builder() \
                      .set_bootstrap_servers("localhost:9092") \
                      .set_record_serializer(KafkaRecordSerializationSchema.builder()
                                                                           .set_topic("red_light_violation_detection_framework")
                                                                           .set_value_serialization_schema(SimpleStringSchema())
                                                                           .build()) \
                      .build()

result_stream.map(lambda x : ujson.dumps(x)).map(lambda x: x, Types.STRING()).sink_to(kafka_sink)

env.execute("red_light_violation_detection_framework")
