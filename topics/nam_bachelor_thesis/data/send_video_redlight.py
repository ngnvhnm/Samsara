
import cv2 as cv
import base64
import time
import ujson
import argparse

from kafka import KafkaProducer


import subprocess

parser=argparse.ArgumentParser()
parser.add_argument("--topic")
parser.add_argument("--fps")
args=parser.parse_args()

topic = args.topic
fps = int(args.fps)

producer = KafkaProducer(bootstrap_servers=['localhost:9092'])

video_path = "topics/nam_bachelor_thesis/data/cars_redlight/out_redlight"

def send_message(key, value):
    producer.send(
        topic=topic, 
        key=str(key).encode(), 
        value=value
    )

annotations = []

with open(f"{video_path}.csv", "r") as af:
    for line in af.readlines():
        annotations.append(line.rstrip().split(","))


cap = cv.VideoCapture(f"{video_path}.mp4")

frame_id = 0

while cap.isOpened(): 
    ret, frame = cap.read()

    if not ret:
        print("Can't receive frame (stream end?). Exiting ...")
        break

    _, buffer = cv.imencode('.jpg', frame)
    image_encoded = base64.b64encode(buffer)

    annotation = annotations[frame_id]

    send_message(
        frame_id,
        ujson.dumps({    
            "frame" : image_encoded.decode(),
            "violated_plate" : "NONE", # if have csv, then "annotation[0]"
            "sent" : time.time(),
            "timestamp" : time.time_ns() // 1_000_000
        }).encode()
    )
    
    frame_id += 1

    time.sleep(1/fps)

cap.release()

print(f"Sent {frame_id} frame(s) to topic {topic}.")
