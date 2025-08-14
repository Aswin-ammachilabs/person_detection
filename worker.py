import zmq
import msgpack
import json
import time
import random
import cv2
import numpy as np
import os
from ultralytics import YOLO
from datetime import datetime
from collections import deque

# Set up ZeroMQ
context = zmq.Context()
dealer = context.socket(zmq.DEALER)
worker_id = f"worker-{random.randint(1000, 9999)}".encode()
dealer.setsockopt(zmq.IDENTITY, worker_id)
dealer.setsockopt(zmq.SNDHWM, 100)
dealer.setsockopt(zmq.RCVHWM, 100)
dealer.connect("tcp://localhost:5557")

# Load YOLO with OpenVINO for faster inference
model_path = "yolov8n.pt"
model = YOLO(model_path)
try:
    model.export(format="openvino", imgsz=320)  # Export to OpenVINO
    model = YOLO("yolov8n_openvino_model/", task="detect")  # Load OpenVINO model
except Exception as e:
    print(f"⚠️ Failed to export/load OpenVINO model: {e}. Falling back to default.")
    model = YOLO(model_path)  # Fallback to original

# Initialize deque to store up to 20 images path
image_queue = deque(maxlen=20)

print(f"Worker {worker_id.decode()} started and connected to broker.")
dealer.send_multipart([b"", b"ready"])
print(f"Worker {worker_id.decode()} sent ready message.")

try:
    while True:
        try:
            empty, packed_metadata, frame_data = dealer.recv_multipart()
            print(f"Worker {worker_id.decode()} received work.")
            metadata = json.loads(msgpack.unpackb(packed_metadata, raw=False))
            print(f"Worker {worker_id.decode()} received: Camera {metadata['camera_id']} (ID: {metadata['message_id']}, Time: {metadata['timestamp']})")

            # Decode frame
            frame_array = np.frombuffer(frame_data, dtype=np.uint8)
            frame = cv2.imdecode(frame_array, cv2.IMREAD_COLOR)

            # Run YOLO
            results = model(frame, imgsz=320, conf=0.5)[0]
            detected_objects = []

            for box in results.boxes:
                cls_id = int(box.cls[0])
                label = results.names[cls_id]
                if label in ["person", "elephant"]:
                    detected_objects.append(label)
                    x1, y1, x2, y2 = map(int, box.xyxy[0])
                    cv2.rectangle(frame, (x1, y1), (x2, y2), (0, 255, 0), 2)
                    cv2.putText(frame, label, (x1, y1 - 10), cv2.FONT_HERSHEY_SIMPLEX, 0.9, (0, 255, 0), 2)

            # Save if detected
            annotated_frame = None
            if detected_objects:
                save_folder = "detections"
                os.makedirs(save_folder, exist_ok=True)
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                labels_str = '-'.join(set(detected_objects))
                filename = os.path.join(save_folder, f"{labels_str}_{timestamp}_{metadata['message_id']}.jpg")
                cv2.imwrite(filename, frame, [cv2.IMWRITE_JPEG_QUALITY, 80])
                with open(filename, 'ab') as f:
                    f.flush()
                print(f"Worker {worker_id.decode()} saved: {filename}")

                image_queue.append(filename)
                if len(image_queue) == image_queue.maxlen:
                    oldest_image = image_queue.popleft()
                    if os.path.exists(oldest_image):
                        os.remove(oldest_image)
                        print(f"Worker {worker_id.decode()} deleted oldest image: {oldest_image}")

                _, annotated_buffer = cv2.imencode(".jpg", frame, [cv2.IMWRITE_JPEG_QUALITY, 80])
                annotated_frame = annotated_buffer.tobytes()

            # Send reply
            reply = {
                "message_id": metadata["message_id"],
                "result": f"Detected Objects: {', '.join(detected_objects) if detected_objects else 'none'}"
            }
            if annotated_frame:
                reply["annotated_frame"] = annotated_frame
            packed_reply = msgpack.packb(reply)
            dealer.send_multipart([b"", packed_reply])
            print(f"Worker {worker_id.decode()} sent reply: {reply['result']}")

            dealer.send_multipart([b"", b"ready"])
            print(f"Worker {worker_id.decode()} sent ready message.")

        except msgpack.exceptions.ExtraData:
            print(f"Worker {worker_id.decode()} received invalid MessagePack data")

except KeyboardInterrupt:
    print(f"\nStopping worker {worker_id.decode()}...")
finally:
    dealer.close()
    context.term()