import zmq
import msgpack
import json
import time

# Set up ZeroMQ context
context = zmq.Context()
context.setsockopt(zmq.MAX_SOCKETS, 1000)  # Increase socket limit

# PULL socket for receiving messages from input source
pull = context.socket(zmq.PULL)
pull.setsockopt(zmq.RCVHWM, 100)  # Increase high-water mark
pull.bind("tcp://*:5556")  # Bind to port 5556 for input source

# ROUTER socket for workers
router = context.socket(zmq.ROUTER)
router.setsockopt(zmq.SNDHWM, 100)
router.setsockopt(zmq.RCVHWM, 100)
router.bind("tcp://*:5557")  # Bind to port 5557 for workers

# PUSH socket to forward replies to input source
push = context.socket(zmq.PUSH)
push.setsockopt(zmq.SNDHWM, 100)
push.connect("tcp://localhost:5558")  # Connect to input source's PULL socket

print("Detection Broker started. PULL socket on port 5556, ROUTER socket on port 5557, PUSH socket to 5558...")

# Lists and dictionaries
camera_data = []  # Store incoming frame messages
ready_workers = []  # Track ready workers
busy_workers = {}  # Track busy workers (worker_address -> message_id)
message_index = 0  # Track which message to send next

# Poller to handle both sockets
poller = zmq.Poller()
poller.register(pull, zmq.POLLIN)
poller.register(router, zmq.POLLIN)

try:
    while True:
        # Poll for messages (non-blocking, tight 10ms timeout for low lag)
        events = dict(poller.poll(10))

        # Check for messages from input source
        if pull in events:
            metadata, frame_data = pull.recv_multipart()
            metadata = json.loads(metadata.decode())
            camera_data.append({"metadata": metadata, "frame_data": frame_data})
            print(f"Received from input source: Camera {metadata['camera_id']} (ID: {metadata['message_id']}, Time: {metadata['timestamp']})")

        # Check for messages from workers
        if router in events:
            worker_address, empty, message = router.recv_multipart()
            print(f"Received message from worker {worker_address.hex()} ({worker_address.decode()}): {message}")
            if message == b"ready":
                if worker_address not in ready_workers and worker_address not in busy_workers:
                    ready_workers.append(worker_address)
                    print(f"Worker {worker_address.hex()} ({worker_address.decode()}) is ready. Total ready workers: {len(ready_workers)}")
            else:
                try:
                    reply = msgpack.unpackb(message, raw=False)
                    print(f"Received reply from worker {worker_address.hex()} ({worker_address.decode()}): {reply['result']}")
                    # Forward reply to input source
                    push.send(msgpack.packb(reply))
                    if worker_address in busy_workers:
                        del busy_workers[worker_address]
                    if worker_address not in ready_workers:
                        ready_workers.append(worker_address)
                        print(f"Worker {worker_address.hex()} ({worker_address.decode()}) is ready again. Total ready workers: {len(ready_workers)}")
                except msgpack.exceptions.ExtraData:
                    print(f"Error: Invalid reply from worker {worker_address.hex()} ({worker_address.decode()}): {message}")

        # Send tasks to available workers in parallel
        if len(ready_workers) > 0 and message_index < len(camera_data):
            tasks_to_send = min(len(ready_workers), len(camera_data) - message_index)
            for _ in range(tasks_to_send):
                work = camera_data[message_index]
                packed_metadata = msgpack.packb(json.dumps(work["metadata"]))
                worker_address = ready_workers.pop(0)
                busy_workers[worker_address] = work["metadata"]["message_id"]
                router.send_multipart([worker_address, b"", packed_metadata, work["frame_data"]])
                print(f"Sent work to worker {worker_address.hex()} ({worker_address.decode()}): Camera {work['metadata']['camera_id']} (ID: {work['metadata']['message_id']}, Time: {work['metadata']['timestamp']})")
                message_index += 1
        elif message_index >= len(camera_data) and not busy_workers and len(camera_data) > 0:
            print("All camera data processed. Waiting for input source to send more frames...")
        elif message_index >= len(camera_data):
            print(f"All received camera data sent. Waiting for {len(busy_workers)} remaining replies...")
        else:
            print(f"Waiting for workers or more camera data. Ready workers: {len(ready_workers)}, Messages received: {len(camera_data)}")

except KeyboardInterrupt:
    print("\nStopping broker...")
finally:
    pull.close()
    router.close()
    push.close()
    context.term()