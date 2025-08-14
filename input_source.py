import zmq
import cv2
import time
import json
import os
import glob
import base64
from datetime import datetime
from collections import deque, Counter
import telegram
import asyncio
import threading
from telegram.ext import Application, CommandHandler
import msgpack
import traceback

# ================= TELEGRAM BOT =================
TELEGRAM_BOT_TOKEN = "8240057493:AAFSWU8jPyx_DpLvGbHU30yPPnH5bkpyAzU"
TELEGRAM_CHAT_ID = "-1002862896565"

bot = telegram.Bot(token=TELEGRAM_BOT_TOKEN, request=telegram.request.HTTPXRequest(
    connection_pool_size=30,
    pool_timeout=20.0,
))

# Telegram application for command handling
application = Application.builder().token(TELEGRAM_BOT_TOKEN).build()

# Global variable to store latest frame (for /capture command)
latest_frame = None

# ---------------- Command handler for /capture ----------------
async def capture_command(update, context):
    chat_id = str(update.effective_chat.id)
    print(f"Received /capture command from chat ID: {chat_id}")
    if chat_id != TELEGRAM_CHAT_ID:
        print(f"Ignoring /capture from chat ID {chat_id}, expected {TELEGRAM_CHAT_ID}")
        await update.message.reply_text(f"⚠️ This bot only responds to /capture in the designated group.")
        return
    global latest_frame
    try:
        if latest_frame is None or latest_frame.size == 0:
            print("No valid frame available for /capture")
            await update.message.reply_text("⚠️ No frame available to capture. Try again later.")
            return
        _, buffer = cv2.imencode(".jpg", latest_frame, [cv2.IMWRITE_JPEG_QUALITY, 80])
        frame_data = buffer.tobytes()
        caption = f"📸 Captured image at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
        print(f"Queueing /capture image for Telegram: {caption}")
        telegram_loop.call_soon_threadsafe(
            telegram_queue.put_nowait,
            {
                'type': 'capture',
                'frame_data': frame_data,
                'caption': caption
            }
        )
        await update.message.reply_text("📸 Capture request received, sending image...")
    except Exception as e:
        print(f"Error in capture_command: {e}")
        traceback.print_exc()
        await update.message.reply_text(f"⚠️ Failed to capture image: {e}")

# Add command handler
application.add_handler(CommandHandler("capture", capture_command))

# ================= ZEROMQ SETUP =================
context = zmq.Context()
push = context.socket(zmq.PUSH)
push.setsockopt(zmq.SNDHWM, 100)
push.connect("tcp://localhost:5556")

pull = context.socket(zmq.PULL)
pull.setsockopt(zmq.RCVHWM, 100)
pull.bind("tcp://*:5558")

# ================= CAMERA SETUP =================
rtsp_url = "rtsp://admin:admin123@192.168.1.240:554/cam/realmonitor?channel=1&subtype=0"
cap = cv2.VideoCapture(rtsp_url)
if not cap.isOpened():
    print("❌ Can't connect to camera.")

# Store results from last 5 frames
results = deque(maxlen=5)
pending = {}

# Detection folder
DETECTION_FOLDER = "detections"
os.makedirs(DETECTION_FOLDER, exist_ok=True)

# ---------------- Folder cleanup ----------------
def cleanup_detection_folder():
    files = sorted(glob.glob(os.path.join(DETECTION_FOLDER, "*.jpg")), key=os.path.getmtime)
    if len(files) > 25:
        for f in files[:-25]:
            try:
                os.remove(f)
            except Exception:
                pass

# ---------------- Telegram functions ----------------
def normalize_annotated_frame(annotated):
    if annotated is None:
        return None
    if isinstance(annotated, (bytes, bytearray)):
        return bytes(annotated)
    if isinstance(annotated, str):
        try:
            return base64.b64decode(annotated)
        except Exception:
            return None
    return None

async def send_telegram_alert(metadata, detected_objects, annotated_frame=None, custom_msg=None):
    caption = custom_msg if custom_msg else f"🚨 {', '.join(set(detected_objects))} detected! Camera {metadata.get('camera_id', 'CAM1')} (Time: {metadata.get('timestamp', 'unknown')})"
    if annotated_frame:
        await bot.send_photo(chat_id=TELEGRAM_CHAT_ID, photo=annotated_frame, caption=caption)
    else:
        await bot.send_message(chat_id=TELEGRAM_CHAT_ID, text=caption)

async def send_telegram_alive():
    caption = f"✅ System alive at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
    await bot.send_message(chat_id=TELEGRAM_CHAT_ID, text=caption)

async def send_telegram_capture(frame_data, caption):
    await bot.send_photo(chat_id=TELEGRAM_CHAT_ID, photo=frame_data, caption=caption)

# Telegram worker: single consumer that handles retries and rate limits
async def telegram_worker():
    while True:
        task = await telegram_queue.get()
        try:
            if task['type'] == 'alert':
                annotated = normalize_annotated_frame(task.get('annotated_frame'))
                await _send_with_retries(lambda: send_telegram_alert(task['metadata'], task['objects'], annotated, task.get('custom_msg')))
            elif task['type'] == 'alive':
                await _send_with_retries(send_telegram_alive)
            elif task['type'] == 'capture':
                await _send_with_retries(lambda: send_telegram_capture(task['frame_data'], task['caption']))
        except Exception as e:
            print(f"⚠️ Exception in telegram_worker while handling task: {e}")
            traceback.print_exc()
        finally:
            telegram_queue.task_done()

async def _send_with_retries(send_coro_fn, max_retries=3):
    attempt = 0
    backoff = 1.0
    while True:
        try:
            if callable(send_coro_fn):
                coro = send_coro_fn()
            else:
                coro = send_coro_fn
            await coro
            return
        except telegram.error.RetryAfter as ra:
            wait = getattr(ra, 'retry_after', None) or 5
            print(f"⚠️ Telegram RetryAfter: sleeping {wait} seconds before retry")
            await asyncio.sleep(wait)
            continue
        except (telegram.error.TimedOut, telegram.error.NetworkError, asyncio.TimeoutError) as e:
            attempt += 1
            if attempt > max_retries:
                print(f"⚠️ Telegram send failed after {max_retries} attempts: {e}")
                traceback.print_exc()
                return
            sleep_t = backoff
            backoff *= 2
            print(f"⚠️ Telegram send timed out/network error. Retrying in {sleep_t}s (attempt {attempt})")
            await asyncio.sleep(sleep_t)
            continue
        except Exception as e:
            print(f"⚠️ Unhandled exception during Telegram send: {e}")
            traceback.print_exc()
            return

# Setup Telegram event loop and queue
telegram_loop = asyncio.new_event_loop()
telegram_queue = asyncio.Queue()

def run_telegram_loop():
    asyncio.set_event_loop(telegram_loop)
    telegram_loop.run_forever()

# Start Telegram loop and worker
threading.Thread(target=run_telegram_loop, daemon=True).start()
asyncio.run_coroutine_threadsafe(telegram_worker(), telegram_loop)

# Start Telegram bot polling in a separate async loop
def run_polling():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    application.run_polling()

threading.Thread(target=run_polling, daemon=True).start()

print("✅ Camera started... Person detect/leave + Alive every 1 hr + /capture command")

# ---------- Robustness settings ----------
NO_FRAME_RECONNECT_THRESHOLD = 8
LEAVE_TIMEOUT = 5.0
ALERT_THROTTLE = 2.0
ALIVE_INTERVAL = 3600
MAX_TELEGRAM_QUEUE = 6
# -----------------------------------------

try:
    message_id = 1
    poller = zmq.Poller()
    poller.register(pull, zmq.POLLIN)
    last_capture_time = 0
    capture_interval = 1.0
    detected = False
    person_present = False
    last_alive_time = 0
    last_send_time = 0
    last_seen_person_time = 0
    consec_no_frame = 0

    while True:
        current_time = time.time()

        # ----------------- Check replies -----------------
        events = dict(poller.poll(10))
        if pull in events:
            try:
                raw = pull.recv()
                reply_data = msgpack.unpackb(raw, raw=False)
                reply_id = reply_data.get("message_id")
                reply_result = reply_data.get("result", "")

                detected_objs = reply_result.split("Detected Objects: ")[1].split(", ") if "Detected Objects: " in reply_result else ["none"]
                objects = [obj for obj in detected_objs if obj != "none"]
                results.append(objects)

                print(f"📩 Reply {reply_id}: {reply_result}")

                if any(obj in objects for obj in ["person", "elephant"]):
                    detected = True
                    capture_interval = 1.0
                    last_seen_person_time = current_time

                    if (not person_present or (current_time - last_send_time >= ALERT_THROTTLE)) and telegram_queue.qsize() < MAX_TELEGRAM_QUEUE:
                        person_present = True
                        metadata = pending.get(reply_id, {}).get("metadata", {"camera_id":"CAM1","timestamp":datetime.now().strftime("%Y-%m-%d %H:%M:%S")})
                        annotated_frame = reply_data.get("annotated_frame")
                        telegram_loop.call_soon_threadsafe(
                            telegram_queue.put_nowait,
                            {
                                'type': 'alert',
                                'metadata': metadata,
                                'objects': objects,
                                'annotated_frame': annotated_frame,
                                'custom_msg': f"🚨 {' & '.join(objects)} detected at {metadata.get('timestamp')}"
                            }
                        )
                        last_send_time = current_time
                    else:
                        if telegram_queue.qsize() >= MAX_TELEGRAM_QUEUE:
                            print("⚠️ Telegram queue full, skipping queueing this alert to prevent flood")
                else:
                    detected = False
                    capture_interval = 1.0

                if len(results) == 5:
                    all_objects = [obj for frame_objs in results for obj in frame_objs]
                    object_counts = Counter(all_objects)
                    if object_counts.get("elephant", 0) >= 3:
                        print(f"🐘 Elephant detected!")
                    else:
                        print(f"No elephant confirmed.")

                if reply_id in pending:
                    try:
                        del pending[reply_id]
                    except Exception:
                        pass

            except Exception as e:
                print(f"⚠️ Error processing reply: {e}")
                traceback.print_exc()

        # ----------------- Person left detection by timeout -----------------
        if person_present and (current_time - last_seen_person_time >= LEAVE_TIMEOUT):
            if (current_time - last_send_time) >= ALERT_THROTTLE and telegram_queue.qsize() < MAX_TELEGRAM_QUEUE:
                fallback_meta = {"camera_id":"CAM1","timestamp":datetime.now().strftime("%Y-%m-%d %H:%M:%S")}
                telegram_loop.call_soon_threadsafe(
                    telegram_queue.put_nowait,
                    {
                        'type': 'alert',
                        'metadata': fallback_meta,
                        'objects': [],
                        'annotated_frame': None,
                        'custom_msg': f"ℹ️ Person/Elephant left at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
                    }
                )
                last_send_time = current_time
            elif telegram_queue.qsize() >= MAX_TELEGRAM_QUEUE:
                print("⚠️ Telegram queue full, skipping left-message to prevent flood")
            person_present = False
            capture_interval = 11.0

        # ----------------- Send alive every hour -----------------
        if current_time - last_alive_time >= ALIVE_INTERVAL and telegram_queue.qsize() < MAX_TELEGRAM_QUEUE:
            telegram_loop.call_soon_threadsafe(telegram_queue.put_nowait, {'type': 'alive'})
            last_alive_time = current_time
        elif telegram_queue.qsize() >= MAX_TELEGRAM_QUEUE:
            pass

        # ----------------- Capture at set interval -----------------
        if current_time - last_capture_time >= capture_interval:
            try:
                for _ in range(20):
                    try:
                        cap.grab()
                    except Exception:
                        pass
                ret, frame = cap.retrieve()
                if not ret:
                    ret, frame = cap.read()
                if not ret:
                    consec_no_frame += 1
                    print("⚠️ No frame")
                    time.sleep(0.1)
                    if consec_no_frame >= NO_FRAME_RECONNECT_THRESHOLD:
                        print("⚠️ Tried to read frames many times. Attempting to reconnect camera...")
                        try:
                            cap.release()
                        except Exception:
                            pass
                        time.sleep(1.0)
                        cap = cv2.VideoCapture(rtsp_url)
                        if cap.isOpened():
                            print("✅ Camera reconnected.")
                            consec_no_frame = 0
                        else:
                            print("❌ Reconnect failed, will retry...")
                    continue
                consec_no_frame = 0

                last_capture_time = current_time
                latest_frame = frame.copy()

                img_path = os.path.join(DETECTION_FOLDER, f"{message_id}.jpg")
                try:
                    cv2.imwrite(img_path, frame, [cv2.IMWRITE_JPEG_QUALITY, 80])
                except Exception:
                    pass
                cleanup_detection_folder()

                _, buffer = cv2.imencode(".jpg", frame, [cv2.IMWRITE_JPEG_QUALITY, 80])
                frame_data = buffer.tobytes()

                metadata = {
                    "camera_id": "CAM1",
                    "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "message_id": message_id
                }
                pending[message_id] = {"metadata": metadata}
                try:
                    push.send_multipart([json.dumps(metadata).encode(), frame_data])
                    print(f"📤 Sent frame {message_id} at {metadata['timestamp']}")
                except Exception as e:
                    print(f"⚠️ Failed to send frame to broker: {e}")
                    traceback.print_exc()

                message_id += 1

            except Exception as e:
                print(f"⚠️ Error during capture/send: {e}")
                traceback.print_exc()

        time.sleep(0.005)

except KeyboardInterrupt:
    print("\n🛑 Stopping camera...")
finally:
    try:
        cap.release()
    except:
        pass
    push.close()
    pull.close()
    telegram_loop.call_soon_threadsafe(telegram_loop.stop)
    telegram_loop.run_until_complete(telegram_loop.shutdown_asyncgens())
    telegram_loop.close()
    context.term()