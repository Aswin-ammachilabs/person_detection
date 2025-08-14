# Use an ARM-compatible base image for Raspberry Pi 3
FROM arm64v8/python:3.9-slim


# Set working directory
WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y \
    libopenjp2-7 \
    libtiff5 \
    libatlas-base-dev \
    libopenblas-dev \
    libopencv-dev \
    python3-opencv \
    && apt-get clean

# Copy requirements file
COPY requirements.txt .

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY . .

# Command to run (will be overridden in docker-compose.yml)
CMD ["python", "input_source.py"]