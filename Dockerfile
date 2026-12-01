# Reverb: self-hosted audiobook search, download and convert
FROM python:3.12-slim

# ffmpeg converts and chapters; aria2 handles torrents (it never seeds); unar opens rar/7z/zip archives
RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg aria2 unar \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY app.py .
COPY static/ static/

ENV PORT=8788
EXPOSE 8788
VOLUME ["/data/audiobooks", "/data/config"]

CMD ["python", "app.py"]
