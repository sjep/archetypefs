FROM rust:latest

RUN apt-get update && apt-get install -y \
    libfuse-dev \
    pkg-config \
    sqlite3 \
    psmisc
