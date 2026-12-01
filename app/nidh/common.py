"""Shared database and queue helpers. Never use real child/health records."""
import os
import time
import pika
import psycopg

DB_HOSTS = os.getenv("DB_HOSTS", "yb1,yb2,yb3").split(",")
RABBIT_HOSTS = os.getenv("RABBIT_HOSTS", "rabbit1,rabbit2,rabbit3").split(",")
QUEUES = ["vaccination.p0", "vaccination.p1", "vaccination.p2"]


def db_connect():
    last_error = None
    for host in DB_HOSTS:
        try:
            return psycopg.connect(
                host=host.strip(), port=int(os.getenv("DB_PORT", "5433")),
                dbname=os.getenv("DB_NAME", "yugabyte"),
                user=os.getenv("DB_USER", "yugabyte"),
                connect_timeout=3, sslmode="disable", autocommit=False,
            )
        except psycopg.OperationalError as exc:
            last_error = exc
    raise RuntimeError(f"No YugabyteDB node available: {last_error}")


def rabbit_connect():
    last_error = None
    for host in RABBIT_HOSTS:
        try:
            params = pika.ConnectionParameters(
                host=host.strip(), port=5672,
                credentials=pika.PlainCredentials(
                    os.environ["RABBIT_USER"], os.environ["RABBIT_PASS"]
                ),
                heartbeat=30, blocked_connection_timeout=8,
                socket_timeout=4, connection_attempts=1, retry_delay=0,
            )
            return pika.BlockingConnection(params)
        except pika.exceptions.AMQPError as exc:
            last_error = exc
    raise RuntimeError(f"No RabbitMQ broker available: {last_error}")
