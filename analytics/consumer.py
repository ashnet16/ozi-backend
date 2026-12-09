import json
import logging
import os
import time
from datetime import datetime, timezone

import psycopg2
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from psycopg2 import OperationalError
from table_queries import (
    TABLES,
    create_api_views,
    create_casts_table,
    create_comments_table,
    create_query_role,
    create_reactions_table,
    create_removed_messages_table,
    migrate_to_hash_key,
    primary_key_column,
)

from consumers.base import Consumer
from consumers.config import (
    ANALYTICS_TOPIC,
    BATCH_SIZE,
    EMBEDDER_TOPIC,
    FLUSH_INTERVAL_MS,
)
from consumers.utils import farcaster_ts_to_datetime, to_hex

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

# Why a message's ``removed`` entries were removed, by the type of the message
# that removed them. An add that displaces a message replaces it.
REMOVAL_REASONS = {
    "CAST_REMOVE": "cast_remove",
    "REACTION_REMOVE": "reaction_remove",
    "CAST_ADD": "replaced",
    "REACTION_ADD": "replaced",
}


class KafkaAnalyticsConsumer(Consumer):
    def __init__(
        self, topics=[ANALYTICS_TOPIC], group_id="ozi-analytics-consumer-group"
    ):
        super().__init__(
            end_point="kafka:29092", topics=topics, consumer_group=group_id
        )
        self.topics = topics
        self.consumer = KafkaConsumer(
            *self.topics,
            bootstrap_servers=[self.end_point],
            group_id=group_id,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            enable_auto_commit=True,
            auto_offset_reset="earliest",
            # Ends iteration after this long without a message, so buffers get written.
            consumer_timeout_ms=FLUSH_INTERVAL_MS,
        )

        self.cast_buffer, self.comment_buffer, self.reaction_buffer = [], [], []
        self.removal_buffer = []
        self.connect_to_db()
        self.ensure_tables_exist()

    def connect_to_db(self):
        while True:
            try:
                self.conn = psycopg2.connect(
                    dbname=os.getenv("POSTGRES_DB", "ozi"),
                    user=os.environ["POSTGRES_USER"],
                    password=os.environ["POSTGRES_PASSWORD"],
                    host=os.getenv("POSTGRES_HOST", "postgres"),
                    port=os.getenv("POSTGRES_PORT", "5432"),
                )
                self.conn.autocommit = True
                logger.info("Connected to PostgreSQL.")
                break
            except OperationalError as e:
                logger.error("PostgreSQL connection failed, retrying in 5s: %s", e)
                time.sleep(5)

    def ensure_tables_exist(self):
        try:
            with self.conn.cursor() as cur:
                cur.execute(create_casts_table())
                cur.execute(create_comments_table())
                cur.execute(create_reactions_table())
                # Tables created before rows were keyed on the message hash.
                for table in TABLES:
                    cur.execute(primary_key_column(), (table,))
                    row = cur.fetchone()
                    if row and row[0] == "id":
                        cur.execute(migrate_to_hash_key(table))
                        logger.info("Migrated %s to the message-hash key.", table)
                cur.execute(create_removed_messages_table())
                # After the table changes above, so the views have every column.
                cur.execute(create_api_views())
            logger.info("PostgreSQL tables ready.")
        except Exception as e:
            logger.error("Failed to ensure tables exist: %s", e)
        self.ensure_query_role()

    def ensure_query_role(self):
        """Create or update the read-only role the API runs generated SQL as."""
        role = os.getenv("OZI_QUERY_USER", "ozi_query")
        try:
            with self.conn.cursor() as cur:
                for statement in create_query_role(
                    role, os.getenv("OZI_QUERY_PASSWORD")
                ):
                    cur.execute(statement)
            logger.info("Query role %s ready.", role)
        except Exception as e:
            logger.error("Failed to ensure query role %s: %s", role, e)

    def process(self, msg):
        logger.info(f"[ANALYTICS] Received message: {json.dumps(msg)[:200]}...")
        try:
            event_type = msg.get("message_subtype")
            if event_type == "CAST_ADD":
                parent_cast = (
                    msg.get("raw", {})
                    .get("merge_message_body", {})
                    .get("message", {})
                    .get("data", {})
                    .get("cast_add_body", {})
                    .get("parent_cast_id")
                )
                if parent_cast:
                    self.comment_buffer.append(self.prepare_comment_record(msg))
                else:
                    self.cast_buffer.append(self.prepare_cast_record(msg))
            elif event_type == "REACTION_ADD":
                self.reaction_buffer.append(self.prepare_reaction_record(msg))
            elif event_type not in REMOVAL_REASONS:
                logger.warning(f"Unknown event_type: {event_type}")
            # Only casts and reactions: links and profile data aren't stored, and
            # every profile update displaces the one before it.
            if event_type in REMOVAL_REASONS:
                self.removal_buffer.extend(self.prepare_removal_records(msg))
        except Exception as e:
            logger.error(f"Failed to process message: {str(e)}")

    def prepare_removal_records(self, msg):
        """Rows for ``removed_messages``: one for each message this one removed.

        Snapchain lists them in the event's deleted messages, copied by the poller
        into ``removed``. A CAST_REMOVE also names its cast, which is recorded even
        if Snapchain had no copy of it. A REACTION_REMOVE that displaced nothing
        is recorded under its own hash (see create_removed_messages_table).
        """
        event_type = msg.get("message_subtype", "")
        reason = REMOVAL_REASONS[event_type]
        removed_by = to_hex(msg.get("message_hash", ""))
        fid = int(msg["fid"]) if msg.get("fid") is not None else None
        removed_at = farcaster_ts_to_datetime(msg.get("timestamp"))

        removed = {}  # hash -> (message_type, fid)
        if event_type == "CAST_REMOVE":
            target = to_hex(msg.get("cast_remove", {}).get("target_hash", ""))
            if target:
                removed[target] = ("CAST_ADD", fid)
        for m in msg.get("removed", []):
            h = to_hex(m.get("hash", ""))
            if h:
                removed[h] = (
                    m.get("message_type") or None,
                    int(m.get("fid") or 0) or fid,
                )
        if event_type == "REACTION_REMOVE" and not removed and removed_by:
            removed[removed_by] = ("REACTION_ADD", fid)

        return [
            (
                h,
                message_type,
                author,
                reason,
                removed_by,
                removed_at,
                datetime.now(timezone.utc),
            )
            for h, (message_type, author) in removed.items()
        ]

    def prepare_cast_record(self, msg):
        msg_raw = msg["raw"]
        msg_body = msg_raw["merge_message_body"]["message"]["data"]
        cast_info = msg.get("cast", {})
        ts = farcaster_ts_to_datetime(msg_body.get("timestamp"))
        return (
            int(msg_raw["id"]),
            msg.get("message_subtype", ""),
            int(msg["fid"]),
            ts,
            cast_info.get("text", ""),
            cast_info.get("language", ""),
            json.dumps(cast_info.get("embeds", [])),
            json.dumps(cast_info.get("mentions", [])),
            msg.get("message_hash", ""),
            to_hex(msg.get("message_hash", "")),
            datetime.now(timezone.utc),
        )

    def prepare_comment_record(self, msg):
        msg_raw = msg["raw"]
        msg_body = msg_raw["merge_message_body"]["message"]["data"]
        cast_add_body = msg_body.get("cast_add_body", {})
        ts = farcaster_ts_to_datetime(msg_body.get("timestamp"))
        parent_hash_b64 = cast_add_body.get("parent_cast_id", {}).get("hash", "")
        return (
            int(msg_raw["id"]),
            msg.get("message_subtype", ""),
            int(msg["fid"]),
            ts,
            int(cast_add_body.get("parent_cast_id", {}).get("fid", 0)),
            parent_hash_b64,
            to_hex(parent_hash_b64),
            cast_add_body.get("text", ""),
            msg.get("cast", {}).get("language", ""),
            json.dumps(msg.get("cast", {}).get("embeds", [])),
            msg.get("message_hash", ""),
            to_hex(msg.get("message_hash", "")),
            datetime.now(timezone.utc),
        )

    def prepare_reaction_record(self, msg):
        msg_raw = msg["raw"]
        msg_body = msg_raw["merge_message_body"]["message"]["data"]
        ts = farcaster_ts_to_datetime(msg_body.get("timestamp"))
        target_hash_b64 = msg["reaction"].get("target_hash", "")
        return (
            int(msg_raw["id"]),
            msg.get("message_subtype", ""),
            int(msg["fid"]),
            ts,
            msg["reaction"].get("type", ""),
            int(msg["reaction"].get("target_fid", 0)),
            target_hash_b64,
            to_hex(target_hash_b64),
            msg.get("message_hash", ""),
            to_hex(msg.get("message_hash", "")),
            datetime.now(timezone.utc),
        )

    def bulk_insert_casts(self):
        if not self.cast_buffer:
            return
        try:
            with self.conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO casts (id, msg_type, fid, msg_timestamp, text, lang, embeds, mentions, msg_hash, msg_hash_hex, idx_time)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (msg_hash_hex) DO NOTHING;
                """,
                    self.cast_buffer,
                )
            logger.info(f"Bulk inserted {len(self.cast_buffer)} casts.")
            self.cast_buffer = []
        except Exception as e:
            logger.error(f"Failed to insert casts (will retry): {str(e)}")

    def bulk_insert_comments(self):
        if not self.comment_buffer:
            return
        try:
            with self.conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO comments (id, msg_type, fid, msg_timestamp, parent_fid, parent_hash, parent_hash_hex, text, lang, embeds, msg_hash, msg_hash_hex, idx_time)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (msg_hash_hex) DO NOTHING;
                """,
                    self.comment_buffer,
                )
            logger.info(f"Bulk inserted {len(self.comment_buffer)} comments.")
            self.comment_buffer = []
        except Exception as e:
            logger.error(f"Failed to insert comments (will retry): {str(e)}")

    def bulk_insert_reactions(self):
        if not self.reaction_buffer:
            return
        try:
            with self.conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO reactions (id, msg_type, fid, msg_timestamp, reaction_type, target_fid, target_hash, target_hash_hex, msg_hash, msg_hash_hex, idx_time)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (msg_hash_hex) DO NOTHING;
                """,
                    self.reaction_buffer,
                )
            logger.info(f"Bulk inserted {len(self.reaction_buffer)} reactions.")
            self.reaction_buffer = []
        except Exception as e:
            logger.error(f"Failed to insert reactions (will retry): {str(e)}")

    def bulk_insert_removals(self):
        if not self.removal_buffer:
            return
        try:
            with self.conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO removed_messages (msg_hash_hex, message_type, fid, reason, removed_by_hash_hex, removed_at, idx_time)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (msg_hash_hex) DO NOTHING;
                """,
                    self.removal_buffer,
                )
            logger.info(f"Recorded {len(self.removal_buffer)} removed messages.")
            self.removal_buffer = []
        except Exception as e:
            logger.error(f"Failed to record removed messages (will retry): {str(e)}")

    def flush_buffers(self):
        self.bulk_insert_casts()
        self.bulk_insert_comments()
        self.bulk_insert_reactions()
        self.bulk_insert_removals()

    def buffers_full(self):
        return (
            len(self.cast_buffer) >= BATCH_SIZE
            or len(self.comment_buffer) >= BATCH_SIZE
            or len(self.reaction_buffer) >= BATCH_SIZE
            or len(self.removal_buffer) >= BATCH_SIZE
        )

    def consume(self, stop_when_idle=False):
        """Read the topics forever. Buffers are written when one reaches BATCH_SIZE,
        when FLUSH_INTERVAL_MS has passed since the last write, and when no message
        has arrived for FLUSH_INTERVAL_MS. With ``stop_when_idle``, return after
        that first quiet spell instead of waiting for more."""
        logger.info("Starting Kafka analytics consumer for topics: %s", self.topics)
        interval = FLUSH_INTERVAL_MS / 1000
        last_flush = time.monotonic()
        while True:
            for message in self.consumer:
                try:
                    self.process(message.value)
                    if self.buffers_full() or time.monotonic() - last_flush >= interval:
                        self.flush_buffers()
                        last_flush = time.monotonic()
                except OperationalError:
                    logger.warning("Lost PostgreSQL connection, reconnecting...")
                    self.connect_to_db()
                except KafkaError as e:
                    logger.error("Kafka error: %s", str(e))
                except Exception as e:
                    logger.error("Unexpected error: %s", str(e))
            # The topics have been quiet for FLUSH_INTERVAL_MS.
            self.flush_buffers()
            last_flush = time.monotonic()
            if stop_when_idle:
                return


if __name__ == "__main__":
    consumer = KafkaAnalyticsConsumer(topics=[ANALYTICS_TOPIC, EMBEDDER_TOPIC])
    consumer.consume()
