"""Optional ACK timestamp for legacy v1 queue schemas (writer helper only)."""
MAX_MS = 253402300799999
TABLE = "delivery_ack_marks"


def remember_ack(db, stream, device, timestamp_ms):
    if type(timestamp_ms) is not int or not 0 <= timestamp_ms <= MAX_MS:
        raise ValueError("invalid_ack_clock")
    db.execute(f"""CREATE TABLE IF NOT EXISTS {TABLE}(
      stream TEXT NOT NULL, device TEXT NOT NULL, last_ack_ms INTEGER NOT NULL
      CHECK(typeof(last_ack_ms)='integer' AND last_ack_ms BETWEEN 0 AND 253402300799999),
      PRIMARY KEY(stream,device))""")
    db.execute(f"""INSERT INTO {TABLE}(stream,device,last_ack_ms) VALUES(?,?,?)
      ON CONFLICT(stream,device) DO UPDATE SET last_ack_ms=max(last_ack_ms,excluded.last_ack_ms)""",
      (stream, device, timestamp_ms))
