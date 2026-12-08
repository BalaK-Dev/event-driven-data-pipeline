import json, sqlite3, os
from confluent_kafka import Consumer
def apply(db,event):
    with db:
        cur=db.execute("INSERT OR IGNORE INTO seen VALUES (?)",(event["id"],))
        if cur.rowcount:
            db.execute("INSERT INTO counts VALUES (?,1) ON CONFLICT(kind) DO UPDATE SET total=total+1",(event["kind"],))
def setup(db):
    db.execute("CREATE TABLE IF NOT EXISTS seen(id TEXT PRIMARY KEY)")
    db.execute("CREATE TABLE IF NOT EXISTS counts(kind TEXT PRIMARY KEY,total INTEGER)")
def main():
    db=sqlite3.connect("events.db")
    setup(db)
    c=Consumer({"bootstrap.servers":os.getenv("KAFKA_BOOTSTRAP","localhost:9092"),"group.id":"aggregator","auto.offset.reset":"earliest","enable.auto.commit":False})
    c.subscribe(["events"])
    try:
        while True:
            msg=c.poll(1)
            if msg is None: continue
            if msg.error(): raise RuntimeError(msg.error())
            apply(db,json.loads(msg.value()))
            c.commit(message=msg,asynchronous=False)
    finally:
        c.close()
        db.close()
if __name__=="__main__":main()
