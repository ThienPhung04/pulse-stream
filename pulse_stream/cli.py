import argparse
import json
import time
from pathlib import Path
from .core import Processor,connect
from .generator import events

def main():
    parser=argparse.ArgumentParser(description="Event-time payment metrics")
    sub=parser.add_subparsers(dest="cmd",required=True)
    gen=sub.add_parser("generate"); gen.add_argument("--rows",type=int,default=10000); gen.add_argument("--output",default="work/events.jsonl")
    for command in ("run","report","consume"):
        s=sub.add_parser(command); s.add_argument("--db",default="work/stream.db"); s.add_argument("--output",default="work/report.json"); s.add_argument("--partitions",type=int); s.add_argument("--source-id")
        if command=="run": s.add_argument("--input",default="work/events.jsonl")
        if command=="consume": s.add_argument("--bootstrap",default="localhost:9092"); s.add_argument("--topic",default="payments"); s.add_argument("--group",default="pulse-local"); s.add_argument("--idle-seconds",type=float,default=5)
    pub=sub.add_parser("publish"); pub.add_argument("--input",default="work/events.jsonl"); pub.add_argument("--bootstrap",default="localhost:9092"); pub.add_argument("--topic",default="payments")
    a=parser.parse_args()
    if a.cmd=="generate":
        path=Path(a.output); path.parent.mkdir(parents=True,exist_ok=True)
        with path.open("w",encoding="utf-8") as f:
            for row in events(a.rows): f.write(json.dumps(row)+"\n")
        print(f"Generated {a.rows} records: {path}"); return
    if a.cmd=="publish":
        from .kafka_io import publish
        publish(a.input,a.bootstrap,a.topic); return
    start=time.perf_counter(); db=connect(a.db)
    try:
        identity=a.source_id or (f"kafka:{a.bootstrap}:{a.topic}" if a.cmd=="consume" else ("file:"+str(Path(a.input).resolve()) if a.cmd=="run" else "file:default"))
        if a.cmd=="report":
            binding=db.execute("SELECT identity FROM source_binding WHERE id=1").fetchone()
            if binding: identity=binding[0]
            config=db.execute("SELECT value FROM metadata WHERE key='expected_partitions'").fetchone()
            if config: a.partitions=config[0] or None
        processor=Processor(db,source_id=identity,expected_partitions=a.partitions or (3 if a.cmd in ("run","consume") else None))
        lag=None
        if a.cmd=="run":
            with open(a.input,encoding="utf-8") as f:
                batch=[]
                for line in f:
                    row=json.loads(line); batch.append((row["partition"],row["offset"],row["event"],None))
                    if len(batch)>=500: processor.process_batch(batch); batch.clear()
                if batch: processor.process_batch(batch)
        elif a.cmd=="consume":
            from .kafka_io import consume
            lag=consume(processor,a.bootstrap,a.topic,a.group,a.idle_seconds)
        report=processor.report();
        if lag is not None: report["consumer_lag"]=lag
        path=Path(a.output); path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps(report,indent=2),encoding="utf-8")
        print(json.dumps({"counters":report["counters"],"windows":len(report["windows"]),"seconds":round(time.perf_counter()-start,3),"report":str(path)}))
    finally: db.close()
