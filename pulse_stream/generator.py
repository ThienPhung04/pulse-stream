import random
import zlib

def events(count, seed=42, partitions=3):
    if count<0 or partitions<1: raise ValueError("Invalid event count or partitions")
    rng=random.Random(seed)
    offsets=[0]*partitions
    last=None
    for i in range(count):
        event={"event_id":f"evt-{i:09d}","merchant_id":f"m-{rng.randrange(20):03d}",
               "event_time":1700000000+i//10-rng.randrange(0,30),"amount_vnd":rng.randrange(1,1000)*1000,
               "status":"FAILED" if rng.random()<.12 else "SUCCESS"}
        if i and i%97==0: event=dict(last)
        elif i and i%151==0: event["amount_vnd"]=-1
        elif i and i%211==0: event["event_time"]-=600
        partition=zlib.crc32(event["merchant_id"].encode())%partitions
        offset=offsets[partition]; offsets[partition]+=1
        yield {"partition":partition,"offset":offset,"event":event}
        last=event
