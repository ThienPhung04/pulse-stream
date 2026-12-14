import json
import time

def publish(path, bootstrap, topic):
    from confluent_kafka import Producer
    producer=Producer({"bootstrap.servers":bootstrap,"enable.idempotence":True})
    errors=[]
    def delivery(err,msg):
        if err: errors.append(str(err))
    with open(path,encoding="utf-8") as f:
        for line in f:
            e=json.loads(line)["event"]
            while True:
                try:
                    producer.produce(topic,key=e["merchant_id"],value=json.dumps(e),on_delivery=delivery); break
                except BufferError: producer.poll(.1)
            producer.poll(0)
    pending=producer.flush(30)
    if pending or errors: raise RuntimeError(f"Delivery failures: {pending} pending, {errors[:3]}")

def consume(processor,bootstrap,topic,group,idle_seconds,batch_size=200):
    from confluent_kafka import Consumer, TopicPartition
    if idle_seconds<=0 or batch_size<1: raise ValueError("Invalid consumer configuration")
    consumer=Consumer({"bootstrap.servers":bootstrap,"group.id":group,"auto.offset.reset":"earliest","enable.auto.commit":False,"enable.auto.offset.store":False})
    consumer.subscribe([topic]); deadline=time.monotonic()+idle_seconds
    try:
        while time.monotonic()<deadline:
            messages=consumer.consume(num_messages=batch_size,timeout=.5)
            if not messages: continue
            records=[]; latest={}
            for msg in messages:
                if msg.error(): raise RuntimeError(str(msg.error()))
                try: event=json.loads(msg.value())
                except (ValueError,TypeError): event={"malformed":True}
                records.append((msg.partition(),msg.offset(),event,int(time.time())))
                latest[msg.partition()]=max(latest.get(msg.partition(),-1),msg.offset())
            processor.process_batch(records)
            offsets=[TopicPartition(topic,p,o+1) for p,o in latest.items()]
            committed=consumer.commit(offsets=offsets,asynchronous=False)
            if committed and any(x.error for x in committed): raise RuntimeError("Kafka offset commit failed; replay is safe")
            deadline=time.monotonic()+idle_seconds
        lag={}
        for p in consumer.assignment():
            low,high=consumer.get_watermark_offsets(p,timeout=5)
            stored=processor.report()["offsets"].get(p.partition,low-1)
            lag[p.partition]=max(0,high-max(low,stored+1))
        return lag
    finally: consumer.close()
