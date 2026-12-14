import pytest
from pulse_stream.core import connect, Processor


def event(id, ts):
    return dict(event_id=id,merchant_id="m",event_time=ts,amount_vnd=100,status="SUCCESS")


def test_future_event_cannot_poison_watermark(tmp_path):
    p=Processor(connect(tmp_path/"s.db"))
    assert p.process(0,0,event("a",1000),1000)=="accepted"
    assert p.process(0,1,event("bad",253402300799),1000)=="future_event"
    assert p.process(0,2,event("b",1001),1001)=="accepted"


def test_slow_partition_holds_watermark(tmp_path):
    p=Processor(connect(tmp_path/"s.db"),expected_partitions=2)
    p.process(0,0,event("a",1000),1000)
    assert p.report()["watermark"] is None
    p.process(1,0,event("b",100),1000)
    assert p.report()["watermark"]==-20
    assert p.process(1,1,event("c",120),1000)=="accepted"


def test_batch_rollback_and_restart(tmp_path):
    db=connect(tmp_path/"s.db"); p=Processor(db)
    with pytest.raises(ValueError): p.process_batch([(0,0,event("a",100),100),(-1,1,event("b",100),100)])
    assert p.report()["counters"]=={}
    p.process(0,0,event("a",100),100); db.close()
    p=Processor(connect(tmp_path/"s.db")); assert p.process(0,0,event("a",100),100)=="replay"
    with pytest.raises(ValueError): Processor(p.db,source_id="kafka:other")
