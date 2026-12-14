import pytest
from pulse_stream.core import connect,Processor
from pulse_stream.generator import events

@pytest.fixture
def proc(tmp_path):
    db=connect(tmp_path/"a.db"); yield Processor(db); db.close()

def e(id="a",ts=120,amount=100,status="SUCCESS"):
    return dict(event_id=id,merchant_id="m",event_time=ts,amount_vnd=amount,status=status)

def test_aggregate(proc):
    assert proc.process(0,0,e())=="accepted"
    assert proc.process(0,1,e("b",121,200,"FAILED"))=="accepted"
    w=proc.report()["windows"][0]; assert (w["count"],w["success_count"],w["amount_vnd"])==(2,1,100)
def test_replay(proc):
    proc.process(0,0,e()); assert proc.process(0,0,e())=="replay"; assert proc.report()["counters"]=={"accepted":1}
def test_duplicate_across_partitions(proc):
    proc.process(0,0,e()); assert proc.process(1,0,e())=="duplicate"
def test_conflict(proc):
    proc.process(0,0,e()); assert proc.process(0,1,e(amount=200))=="conflict"
def test_late(proc):
    proc.process(0,0,e(ts=600)); assert proc.process(0,1,e("b",120))=="late"
def test_out_of_order_open_window(proc):
    proc.process(0,0,e(ts=600)); assert proc.process(0,1,e("b",500))=="accepted"
def test_closed_window(proc):
    proc.process(0,0,e(ts=120)); proc.process(0,1,e("b",600)); assert proc.report()["windows"][0]["closed"]
@pytest.mark.parametrize("event,reason",[(e(amount=-1),"invalid_amount"),(e(amount=True),"invalid_amount"),(e(status="PENDING"),"invalid_status"),(None,"invalid_payload")])
def test_invalid(proc,event,reason):
    assert proc.process(0,0,event)==reason; assert proc.db.execute("SELECT reason FROM rejects").fetchone()[0]==reason
def test_config_mismatch(proc):
    with pytest.raises(ValueError): Processor(proc.db,30)
def test_transaction_rolls_back(proc):
    proc.db.execute("CREATE TRIGGER fail BEFORE INSERT ON offsets BEGIN SELECT RAISE(ABORT,'failure'); END")
    with pytest.raises(Exception): proc.process(0,0,e())
    assert proc.report()["windows"]==[]; assert proc.report()["counters"]=={}
def test_generator_replay(proc):
    rows=list(events(1000)); assert rows==list(events(1000))
    for r in rows: proc.process(r["partition"],r["offset"],r["event"])
    before=proc.report()
    for r in rows: proc.process(r["partition"],r["offset"],r["event"])
    assert before==proc.report(); assert sum(before["counters"].values())==1000
