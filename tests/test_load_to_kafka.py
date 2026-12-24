import sys

import pytest
from confluent_kafka import KafkaError

import load_to_kafka
from fakes import FakeAdminClient, FakeBroker, FakeProducer

GOLD = "proxy.yahoo.klines.gold.1d"
AAPL = "proxy.yahoo.klines.aapl.1d"
HEADER = "open_time,open,high,low,close,volume,close_time\n"


def write_csv(directory, coin, bars):
    day = 86_400_000
    rows = "".join(
        f"{1_700_000_000_000 + i * day},1,2,0.5,1.5,10,{1_700_000_000_000 + (i + 1) * day - 1}\n"
        for i in range(bars)
    )
    (directory / f"{coin}_1d.csv").write_text(HEADER + rows)


@pytest.fixture
def run_main(tmp_path, monkeypatch):
    """Run the CLI entry point over the CSVs in tmp_path, against fake clients."""

    def run(producer, admin_client, *extra_args):
        monkeypatch.setattr(load_to_kafka, "Producer", lambda conf: producer)
        monkeypatch.setattr(load_to_kafka, "AdminClient", lambda conf: admin_client)
        monkeypatch.setattr(load_to_kafka, "register_schema", lambda url, topic: 1)
        monkeypatch.setattr(sys, "argv",
                            ["load_to_kafka.py", "--input", str(tmp_path), *extra_args])
        try:
            load_to_kafka.main()
        except SystemExit as e:
            return e.code
        return 0

    return run


def test_records_are_keyed_by_uppercase_symbol(tmp_path, run_main):
    broker = FakeBroker()
    producer = FakeProducer(broker)
    write_csv(tmp_path, "GOLD", 3)

    assert run_main(producer, FakeAdminClient(broker)) == 0

    assert [m.key for m in producer.messages] == ["GOLD"] * 3


def test_failed_deliveries_are_counted_and_exit_non_zero(tmp_path, run_main, capsys):
    broker = FakeBroker()
    producer = FakeProducer(broker, fail_at={1})
    write_csv(tmp_path, "AAPL", 3)
    write_csv(tmp_path, "GOLD", 2)

    assert run_main(producer, FakeAdminClient(broker)) == 1

    lines = capsys.readouterr().out.splitlines()
    assert any(AAPL in line and "2 delivered" in line and "1 failed" in line for line in lines)
    assert any(GOLD in line and "2 delivered" in line and "0 failed" in line for line in lines)
    assert "Total: 4 records delivered, 1 failed, 0 undelivered" in lines


def test_messages_left_after_flush_exit_non_zero(tmp_path, run_main, capsys):
    broker = FakeBroker()
    producer = FakeProducer(broker, stuck_at={2})
    write_csv(tmp_path, "GOLD", 3)

    assert run_main(producer, FakeAdminClient(broker)) == 1

    assert "Total: 2 records delivered, 0 failed, 1 undelivered" in capsys.readouterr().out


def test_rerun_clears_the_topic_before_producing(tmp_path, run_main, capsys):
    broker = FakeBroker()
    broker.topics[GOLD] = [[2, 7]]
    write_csv(tmp_path, "GOLD", 3)

    assert run_main(FakeProducer(broker), FakeAdminClient(broker)) == 0

    assert broker.events[0] == ("delete", GOLD, 0, 7)
    assert broker.topics[GOLD] == [[7, 10]]
    assert f"Cleared 5 records from {GOLD}" in capsys.readouterr().out


def test_new_topic_reports_nothing_cleared(tmp_path, run_main, capsys):
    broker = FakeBroker()
    write_csv(tmp_path, "GOLD", 3)

    assert run_main(FakeProducer(broker), FakeAdminClient(broker)) == 0

    assert not [e for e in broker.events if e[0] == "delete"]
    assert f"Cleared 0 records from {GOLD}" in capsys.readouterr().out


def test_append_keeps_existing_records(tmp_path, run_main):
    broker = FakeBroker()
    broker.topics[GOLD] = [[0, 7]]
    write_csv(tmp_path, "GOLD", 3)

    assert run_main(FakeProducer(broker), FakeAdminClient(broker), "--append") == 0

    assert broker.topics[GOLD] == [[0, 10]]


def test_failed_delete_produces_nothing_and_exits_non_zero(tmp_path, run_main):
    broker = FakeBroker()
    broker.topics[GOLD] = [[0, 7]]
    producer = FakeProducer(broker)
    admin_client = FakeAdminClient(broker, delete_error=KafkaError(KafkaError.POLICY_VIOLATION))
    write_csv(tmp_path, "GOLD", 3)

    assert run_main(producer, admin_client) not in (0, None)

    assert producer.messages == []


@pytest.mark.parametrize("content", [HEADER, "open_time,open\n1700000000000,1\n"],
                         ids=["no rows", "missing columns"])
def test_unloadable_csv_does_not_clear_the_topic(tmp_path, run_main, content):
    broker = FakeBroker()
    broker.topics[GOLD] = [[0, 7]]
    (tmp_path / "GOLD_1d.csv").write_text(content)

    try:
        run_main(FakeProducer(broker), FakeAdminClient(broker))
    except KeyError:
        pass

    assert broker.topics[GOLD] == [[0, 7]]


@pytest.mark.parametrize("coins, loaded", [(["NOPE"], 0), (["xyz:GOLD", "NOPE"], 2)],
                         ids=["none match", "some match"])
def test_coins_without_a_csv_exit_non_zero(tmp_path, run_main, coins, loaded):
    broker = FakeBroker()
    producer = FakeProducer(broker)
    write_csv(tmp_path, "GOLD", 2)

    code = run_main(producer, FakeAdminClient(broker), "--coins", *coins)

    assert code not in (0, None)
    assert "NOPE" in str(code)
    assert "GOLD" not in str(code)
    assert len(producer.messages) == loaded


def test_purge_deletes_each_partition_up_to_its_end_offset():
    broker = FakeBroker()
    broker.topics[GOLD] = [[2, 7], [4, 4], [0, 3]]

    assert load_to_kafka.purge_topic(FakeAdminClient(broker), GOLD) == 8

    assert broker.events == [("delete", GOLD, 0, 7), ("delete", GOLD, 2, 3)]
    assert broker.topics[GOLD] == [[7, 7], [4, 4], [3, 3]]
