import pytest

from fsspec_kafka import TransactionalProducer


@pytest.mark.parametrize(
    "options", [{"transactional_id": ""}, {"timeout": 0}, {"timeout": float("nan")}, {"max_batch_bytes": 0}, {"max_batch_messages": 0}]
)
def test_invalid_transaction_options_fail_before_connecting(options):
    args = dict(options)
    args.setdefault("transactional_id", "test")
    with pytest.raises(ValueError):
        TransactionalProducer({"bootstrap.servers": "127.0.0.1:1"}, **args)


def test_conflicting_transactional_id_is_rejected():
    with pytest.raises(ValueError, match="conflicting"):
        TransactionalProducer({"transactional.id": "other", "bootstrap.servers": "127.0.0.1:1"}, transactional_id="test")


def test_invalid_native_configuration_has_structured_error():
    with pytest.raises(ValueError) as error:
        TransactionalProducer({"not.a.kafka.setting": "invalid"}, transactional_id="test")
    assert vars(error.value)["kind"] == "invalid"
    assert vars(error.value)["retry_safe"] is False
