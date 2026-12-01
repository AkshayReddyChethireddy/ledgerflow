from datetime import date

from ledgerflow import generate


def test_generator_is_deterministic(tmp_path):
    a = generate.generate_day(tmp_path / "a", date(2026, 12, 1), n_txns=50).read_text()
    b = generate.generate_day(tmp_path / "b", date(2026, 12, 1), n_txns=50).read_text()
    assert a == b


def test_generator_varies_by_day(tmp_path):
    a = generate.generate_day(tmp_path, date(2026, 12, 1), n_txns=50).read_text()
    b = generate.generate_day(tmp_path, date(2026, 12, 2), n_txns=50).read_text()
    assert a != b
