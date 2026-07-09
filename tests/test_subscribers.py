"""
Тесты Stage 4: хранилище подписчиков bot/subscribers.py.
"""
import pytest


class TestSubscribers:
    def test_add_remove_load(self, tmp_path, monkeypatch):
        from bot import subscribers as s
        f = tmp_path / "subs.json"
        monkeypatch.setattr(s, "SUBSCRIBERS_FILE", f)

        assert s.load_subscribers() == []
        assert s.add_subscriber(10) is True
        assert s.add_subscriber(20) is True
        assert s.add_subscriber(10) is False  # уже подписан
        assert s.load_subscribers() == [10, 20]

        assert s.remove_subscriber(10) is True
        assert s.remove_subscriber(10) is False
        assert s.load_subscribers() == [20]

    def test_handles_corrupt_file(self, tmp_path, monkeypatch):
        from bot import subscribers as s
        f = tmp_path / "subs.json"
        f.write_text("not json {{{", encoding="utf-8")
        monkeypatch.setattr(s, "SUBSCRIBERS_FILE", f)
        assert s.load_subscribers() == []  # не падает

    def test_negative_group_id(self, tmp_path, monkeypatch):
        from bot import subscribers as s
        f = tmp_path / "subs.json"
        monkeypatch.setattr(s, "SUBSCRIBERS_FILE", f)
        assert s.add_subscriber(-1001234567890) is True
        assert s.load_subscribers() == [-1001234567890]

    def test_filters_non_int_entries(self, tmp_path, monkeypatch):
        from bot import subscribers as s
        f = tmp_path / "subs.json"
        f.write_text('["10", "abc", 20, null]', encoding="utf-8")
        monkeypatch.setattr(s, "SUBSCRIBERS_FILE", f)
        assert s.load_subscribers() == [10, 20]

    def test_save_dedupes(self, tmp_path, monkeypatch):
        from bot import subscribers as s
        f = tmp_path / "subs.json"
        monkeypatch.setattr(s, "SUBSCRIBERS_FILE", f)
        s.save_subscribers([10, 10, 20, 20])
        assert s.load_subscribers() == [10, 20]