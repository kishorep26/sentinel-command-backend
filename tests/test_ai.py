"""LLM classification: parses Groq JSON-mode output and falls back to keywords on failure."""
from types import SimpleNamespace
from unittest.mock import patch

from app.core.config import settings
from app.services import ai


def _completion(content: str):
    msg = SimpleNamespace(message=SimpleNamespace(content=content))
    return SimpleNamespace(choices=[msg])


def _client_returning(content: str):
    create = lambda **kwargs: _completion(content)
    return SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(create=create)))


def test_parses_json_object_with_multiple_incidents(monkeypatch):
    monkeypatch.setattr(settings, "groq_api_key", "k")
    body = '{"incidents":[{"type":"fire","severity":9,"description":"Plant fire"},{"type":"medical","severity":8,"description":"Fumes"}]}'
    with patch.object(ai, "Groq", return_value=_client_returning(body)):
        result = ai.ai_classify_multi("explosion and casualties")
    assert [r["type"] for r in result] == ["fire", "medical"]


def test_uses_configured_model(monkeypatch):
    monkeypatch.setattr(settings, "groq_api_key", "k")
    monkeypatch.setattr(settings, "groq_model", "some/model")
    seen = {}

    def create(**kwargs):
        seen.update(kwargs)
        return _completion('{"incidents":[{"type":"police","severity":5,"description":"x"}]}')

    client = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(create=create)))
    with patch.object(ai, "Groq", return_value=client):
        ai.ai_classify_multi("theft")
    assert seen["model"] == "some/model"
    assert seen["response_format"] == {"type": "json_object"}


def test_falls_back_to_keywords_on_bad_output(monkeypatch):
    monkeypatch.setattr(settings, "groq_api_key", "k")
    with patch.object(ai, "Groq", return_value=_client_returning("not json")):
        result = ai.ai_classify_multi("warehouse fire with smoke")
    assert result[0]["type"] == "fire"
