from astrbot_plugin_astrbar_essential.protocol.envelope import Envelope


def test_round_trip():
    source = Envelope.create(
        "message.send",
        session_id="main",
        payload={"parts": [{"type": "text", "text": "hello"}]},
    )
    parsed = Envelope.from_dict(source.to_dict())
    assert parsed.type == "message.send"
    assert parsed.session_id == "main"
    assert parsed.payload["parts"][0]["text"] == "hello"
