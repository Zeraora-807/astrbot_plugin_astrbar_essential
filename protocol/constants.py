PROTOCOL_NAME = "AstrBar Protocol"
PROTOCOL_VERSION = "astrbar/1.0"

SERVER_CAPABILITIES = [
    "message.text",
    "message.image",
    "message.audio",
    "message.video",
    "message.file",
    "message.reply",
    "message.streaming",
    "message.typing",
    "message.proactive",
    "attachment.http",
    "delivery.ack",
    "delivery.resume",
    "presence",
    "notification.causal-routing",
]

CLIENT_MESSAGE_TYPES = {
    "client.hello",
    "client.presence",
    "session.bind",
    "message.send",
    "message.cancel",
    "ack",
    "ping",
    "pong",
}
