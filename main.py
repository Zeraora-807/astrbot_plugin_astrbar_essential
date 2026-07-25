from astrbot.api.star import Context, Star, register


@register(
    "astrbot_plugin_astrbar_essential",
    "Genarch",
    "AstrBar 平台适配器与 AstrBar Protocol v1 网关",
    "1.0.0",
)
class AstrBarEssentialPlugin(Star):
    """Loads the AstrBar platform adapter registration."""

    def __init__(self, context: Context):
        super().__init__(context)
        # Importing this module executes @register_platform_adapter.
        from .adapter.platform_adapter import AstrBarPlatformAdapter  # noqa: F401
