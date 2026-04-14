def _mask_url(url: str) -> str:
    """
    Presently supported for:
    - RMQ
    - MongoDB
    """
    try:
        # amqp://user:pass@host/vhost
        prefix, rest = url.split("://", 1)
        creds, host = rest.split("@", 1)
        user, _pass = creds.split(":", 1)
        return f"{prefix}://{user}:***@{host}"
    except Exception:
        return url  # fallback, never break logs
