from urllib.parse import urlparse

import clickhouse_connect
from .settings import Settings


def get_client(s: Settings):
    u = urlparse(s.clickhouse_url)
    host = u.hostname or "clickhouse"
    port = u.port or 8123
    return clickhouse_connect.get_client(
        host=host,
        port=port,
        username=s.clickhouse_user,
        password=s.clickhouse_password or None,
    )
