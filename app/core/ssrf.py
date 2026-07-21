"""SSRF-защита для клиентских ``webhook_url``.

Клиент сам задаёт ``webhook_url`` при создании платежа, и consumer потом
делает на этот адрес исходящий POST. Без проверки это классический SSRF:
адрес можно навести на loopback, приватную сеть или облачный
metadata-эндпоинт (``169.254.169.254``) и заставить сервис ходить во
внутреннюю инфраструктуру.

Две ступени проверки:

* ``check_url_static`` - без DNS (схема, ``localhost``, литеральные
  внутренние IP). Вызывается при валидации запроса, чтобы клиент сразу
  получил 422 на очевидно недопустимый адрес.
* ``check_url_resolved`` - с резолвом DNS. Вызывается непосредственно
  перед доставкой webhook, ловит имена, которые резолвятся во внутренние
  адреса.

Проверку внутренних адресов можно осознанно отключить для локальной
разработки через ``WEBHOOK_ALLOW_PRIVATE_NETWORKS=true`` (нужно, например,
чтобы слать webhook на ``host.docker.internal``).
"""

import asyncio
import ipaddress
import socket
from urllib.parse import urlparse

from app.core.config import settings

_ALLOWED_SCHEMES = frozenset({"http", "https"})
_BLOCKED_HOSTNAMES = frozenset({"localhost"})


class WebhookURLNotAllowedError(ValueError):
    """``webhook_url`` указывает на недопустимый (внутренний) адрес."""


def _ip_is_internal(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Проверяет, относится ли адрес к не-маршрутизируемым/внутренним.

    Args:
        ip (ipaddress.IPv4Address | ipaddress.IPv6Address): разобранный IP.

    Returns:
        bool: ``True``, если на этот адрес ходить нельзя (loopback,
        приватная сеть, link-local и т.п.).
    """
    return (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_reserved
        or ip.is_multicast
        or ip.is_unspecified
    )


def _host_from_url(url: str) -> str:
    """Достаёт и валидирует схему/хост из URL.

    Args:
        url (str): проверяемый ``webhook_url``.

    Returns:
        str: имя хоста (или строковый литерал IP) из URL.

    Raises:
        WebhookURLNotAllowedError: если схема не http/https или хост пуст.
    """
    parsed = urlparse(url)
    if parsed.scheme.lower() not in _ALLOWED_SCHEMES:
        raise WebhookURLNotAllowedError(
            f"webhook_url scheme must be http or https, got {parsed.scheme!r}"
        )
    if not parsed.hostname:
        raise WebhookURLNotAllowedError("webhook_url must contain a host")
    return parsed.hostname


def check_url_static(url: str) -> None:
    """Проверяет ``webhook_url`` без обращения к DNS.

    Отсекает не-http(s) схемы, ``localhost`` и литеральные внутренние IP.
    Имена хостов (которые ещё надо резолвить) на этом шаге пропускаются -
    ими занимается ``check_url_resolved``.

    Args:
        url (str): проверяемый ``webhook_url``.

    Raises:
        WebhookURLNotAllowedError: если адрес заведомо недопустим.
    """
    host = _host_from_url(url)
    if settings.webhook_allow_private_networks:
        return
    if host.lower() in _BLOCKED_HOSTNAMES:
        raise WebhookURLNotAllowedError(f"webhook_url host {host!r} is not allowed")
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return
    if _ip_is_internal(ip):
        raise WebhookURLNotAllowedError(f"webhook_url points to a non-routable address ({ip})")


async def check_url_resolved(url: str) -> None:
    """Полная проверка ``webhook_url`` с резолвом DNS перед доставкой.

    Сначала выполняет статические проверки, затем резолвит имя хоста и
    убеждается, что ни один из полученных адресов не ведёт во внутреннюю
    сеть - защита от имён, специально указывающих на приватные IP.

    Args:
        url (str): проверяемый ``webhook_url``.

    Raises:
        WebhookURLNotAllowedError: если адрес недопустим или не резолвится.
    """
    check_url_static(url)
    if settings.webhook_allow_private_networks:
        return

    host = _host_from_url(url)
    try:
        ipaddress.ip_address(host)
        return  # литеральный IP уже проверен в check_url_static
    except ValueError:
        pass

    loop = asyncio.get_running_loop()
    try:
        infos = await loop.getaddrinfo(host, None)
    except socket.gaierror as exc:
        raise WebhookURLNotAllowedError(f"webhook_url host {host!r} could not be resolved") from exc

    for info in infos:
        ip = ipaddress.ip_address(info[4][0])
        if _ip_is_internal(ip):
            raise WebhookURLNotAllowedError(
                f"webhook_url host {host!r} resolves to a non-routable address ({ip})"
            )
