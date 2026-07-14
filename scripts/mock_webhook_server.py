"""Простой HTTP-сервер на stdlib, печатает каждый полученный webhook.
Не часть сервиса, просто для ручной проверки.

Использование:
    python scripts/mock_webhook_server.py [порт]

Consumer работает в контейнере, поэтому webhook_url должен указывать на
http://host.docker.internal:<порт>/webhook (Docker Desktop, Windows/Mac),
а не на localhost - иначе он будет указывать на сам контейнер.
"""

import json
import sys
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, HTTPServer


class Handler(BaseHTTPRequestHandler):
    """Обработчик запросов: печатает тело каждого POST в консоль."""

    def do_POST(self) -> None:  # noqa: N802 - имя задано BaseHTTPRequestHandler
        """Читает тело webhook-уведомления и выводит его в консоль.

        Отвечает вызывающей стороне ``200 OK`` с телом
        ``{"received": true}`` независимо от содержимого запроса.
        """
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length)
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            payload = raw.decode(errors="replace")

        timestamp = datetime.now(UTC).isoformat()
        print(f"[{timestamp}] {self.path}\n{json.dumps(payload, indent=2, ensure_ascii=False)}\n")

        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"received": true}')

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        """Отключает стандартный лог запросов в stderr.

        Args:
            format (str): строка формата от ``BaseHTTPRequestHandler``,
                не используется.
            *args (object): аргументы строки формата, не используются.
        """
        pass


def main() -> None:
    """Запускает сервер на порту из аргумента командной строки.

    Порт по умолчанию - 9000, если аргумент не передан.
    """
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 9000
    server = HTTPServer(("0.0.0.0", port), Handler)
    print(f"Mock webhook receiver listening on http://0.0.0.0:{port}")
    server.serve_forever()


if __name__ == "__main__":
    main()
