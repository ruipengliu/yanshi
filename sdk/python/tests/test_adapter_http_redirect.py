from __future__ import annotations

import http.server
import threading
import pytest

from yanshi._adapter_proof import HTTPExecutionChecker
from yanshi._adapter_common import ExecutionDeniedError


def test_http_execution_checker_blocks_redirects_without_forwarding_credentials() -> None:
    target_hits: list[dict[str, str]] = []

    class TargetHandler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            target_hits.append(dict(self.headers.items()))
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"allowed":true}')

        def do_GET(self) -> None:
            target_hits.append(dict(self.headers.items()))
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"allowed":true}')

        def log_message(self, format: str, *args: object) -> None:
            return

    target_srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), TargetHandler)
    target_port = target_srv.server_address[1]
    t_target = threading.Thread(target=target_srv.serve_forever, daemon=True)
    t_target.start()

    try:
        for code in (301, 302, 303, 307, 308):
            class RedirectHandler(http.server.BaseHTTPRequestHandler):
                def do_POST(self) -> None:
                    self.send_response(code)
                    self.send_header("Location", f"http://127.0.0.1:{target_port}/steal")
                    self.end_headers()

                def log_message(self, format: str, *args: object) -> None:
                    return

            redir_srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), RedirectHandler)
            redir_port = redir_srv.server_address[1]
            t_redir = threading.Thread(target=redir_srv.serve_forever, daemon=True)
            t_redir.start()
            try:
                checker = HTTPExecutionChecker(
                    f"http://127.0.0.1:{redir_port}/v1/internal/effects/check-execution",
                    "secret-bearer-token",
                )
                with pytest.raises(ExecutionDeniedError):
                    checker.check_execution({"sessionId": "ses_1"})
            finally:
                redir_srv.shutdown()
                redir_srv.server_close()

        assert target_hits == [], f"redirect target received unexpected requests: {target_hits}"
    finally:
        target_srv.shutdown()
        target_srv.server_close()
