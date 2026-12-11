"""The publickey login of the read-only SFTP collector against an old SFTP server.

The DLR SFTP server of the rosftp interfaces (ProFTPD mod_sftp, no RFC 8332) sends no
server-sig-algs and accepts only ssh-rsa signatures for an RSA key login. paramiko 3's
plain Transport signs with rsa-sha2-512 there and is refused (prod, 2026-12-11). The
server below behaves the same way: an in-process paramiko server that does not send
server-sig-algs and refuses rsa-sha2-* logins. A second one, modern, sends the list
and takes rsa-sha2-512.
"""

import base64
import io
import socket
import threading
import types

import paramiko
import pytest
from paramiko.auth_handler import AuthHandler

from maas_collector.rawdata.collector.rosftpcollector import ReadOnlySFTPCollector

USERNAME = "tester"


@pytest.fixture(scope="module")
def client_key():
    return paramiko.RSAKey.generate(2048)


@pytest.fixture(scope="module")
def host_key():
    return paramiko.RSAKey.generate(2048)


class _Server(paramiko.ServerInterface):
    """Accepts one public key, and refuses the signature algorithms in `refused`."""

    def __init__(self, key, requested, refused):
        self.key = key
        self.requested = requested
        self.refused = refused

    def get_allowed_auths(self, username):
        return "publickey"

    def check_auth_publickey(self, username, key):
        if self.requested and self.requested[-1] in self.refused:
            return paramiko.AUTH_FAILED
        if username == USERNAME and key.asbytes() == self.key.asbytes():
            return paramiko.AUTH_SUCCESSFUL
        return paramiko.AUTH_FAILED


@pytest.fixture
def sftp_server(monkeypatch, client_key, host_key):
    """Start a one-connection SSH server; yields (port, requested algorithms)."""

    servers = []

    def start(server_sig_algs, refused):
        requested = []
        generate = AuthHandler._generate_key_from_request

        def recording(self, algorithm, keyblob):
            # server side only: the algorithm the client signs its login with
            requested.append(algorithm)
            return generate(self, algorithm, keyblob)

        monkeypatch.setattr(AuthHandler, "_generate_key_from_request", recording)

        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        port = listener.getsockname()[1]

        def serve():
            sock, _ = listener.accept()
            transport = paramiko.Transport(sock, server_sig_algs=server_sig_algs)
            transport.add_server_key(host_key)
            transport.start_server(server=_Server(client_key, requested, refused))
            transport.accept(timeout=10)
            servers.append(transport)

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        servers.append(listener)
        return port, requested

    yield start

    for server in servers:
        server.close()


def _config(port, key):
    pem = io.StringIO()
    key.write_private_key(pem)
    return types.SimpleNamespace(
        sftp_hostname="127.0.0.1",
        sftp_port=port,
        client_keyfile=base64.b64encode(pem.getvalue().encode("ascii")).decode("ascii"),
        client_username=USERNAME,
        client_password=None,
    )


def test_old_server_plain_transport_is_refused(sftp_server, client_key):
    """The failure seen in prod: paramiko's plain Transport signs with rsa-sha2-512."""
    port, requested = sftp_server(
        server_sig_algs=False, refused={"rsa-sha2-512", "rsa-sha2-256"}
    )
    transport = paramiko.Transport(("127.0.0.1", port))
    try:
        with pytest.raises(paramiko.AuthenticationException):
            transport.connect(username=USERNAME, pkey=client_key)
    finally:
        transport.close()
    assert requested == ["rsa-sha2-512"]


def test_old_server_login_signs_with_ssh_rsa(sftp_server, client_key):
    port, requested = sftp_server(
        server_sig_algs=False, refused={"rsa-sha2-512", "rsa-sha2-256"}
    )
    transport = ReadOnlySFTPCollector.build_transport(_config(port, client_key))
    try:
        assert transport.is_authenticated()
        assert "server-sig-algs" not in transport.server_extensions
    finally:
        transport.close()
    assert requested == ["ssh-rsa"]


def test_modern_server_login_keeps_rsa_sha2(sftp_server, client_key):
    """A server that sends server-sig-algs gets rsa-sha2-512, as before the fix."""
    port, requested = sftp_server(server_sig_algs=True, refused={"ssh-rsa"})
    transport = ReadOnlySFTPCollector.build_transport(_config(port, client_key))
    try:
        assert transport.is_authenticated()
        assert "server-sig-algs" in transport.server_extensions
    finally:
        transport.close()
    assert requested == ["rsa-sha2-512"]
