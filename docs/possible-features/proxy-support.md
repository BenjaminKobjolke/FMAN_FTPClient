# Possible feature: proxy support

## Idea

A per-bookmark proxy setting (SOCKS5 or HTTP CONNECT, host, port, optional login) for networks
that reach FTP/SFTP servers only through a proxy.

## Why it was left out

Left out of the connection dialog (todo #19552) to keep its scope small. Neither backend has
proxy support the plugin can just switch on:

- FTP/FTPS: `ftplib` opens its own sockets (`socket.create_connection`) for the control
  connection and for every data connection. It has no proxy option.
- SFTP: paramiko's `SSHClient.connect(sock=...)` accepts a ready socket or a
  `paramiko.ProxyCommand`, so SFTP is the easier half.

## What it would take

- SFTP: open the proxy tunnel (for example a SOCKS socket, or `ProxyCommand` with an external
  tool) and pass it as `sock` in `ftpclient/sftp.py` `_connect_kwargs`.
- FTP: subclass `FtpSession` / `FtpTlsSession` (`ftpclient/ftp_session.py`) and override
  `connect` and `ntransfercmd` so both the control and the data sockets go through the proxy.
  Only passive mode works through a proxy.
- A SOCKS client needs a library (PySocks) vendored like the others, or a small own SOCKS5
  handshake.
- Store the proxy in `ConnectionOptions`; a proxy password goes into Credential Manager, not the
  JSON file.
