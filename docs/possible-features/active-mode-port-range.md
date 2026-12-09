# Possible feature: active-mode port range and external IP

## Idea

For FTP active mode (passive off): let the user set the local port range the client listens on
and the external IP address it announces with `PORT`/`EPRT`. Needed behind NAT or a firewall
that only opens a fixed range.

## Why it was left out

Left out of the connection dialog (todo #19552). The dialog only gets a "Passive mode" switch.
`ftplib` in active mode (`FTP.makeport`) binds a random free port and announces the local IP of
the control socket, and it has no option for a range or an external address. Behind NAT that
address is usually unreachable from the server, so active mode then fails anyway.

## What it would take

- Override `makeport` in `FtpSession` / `FtpTlsSession` (`ftpclient/ftp_session.py`): try to bind
  each port of the range in turn, and send the configured external IP in `PORT`/`EPRT`
  (`sendport` / `sendeprt`).
- Add `active_port_min`, `active_port_max` and `external_ip` to `ConnectionOptions`
  (`ftpclient/connection_options.py`) and show them in the dialog only when passive is off.
- Test against a local server with passive off and a fixed range.
