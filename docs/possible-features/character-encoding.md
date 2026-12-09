# Possible feature: per-connection character encoding

## Idea

A per-bookmark "Encoding" setting (UTF-8, Latin-1, CP1252, ...) for FTP/FTPS servers that send
file names in a legacy code page, so names with umlauts or other non-ASCII characters show
correctly.

## Why it was left out

Left out of the connection dialog (todo #19552) because the vendored ftputil 3.4 assumes one
encoding everywhere:

- `ftpclient/ftputil-3.4/ftputil/tool.py` sets `LOSSLESS_ENCODING = "latin1"` and uses it to
  convert paths between `str` and `bytes`. Its comment says this must match what `ftplib` uses
  internally.
- `ftplib.FTP.encoding` can be changed per session, but ftputil would still convert paths with
  latin1. Changing only one side mixes encodings and breaks path handling (listing, stat cache,
  renames).

SFTP (paramiko) is not affected: it uses UTF-8.

## What it would take

- Check how ftputil 3.4 passes paths to the session and where `LOSSLESS_ENCODING` is used
  (`tool.py`, `host.py`, `path.py`, `stat.py`).
- Either make the encoding per host in the vendored copy (a local patch to vendored code), or
  re-decode names at the plugin boundary (`ftp.py`): server bytes come in as latin1, so
  `name.encode('latin1').decode(<chosen encoding>)` on listing, and the reverse on every path
  sent to the server.
- Add the setting to `ConnectionOptions` (`ftpclient/connection_options.py`) and the dialog.
- Test with a local FTP server serving CP1252 and UTF-8 file names: list, open, copy, rename,
  delete.
