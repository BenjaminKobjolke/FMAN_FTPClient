# Possible feature: ASCII / binary transfer mode

## Idea

A transfer mode setting (Binary, ASCII, or Auto by file extension) so text files get their line
endings converted between Windows (CRLF) and the server (usually LF), as classic FTP clients do.

## Why it was left out

Left out of the connection dialog (todo #19552). Transfers always run in binary mode
(`open(..., 'rb')` / `'wb'` in `ftpclient/ftp.py` and `ftpclient/sftp.py`), so files arrive
byte for byte. Converting line endings changes file sizes and content, so the local and remote
sizes no longer match (progress, size columns, any future verify step), and it damages files
that are binary but have a text-like extension. SFTP has no ASCII mode at all.

## What it would take

- A list of text extensions (setting) and a mode in `ConnectionOptions`.
- For FTP: use `TYPE A` transfers (ftputil text mode / `retrlines` / `storlines`) for matching
  files. For SFTP: convert the line endings in the plugin while streaming.
- Progress for converted files must not assume the local size equals the remote size.
- Tests: round trip of a CRLF text file, and a binary file with a text extension in Binary mode.
