# FTPClient

A [fman++](https://fman.io/) FTP and SFTP client. FTP support uses the powerful [ftputil](https://ftputil.sschwarzer.net) library.

## Usage

### Commands

- **Edit remote file** (F4 / Enter): Open an FTP or SFTP file in the configured editor or default app. Each save uploads automatically and shows its progress in front of the “Done editing” dialog; click OK when finished.
- **Open ftp location** (`open_ftp_location`): Connect to an FTP, FTPS or SFTP server using its URL.
- **Add ftp bookmark** (`add_ftp_bookmark`): Open a connection form to save an FTP, FTPS or SFTP bookmark, with a connection test and optional saved password.
- **Edit ftp bookmark** (`edit_ftp_bookmark`): Open the same connection form for a saved bookmark, including its connection options and web URL.
- **Import FTP accounts** (`import_ftp_accounts`): Import saved sites from WinSCP, FileZilla, NppFTP or a [deploy tool config](#importing-from-a-deploy-tool-config) as FTP/SFTP bookmarks.
- **Open ftp bookmark** (`open_ftp_bookmark`): Open a bookmarked FTP/SFTP URL.
- **Remove ftp bookmark** (`remove_ftp_bookmark`): Remove a bookmarked URL.
- **Open ftp history** (`open_ftp_history`): Open a previous URL.
- **Remove ftp history** (`remove_ftp_history`): Remove the whole connection history.
- **Navigate to open FTP connection** (`navigate_to_open_ftp_connection`): Show list of active FTP connections and navigate to the last visited path.
- **Close individual FTP connection** (`close_individual_ftp_connection`): Show list of active FTP connections and close the selected one.
- **Close FTP connections** (`close_ftp_connections`): Manually close all active FTP connections and navigate to home directory.
- **Toggle FTP detailed stats** (`toggle_ftp_detailed_stats`): Toggle between showing full file details (size, date, permissions) or just filenames for faster directory listings.
- **Toggle FTP permissions column** (`toggle_ftp_permissions_column`): Show or hide the Permissions column.
- **Toggle FTP owner column** (`toggle_ftp_owner_column`): Show or hide the Owner column.
- **Toggle FTP group column** (`toggle_ftp_group_column`): Show or hide the Group column.

The column toggles require fman++ with the Core `toggle_column` command. fman saves each column's visibility across restarts. The Permissions, Owner and Group columns are not shown while detailed stats are disabled.

- **Transfer queue** (`transfer_queue`): Transfer the entries in one selected `.fppq` file using an already open FTP/SFTP connection.
- **Toggle queue deletion after success** (`toggle_ftp_queue_delete_after_success`): Choose whether a queue file is deleted after every transfer succeeds (off by default).
- **Set FTP transfer retries** (`set_ftp_transfer_retries`): How often the plugin silently retries each failed upload, download or copy on a new connection before it counts as failed (0-10, default 2). fman then shows one retry prompt at the end of the copy or move. Saved as `transfer_retries` in `FTP Settings.json`.
- **Copy FTP web URL** (`copy_ftp_web_url`): Copy the web URL for the current FTP path or selected file to clipboard.
- **Change FTP web URL** (`change_ftp_web_url`): Change the base web URL associated with the current FTP bookmark.
- **Open FTP web URL** (`open_ftp_web_url`): Open the web URL for the current FTP path or selected file in the default browser.

### Connection URL

Use one of these URL formats:

```
ftp[s]://[user[:password]@]ftp.host[:port][/path/to/dir]
sftp://[user[:password]@]sftp.host[:port][/path/to/dir]
```

### Importing from a deploy tool config

**Import FTP accounts** offers `Deploy tool config` when `deploy_tool_path` in `FTP Settings.json` names the deploy tool's folder, the one that contains `export_ftp.php`. Use the full path, and edit the file while fman is closed:

```json
{
    "deploy_tool_path": "C:\\tools\\deploy-tool"
}
```

The `.php` config under the cursor is imported; otherwise a file dialog opens in the current folder. Each login becomes one bookmark, and a login that already has a bookmark is skipped.

**The deploy tool executes the selected PHP file, so only import configs you trust.** Private key files are not exported; set them afterwards with **Edit ftp bookmark**.

### Transfer queue files

Create a UTF-8 text file with the `.fppq` extension, select it in a local fman pane, and run **Transfer queue**. Each non-empty line is one command: `put <local> <remote>` uploads a file, and `get <remote> <local>` downloads one. Paths containing spaces must be double-quoted; lines beginning with `#` and blank lines are ignored.

```text
# fman++ queue
put "C:\site\index.html" "/public_html/"
put "css" "/public_html/css/"
get "/logs/error.log" "C:\logs\"
```

Absolute paths are used as written. Relative local paths resolve from the folder containing the queue file. A relative remote path resolves from the server root when the open connection is at `/`; otherwise, Transfer queue asks whether to use the current remote folder or the root. Local files named by `put` must exist before the queue starts, or the plugin lists every missing source and transfers nothing. One open server connection is used automatically; with several connections open, choose one from the picker. If no connection is open, connect to an FTP/SFTP server and run the command again.

Queue files are kept after successful transfers by default. Run **Toggle queue deletion after success** to enable deletion only after the entire queue succeeds; failed or cancelled transfers leave the queue file in place. This setting is saved as `delete_queue_after_success` in `FTP Settings.json`.

## Features
- Support for URL-encoded chars in user/password (e.g. `@` -> `%40`).
- Show extra file/directory attributes: **Permissions**, **Owner** and **Group**.
- Intelligent connection pooling with automatic reuse and timeout handling.
- Optimized NOOP validation caching for reduced network overhead.
- Large directory support with increased stat cache (up to 20,000 files).
- Optional fast mode: disable detailed stats for faster listings (filename-only mode).
- FTP/SFTP bookmarks and connection history.
- FTP/SFTP file view and edit support, with saved changes uploaded automatically.
- Navigate back to open FTP connections with last visited path memory.
- Web URL mapping for FTP paths (copy, open in browser).

## Performance Optimizations

This plugin includes several optimizations for better remote file access performance:

- **Connection Pooling**: Reuses FTP and SFTP connections instead of creating new ones for each operation.
- **NOOP Validation Caching**: Only validates connections every 5 seconds instead of on every operation (~99% reduction in validation overhead).
- **Large Directory Support**: Increased stat cache from 5,000 to 20,000 entries to prevent cache eviction in large directories.
- **Smart Connection Management**: Hands an idle connection from a finished thread to the next thread that needs the same server and credentials; connections nobody claims are closed as before. Live-thread connections are closed after two idle minutes. If a server reports its connection limit, idle connections to that server are closed and the connection is retried once.
- **Optional Fast Mode**: Toggle detailed stats on/off for faster directory listings when metadata isn't needed.
- **Streaming Transfers**: Copies and moves start while the folder tree is still being walked. The walk uses its own connection.
- **Parallel Transfers**: Downloads and uploads, copies and moves alike, run 3 files at once (`PARALLEL_TRANSFERS` in `ftpclient/transfers.py`), each on its own connection. Add or remove workers with `+` / `−` in the progress dialog; a removed worker finishes its file first. With fman++ support from #13524, the dialog also shows `Connections: N` next to the thread count. N includes every plugin connection to that server: one per worker, one for walking the folders, one per open pane, and child sessions used by server-to-server copies. A move deletes each source file right after its own copy, and a source folder once it is empty. Server-to-server transfers stay sequential.
- **Streaming copies (fman++)**: copies and moves between an FTP/FTPS/SFTP server and archives (zip, 7z, tar), phones or other plugins work through fman++'s stream fallback; needs an fman++ build with `FileSystem.open()` (#14883). A failed or cancelled write removes the partial remote file.
- The FTP transfer window can be minimized to the status bar with its `–` button.

## Saved passwords and host keys

- SSH keys and Pageant/SSH agent logins are tried automatically, without asking for a password.
- FTP and SFTP connections read saved passwords from Windows Credential Manager. Passwords imported from WinSCP, FileZilla, NppFTP and deploy tool configs are saved there, so imported FTP sites connect without asking for a password. The bookmark dialog can save a password there too; bookmark URLs contain no password. A password included in a connection URL is used for that connection and is not saved. Avoid putting passwords in URLs because URLs can expose them as plain text.
- Per-server passive mode, connection timeout and SFTP private-key file are saved in `FTP Connection Options.json`, keyed by the password-free server address. Servers without an entry use the default passive mode and timeout and automatic SSH key discovery.
- Server keys are checked against `~/.ssh/known_hosts`. The first connection shows the server's SHA256 fingerprint and asks whether to trust it. Accepting appends the key to `known_hosts`; a changed key is rejected until that file is corrected.
- `~/.ssh/config` aliases and `IdentityFile` entries are not read. Paramiko searches the standard `~/.ssh/id_*` keys and uses available SSH agents.
- Paramiko and its pinned dependencies are vendored under `ftpclient/vendor-sftp/`: Paramiko 5.1.0, cryptography 50.0.2, bcrypt 5.0.0, PyNaCl 1.6.2, cffi 2.1.1, pycparser 3.12 and invoke 3.0.3. `tools/vendor_sftp_deps.bat` downloads the pinned Windows wheels to reproduce that folder when updating the bundled packages.
- FTP account readers and PyCryptodome are vendored under `ftpclient/vendor-import/`. `tools/vendor_import_deps.bat` downloads the pinned dependencies for importing accounts; the imported reader library is [python-ftp-account-readers](https://github.com/BenjaminKobjolke/python-ftp-account-readers).

## Tests

The offline checks are root-level scripts run with `python test_<name>.py`. `test_ftp_fs.py` and `test_sftp_fs.py` use local throwaway servers, so no real account is needed. The FTP server packages are test-only and live in `test-vendor/`, outside the plugin: pyftpdlib 2.2.0, pyasyncore 1.0.5, pyasynchat 1.0.5 and pyOpenSSL 26.4.0. Create that folder with `tools\vendor_test_deps.bat` (requires `uv` and internet access). `test_ftp_fs.py` skips while those packages are missing.

`tools\ftp_cli_driver.bat` provides isolated connect, list, upload, download, delete and sample account-import commands for automatic checks; see [the CLI driver guide](docs/FTP_CLI_DRIVER.md).

`tools\ftp_ui_driver.bat` provides an isolated desktop fman session for inspecting FTP and SFTP panes and transfer windows; see [the FTP desktop UI driver guide](docs/FTP_UI_DRIVER.md).

## TODO
- Allow setting file/folder permissions, if applicable.

## Known issues
- **Move to trash** permanently deletes files and folders because FTP and SFTP have no Trash.
- Servers that limit connections per IP may refuse some of the connections a copy opens (one for the walk, one per worker). Press `−` in the progress dialog to use fewer.
- A password typed into a connection URL is visible in plain text; prompted SFTP passwords are saved in Windows Credential Manager.
- Currently `ftputil` is loaded from a frozen copy included in the plugin source pointing to the **3.4** version. I have not found a better way to include it.

## History

See the [CHANGELOG](CHANGELOG.md).

## Credits

- Michael Herrmann ([@mherrmann](https://github.com/mherrmann)), the [fman](https://fman.io/) author.
- Stefan Schwarzer ([@sschwarzer](https://pypi.org/user/sschwarzer/)), the [ftputil](https://ftputil.sschwarzer.net) author.
- The [python-ftp-account-readers](https://github.com/BenjaminKobjolke/python-ftp-account-readers) project for WinSCP, FileZilla and NppFTP readers.

## License

See the [LICENSE](LICENSE.md) file for license rights and limitations (MIT).
