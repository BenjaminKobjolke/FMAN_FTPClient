## Unreleased

Features:

- Add and edit FTP, FTPS and SFTP bookmarks with a connection form, a Test button, per-server passive mode, timeout and SFTP key-file settings, and optional password storage in Windows Credential Manager.
- Run `.fppq` transfer queue files from the command palette, with FTP/SFTP connection selection, relative path handling and an option to delete the queue after every transfer succeeds.
- Copies and moves between FTP, FTPS or SFTP and archives, phones or other plugins stream through fman++'s `FileSystem.open()` fallback; needs an fman++ build with `FileSystem.open()` (#14883). Failed or cancelled writes remove partial remote files.
- The upload progress window for a saved edited file opens in front of the editing alert; needs an fman++ build with tool window support.
- Import FTP, FTPS and SFTP accounts from WinSCP, FileZilla and NppFTP; FTP connections can use saved passwords from Windows Credential Manager.
- *Import FTP accounts* also reads deploy tool configs once `deploy_tool_path` is set in `FTP Settings.json`.
- SFTP connections can browse and manage remote files, copy files to and from FTP or local folders, and edit remote files with upload on save. SSH keys and agents work without a password; prompted passwords are saved in Windows Credential Manager, and server keys are checked using `~/.ssh/known_hosts`.
- F4 edits FTP files in the configured editor, with every save uploaded
  automatically. Enter uses the same editing flow.
- Copying or moving a folder from or to an FTP server starts transferring right
  away instead of walking the whole tree first.
- Downloads and uploads transfer three files at once, each on its own
  connection. The progress dialog lists the workers; `−` and `+` remove or add
  one while the transfer runs, and a removed worker finishes its file first.
  Needs an fman++ build with parallel transfer support.
- Moves go file by file: each source file is deleted right after its own copy,
  and a source folder once it is empty. A canceled or failed move leaves the
  files not yet moved in the source.
- FTP and FTPS connections are checked automatically against a local test server.
- A CLI driver lets automatic checks connect, list, upload, download, delete and import accounts against local test servers.
- A desktop UI driver starts an isolated fman profile with local FTP and SFTP fixtures for inspecting panes and transfer windows.
- A failed upload, download or copy is retried on a new connection, 2 times by
  default; *Set FTP transfer retries* changes the count. After a copy or move,
  one prompt lists every file that still failed and retries them all. A folder
  move whose files only arrive on that retry keeps its (then empty) source
  folder.

Bugfixes:

- Reuse idle FTP connections left by finished threads when the next thread connects with the same server and credentials.
- Deleting on FTP now asks to delete permanently instead of offering the Recycle Bin.
- Move to trash on FTP now deletes permanently instead of failing with "FTP has no Trash support".
- Creating a new file on FTP no longer fails with `PermissionError`, and the
  file opens in the configured editor. FTP panes update after deleting,
  renaming or creating files and folders without pressing Ctrl+R.
- Transfers running longer than two minutes no longer fail with
  `ConnectionResetError`: the idle-connection cleanup skips connections that
  are still in use.

## [1.0.1](https://github.com/crimoniv/FTPClient/releases/tag/v1.0.1) (2018-06-20)

Bugfixes:

- Inverse History order so the most accessed connections appear first.
- Avoid listing files/directories on URLs without connection details.

Others:

- Improved README.
- PEP8 and Flake8 cleanup.

## [1.0.0](https://github.com/crimoniv/FTPClient/releases/tag/v1.0.0) (2018-06-20)

Initial version.
