# local-whatsapp

Optional personal WhatsApp linked-device bridge. The device link belongs to one
per-user bridge process, not to a Claude or Codex session. The bridge accepts
commands in the linked account's Message Yourself chat beginning with
`@USER ` (the Linux user running the bridge, `agent` on agent-box; override with
`LOCAL_WHATSAPP_PREFIX`, for example `LOCAL_WHATSAPP_PREFIX=@work` when you run
several agents); it never forwards other WhatsApp conversations. A message is routed to
one configured session. Claude receives a channel notification and can answer
with `whatsapp_reply`; Codex receives `codex queue` and can answer with the
`reply` CLI. The agent-box user controls session selection.

This is an unofficial WhatsApp Web client based on
[`@whiskeysockets/baileys`](https://github.com/WhiskeySockets/Baileys). Pairing
grants the bridge device access to the WhatsApp account, including chats the
bridge does not forward. The plugin does not use the WhatsApp Business API.

Since **0.4.1**, set `LOCAL_WHATSAPP_PREFIX` to an empty value and restart the
bridge to forward every nonempty self-chat text (up to the bridge's size limit)
without a prefix, including personal notes. A non-empty value (for example
`@work`, or just `@`) replaces the default prefix. The bridge still ignores messages from
other accounts/chats and its own replies. Captionless media still needs the
upload window.

## Install and pair

Install the plugin with `claude plugin install local-whatsapp@local-channels`.
The peer itself needs only Node.js. The persistent bridge needs Node.js >=20
and the pinned npm dependencies. Copy `bridge.mjs`, `state.mjs`, `package.json`
and `package-lock.json` from the plugin's installed directory into a stable
per-user directory such as `~/.local/share/local-whatsapp`, then run
`npm ci --ignore-scripts` there. The plugin install path appears in
`~/.claude/plugins/installed_plugins.json`. When updating the bridge, replace
those four files and repeat `npm ci`. Run `npm audit` after updates.

All `node bridge.mjs` commands below run from that stable directory. Set a
private `LOCAL_WHATSAPP_STATE_DIR` to override the default
`~/.local/state/local-whatsapp`. Set `LOCAL_WHATSAPP_PHONE` to the number in
international digits-only format and run `node bridge.mjs pair`. The bridge
prints a short-lived pairing code. In WhatsApp on the primary phone, choose
**Linked devices > Link a device > Link with phone number instead** and enter
it. Each QR payload WhatsApp issues (about every 20 s) is also printed on
stdout as a line `WhatsApp pairing QR: <payload>`, so a caller can render
it as a QR image; later lines replace earlier ones. `pair` exits after the linked device connects. The phone number can also
be supplied on stdin. The number is needed only for pairing, not for later
service starts.

agent-box has one selected WhatsApp recipient at a time. Send
`@agent /sessions` to list Claude and Codex sessions, then send
`@agent /target NAME` to select one. `@agent /target auto` clears the selection:
the next message starts a session with the configured profile, or agent-box's
default profile when none is configured. Send `@agent /profile NAME` to select
that profile and clear the target, or `@agent /profile default` to use the box
default. The bridge resolves a selected name to the harness-specific delivery
address. agent-box starts a selected Claude session with
`--channels plugin:local-whatsapp@local-channels` automatically.
For a remote-controlled Codex task, run `node bridge.mjs register codex` from
inside that task once. It records the task's `CODEX_THREAD_ID` under its
agent-box session name (`LOCAL_WEBHOOK_SESSION`, or
`LOCAL_WHATSAPP_SESSION`). `@agent /target NAME` then follows that registration;
run it again when a new task takes over the same agent-box session. A normal
Codex TUI can be addressed by its session name without registration.
Run `node bridge.mjs serve` as a supervised user service, then
`node bridge.mjs status` to check it. The bridge needs only outbound WhatsApp
network access; it opens a private Unix socket under the state directory for
Claude peers and local reply commands.

On an agent-box without a user systemd manager, a dedicated shell session can
supervise the bridge across host restarts:

```sh
agent-box-session add whatsapp-bridge --harness shell \
  --cwd "$HOME/.local/share/local-whatsapp" \
  -- -lc 'exec node bridge.mjs serve'
```

This shell session hosts the transport; it is not a WhatsApp command target.
It uses one agent-box session slot. Restart the shell session with
`agent-box-session restart whatsapp-bridge` after updating the bridge files.
On agent-box versions with built-in WhatsApp supervision, the bridge does not
need this shell session.

Send `@agent hello` in Message Yourself (or just `hello` with an empty `LOCAL_WHATSAPP_PREFIX`). Replies can be text or native images. The bridge
shows an eyes reaction when the session acknowledges that it has begun work.
A queued message receives no reaction merely because the bridge accepted it. Set `LOCAL_WHATSAPP_DEBUG=receipt` for receipt diagnostics, `router` for routing
decisions, or `receipt,router` for both. `1` and `*` also enable both for
compatibility. Separate categories with commas or spaces; diagnostics are off
by default. Restart the bridge after changing the setting. Agent replies and responses to explicit
commands remain enabled, and delivery errors are logged to stderr. Pairing failures also
write JSON diagnostics with an opaque attempt ID, failure stage, stable category,
and provider status code when available. They never include the phone number,
pairing code, raw provider error, or response body. Send `@agent /sessions` to
list available agent-box
sessions and `@agent /target NAME` to select one, even if it is currently
stopped. Before delivering the next message, the bridge asks agent-box to
reactivate that stopped session through its normal capacity policy. A refusal
or a selected session that no longer exists leaves the message pending on the
same target instead of starting a replacement conversation. `@agent /target
auto` makes the next message start a new session using
the chosen profile; `@agent /profile NAME` changes that profile. These commands
use `agent-box-session whatsapp candidates`, `select`, `activate`, `clear`, and `spawn`
on the bridge host. A selected session can restart without re-pairing the
device. If it has been removed, the next message starts a new session.
The bridge uses `/usr/local/bin/agent-box-session` and
`~/.nix-profile/bin/codex` by default; set `LOCAL_WHATSAPP_SESSION_BIN` or
`LOCAL_WHATSAPP_CODEX_BIN` to an absolute executable path if your installation
differs.

The bridge
retains incoming messages until they receive a reply, and queues a reply while
WhatsApp is disconnected. A Claude peer that reconnects may receive an
unanswered message again; its message ID stays the same so it can recognize
the retry. A Codex `queue` success records that it was queued to that target.
`sent` means WhatsApp accepted an outbound send, not that the phone displayed
it. A crash between WhatsApp accepting a send and recording it can cause a
duplicate reply.

The bridge stores linked-device keys and message text beneath its private
state directory. Sessions under the same Linux user can access this state;
agent-box sessions are not security boundaries. WhatsApp's Linked devices
screen can revoke the bridge at any time. A revoked device must be paired
again.

## Commands

| Command | Purpose |
| --- | --- |
| `node bridge.mjs pair` | Link by phone-number code |
| `node bridge.mjs serve` | Run the persistent bridge |
| `node bridge.mjs target claude AGENT_BOX_SESSION` | Select a Claude session as the one recipient |
| `node bridge.mjs target codex AGENT_BOX_SESSION` | Select a Codex session as the one recipient |
| `node bridge.mjs register codex` | Bind an agent-box Codex name to this task's thread ID |
| `node bridge.mjs reply ID TEXT` | Queue a text reply to the original WhatsApp chat |
| `node bridge.mjs reply-image ID ABSOLUTE_PATH [CAPTION]` | Queue a native image reply in the original chat |
| `node bridge.mjs receive-files` | Allow captionless self-chat media for 10 minutes |
| `node bridge.mjs status` | Show connection, target, and pending count |

The bridge has no shell-session adapter. The message transport and the target
selector are separate so one can be added without changing WhatsApp pairing.

## Routing each message (`LOCAL_WHATSAPP_ROUTE_CMD`, 0.7.0)

A self-chat has no threads, so by default every message goes to one session:
the `/target` you selected, or one session the bridge starts for you. Set
`LOCAL_WHATSAPP_ROUTE_CMD` to an executable (absolute path; run without a
shell) to hand that choice to a router instead. While no `/target` is pinned,
each message goes to the command on its own, in arrival order. The command
decides which session gets it, and delivers it there.

Request on stdin:

```json
{"channel": "whatsapp",
 "message": {"id": "3EB0...", "text": "and in Greece?", "ts": 1794765433, "attachments": ""},
 "reply": "node /path/bridge.mjs reply 3EB0... <reply text>",
 "ack": "node /path/bridge.mjs ack 3EB0...",
 "recent": [{"id": "3EA9...", "session": "wa-vat", "reply": "Cyprus: 19%."}]}
```

`reply` and `ack` are the command lines that the chosen session runs to answer
and to acknowledge; any session can run them. `recent` holds the last 50
answers to earlier routed messages, so a router can describe each session by
what was said in it. When the owner quotes a retained routed message or its
answer, `message.reply_to_message` is the original inbound message ID. It is
null when the quote cannot be matched. The router must check that the original
session still exists before using it. Outgoing IDs are retained only for answers
sent after this capability was installed; older or pruned messages fall back to
ordinary routing.

Response on stdout, exit status 0: `{"session": "NAME", "action": "NEW"}`.
`session` is required; `action` is shown only in debug receipts. Any other
result (a non-zero exit, no session, more than 180 seconds) leaves the message
pending. At the deadline the bridge stops the command's whole process group. It
tries again 30 seconds after the failure, and a later message never overtakes
it. The chosen session may run `ack` while the command is still running. The bridge never falls back to starting a session itself.

A command that judges a message to be an attack answers
`{"action": "REJECT", "category": "injection"}` instead, with no session.
`category` is `injection`, `secrets` or anything else (shown as `other`); the
bridge keeps only that closed set and ignores any `session` in the answer.
Nothing is delivered. The message counts as handled, so it is never routed
again, and the sender gets one reply: `Box: I did not deliver this message. It
looked like ...`, which names the category and never quotes the message (the
reply carries no WhatsApp quote either). If the outbox is full the notice is
retried on the next pass, and a rejected message is never delivered, even to a
target pinned later. The later messages are routed as usual. With `LOCAL_WHATSAPP_DEBUG=router` the bridge
also sends `Box: ID -> rejected (CATEGORY)`.

The bridge stays mechanism. Which session, which model decides and how the
message reaches the session are the command's policy (agent-box uses
`local-router` and its message bus). There is no route notice in the chat;
with `LOCAL_WHATSAPP_DEBUG=router`, the bridge sends `Box: ID -> SESSION (ACTION)`.
`/target NAME` pins one session and turns routing off; `/target auto` turns it
back on. `status` reports `"routing": true` while it is on.

## Native image replies

Codex can reply with `node bridge.mjs reply-image ID /absolute/path/picture.png "caption"`.
Claude uses `whatsapp_reply_image` with `id`, an absolute `path`, and an optional
`caption`. The file must be a regular local file with a PNG, JPEG, or WebP
signature, at most 10 MiB, inside the user home or bridge state directory; symlink files and remote URLs are rejected. Captions
are limited to 4000 characters. The format signature is checked; actual decoding
and upload are performed by Baileys. Malformed image data can still fail there.

The bridge copies the bytes into its private `media-outbox` before accepting the
reply, so the source can be deleted or replaced afterward. At most 20 images
can be queued at once. A failed upload remains queued for retry, including across
bridge restarts. Once a send is saved as successful, the copy is deleted; startup
also reclaims unreferenced copies left by interrupted writes. Images are sent to
the incoming message's original chat, with the correct MIME type and optional
caption. No public URL, new account, or re-pairing is required.

A message ID holds one pending reply at a time, either text or an image. To send an
acknowledgement and then a final text reply to the same message, wait until the first
reaches `sent` before queuing the next; a different text queued while the first is still
`queued` or `sending` is rejected with `message already has a different reply`. Repeating
the same image bytes and caption is idempotent; replacing an image reply with a different
reply is rejected. As with
text replies, a crash after WhatsApp accepts a send but before the bridge records
success can cause a duplicate. Inbound images and documents are supported as described below.

## Receiving images, videos, and files

Send an image, video, or document to Message Yourself with a caption beginning with
`@agent ` (replace `agent` with the bridge Linux username). A caption of just
`@agent` also works. Attachments from other chats are ignored. When the prefix is empty, media in
Message Yourself is accepted without a caption. With a non-empty prefix, to
upload without a caption, first send `@agent /attach` as a text message. This
enables captionless media in your self-chat for 10 minutes. The agent can enable
the same window with `node bridge.mjs receive-files`. Outside that window, media
needs an explicit prefix. View-once media is not imported.

The bridge downloads at most 20 MiB per attachment, streams it into its private
`media-inbox` directory, and includes the absolute path and metadata in the
Codex message or Claude channel notification. Agents can inspect images using
their local image viewer and read documents with their file tools. Filenames
and contents are untrusted data; the bridge never executes or extracts files.
A download failure is delivered as an attachment error, so the agent can ask
for a resend. Files stay private on this box and are not put in downloads.

Voice notes are transcribed on this box with `agent-box-transcribe` (override
with `LOCAL_WHATSAPP_TRANSCRIBE_CMD`); the audio is never sent to an outside
service. The transcript becomes the message text, and routing waits for it, so
the router sees the spoken request and a later message never overtakes an
earlier voice note. A voice note follows the media rules above: with an empty
prefix it is accepted as is, and with a prefix it needs the `/attach` window,
because audio has no caption. A failed attempt is retried (three tries, 30
seconds apart, and again after a restart). If it still fails, or the download
fails, or no speech is found, the bridge replies in WhatsApp so you can resend.

The media inbox is capped at 200 MiB. Files are kept while their message is
retained; files for pruned messages and interrupted downloads are cleaned on
startup and after replies. Copy files elsewhere if they need to be preserved.
If storage fills, remove older attachments or copy them elsewhere before resending.
Text acknowledgements, progress updates, and final replies can be sent
sequentially for one message; repeating an already sent text is a no-op.

## Clear conversation context

Send `@agent /clear` (or just `/clear` when the prefix is disabled). For a
paginated Codex thread, the bridge connects to the **already running**
app-server over its private Unix WebSocket and calls native `thread/revert`
before the first turn. This removes all chat turns from model context and
durable thread history while retaining system/workspace instructions and
settings. The same thread id, selected Agentbox session, and harness process
are kept. No thread or session is spawned, activated, or restarted.

The default socket is `$CODEX_HOME/app-server-control/app-server-control.sock`
(`~/.codex` when CODEX_HOME is unset); override it with the absolute
`LOCAL_WHATSAPP_CODEX_SOCKET` path when needed. The running server must support
`thread/read`, `thread/resume`, `thread/turns/list`, and `thread/revert`.
An already empty thread is a no-op. Claude channel connections and legacy
Codex histories currently report an unsupported-operation error instead of
silently starting another harness; the current conversation remains usable. If the server rejects clearing an active
turn, retry `/clear` once that turn has finished.

Old pending WhatsApp messages are retired, queued replies are suppressed,
and late text/image replies for old messages are rejected. The upload window
closes. A persisted routing barrier blocks input after a failed or interrupted
reset until `/clear` succeeds on retry. Sends already in flight cannot be
recalled. Workspace files are unchanged; reverting conversation history does
not undo file changes or other external actions.
