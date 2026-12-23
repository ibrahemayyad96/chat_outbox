# chat_outbox

The sync engine behind a chat that never loses, duplicates or reorders a
message. Bring your own backend (REST, Firebase, WebSockets, Supabase) and
your own UI; `chat_outbox` handles the hard part in between.

- **Optimistic sends.** A message shows the moment the user taps send, with a
  client ID created on the device.
- **An ordered outbox.** Messages go out one at a time, in the order written,
  with exponential backoff on errors. Pause it while offline, and keep
  unsent messages across restarts.
- **Idempotent merge.** The ack, the realtime echo and the next page can
  all describe the same message, in any order, any number of times. It
  appears once and its status only moves forward
  (`sending` → `sent` → `delivered` → `read`).
- **Server time is the truth.** Confirmed messages are ordered by server
  timestamp; unconfirmed ones wait at the bottom.
- **Keyset pagination.** "Older than this message" instead of page numbers,
  so new messages arriving never cause gaps or repeats.
- **Tombstones** keep deleted messages deleted, and **TypingThrottle** keeps
  typing signals cheap.

Pure Dart with no dependencies. Fully tested.

## Install

```sh
dart pub add chat_outbox
```

## 1. Connect your backend

Implement two methods:

```dart
class ApiTransport implements ChatTransport<String> {
  ApiTransport(this.dio, this.roomId);
  final Dio dio;
  final String roomId;

  @override
  Future<SendReceipt> send(ChatMessage<String> m) async {
    // The server must treat clientId as an idempotency key.
    final res = await dio.post('/rooms/$roomId/messages', data: {
      'client_id': m.clientId,
      'text': m.payload,
    });
    return SendReceipt(
      serverId: res.data['id'],
      serverTime: DateTime.parse(res.data['created_at']),
    );
  }

  @override
  Future<ChatPage<String>> fetchPage({PageCursor? before, required int limit}) async {
    final res = await dio.get('/rooms/$roomId/messages', queryParameters: {
      'limit': limit,
      if (before != null) 'before_time': before.serverTime.toIso8601String(),
      if (before != null) 'before_id': before.serverId,
    });
    final items = (res.data['items'] as List).map(fromJson).toList();
    return ChatPage(messages: items, hasMore: res.data['has_more']);
  }
}
```

On the server, two rules make everything else work:

1. Store `client_id` with a unique index; when it already exists, return the
   stored message instead of inserting.
2. Page with `WHERE (created_at, id) < (:before_time, :before_id)
   ORDER BY created_at DESC, id DESC LIMIT :limit`.

## 2. Use the room

```dart
final room = ChatRoom<String>(
  transport: ApiTransport(dio, roomId),
  selfId: currentUser.id,
  storage: myOutboxStorage,      // optional, survives restarts
);

await room.restore();            // re-queue unsent messages
await room.loadOlder();          // newest page

// Whatever your realtime layer delivers, merge it:
firebaseRef.onChildAdded.listen((e) => room.upsert(fromSnapshot(e)));
firebaseRef.onChildChanged.listen((e) => room.upsert(fromSnapshot(e)));

// Receipts:
socket.on('delivered', (id) => room.markStatus(id, MessageStatus.delivered));
socket.on('read_up_to', (t) => room.markUpTo(currentUser.id, t));

// The UI:
StreamBuilder(
  stream: room.changes,
  initialData: room.messages,
  builder: (context, snap) => MessageList(messages: snap.data!),
);

// Sending:
room.send(textController.text);

// Older history when the list reaches the top:
if (room.hasMore && !room.isLoading) room.loadOlder();
```

## Failures and offline

- Each message gets up to `maxAttempts` tries (default 5), with delays
  doubling from `retryInitial` (1 s) to `retryMax` (30 s). Order is kept: a
  message waits for the one before it.
- After the last try it becomes `MessageStatus.failed` with its `error`, and
  the outbox moves on. Offer a button that calls `room.retry(clientId)` or
  `room.discard(clientId)`.
- `isRetryable` decides which errors are worth retrying. Return `false` for a
  validation error from the server, and the message fails at once.
- Call `room.pause()` when the device goes offline and `room.resume()` when it
  comes back. `resume()` also skips a pending retry wait. Pairs well with
  [net_quality](https://pub.dev/packages/net_quality).

## Keeping unsent messages

Implement `OutboxStorage` with any local store:

```dart
class PrefsOutboxStorage implements OutboxStorage<String> {
  @override
  Future<List<ChatMessage<String>>> load() async { /* decode from prefs */ }

  @override
  Future<void> save(List<ChatMessage<String>> pending) async { /* encode */ }
}
```

`ChatRoom` saves the unsent list whenever it changes and reloads it in
`restore()`. The same client IDs go out again, so the server's dedupe keeps a
message that was stored before the app died from appearing twice.

## Merge rules

`ChatMessage.mergedWith` is the core and is safe to call repeatedly:

| Field | Rule |
|---|---|
| `serverId`, `serverTime` | filled from whichever side has them |
| `payload` | the server's version wins (edits) |
| `status` | the further one wins; a server confirmation lifts `failed` to `sent` |
| `deleted` | once true, stays true |

## Typing indicator

```dart
final typing = TypingThrottle(onTyping: (on) => api.setTyping(roomId, on));
textController.addListener(typing.keystroke);
// after sending:
typing.stop();
```

## License

MIT
