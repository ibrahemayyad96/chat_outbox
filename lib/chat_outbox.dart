/// A backend-agnostic sync engine for chat: optimistic sends, a retrying
/// ordered outbox, idempotent merging of realtime updates, server-time
/// ordering and keyset pagination.
library;

export 'src/chat_message.dart';
export 'src/chat_room.dart';
export 'src/outbox_storage.dart';
export 'src/transport.dart';
export 'src/typing_throttle.dart';
