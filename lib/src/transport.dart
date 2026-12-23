import 'chat_message.dart';

/// What the server returns when it stores a message.
class SendReceipt {
  /// Creates a receipt.
  const SendReceipt({required this.serverId, required this.serverTime});

  /// The server's ID for the message.
  final String serverId;

  /// The server's timestamp for the message.
  final DateTime serverTime;
}

/// A position in the history, for keyset pagination: "messages strictly
/// older than this one".
///
/// Keyset pagination stays correct while new messages arrive, unlike page
/// numbers or offsets, which skip or repeat messages when the list moves.
class PageCursor {
  /// Creates a cursor.
  const PageCursor({required this.serverTime, required this.serverId});

  /// Server time of the oldest message already loaded.
  final DateTime serverTime;

  /// Server ID of that message, to break ties between equal timestamps.
  final String serverId;

  @override
  String toString() => 'PageCursor($serverTime, $serverId)';
}

/// One page of history.
class ChatPage<P> {
  /// Creates a page.
  const ChatPage({required this.messages, required this.hasMore});

  /// Messages, in any order.
  final List<ChatMessage<P>> messages;

  /// Whether older messages exist.
  final bool hasMore;
}

/// Connects a `ChatRoom` to your backend (REST, Firebase, WebSocket...).
abstract interface class ChatTransport<P> {
  /// Stores [message] on the server.
  ///
  /// Must be **idempotent on `message.clientId`**: if the server already has
  /// a message with that client ID, return its receipt instead of storing a
  /// second copy. Retries after a timeout rely on this.
  ///
  /// Throw to signal failure; `ChatRoom` decides whether to retry.
  Future<SendReceipt> send(ChatMessage<P> message);

  /// Loads up to [limit] messages older than [before] (or the newest ones
  /// when [before] is `null`).
  ///
  /// Order by `(serverTime, serverId)` on the server, for example
  /// `WHERE (server_time, id) < (?, ?) ORDER BY server_time DESC, id DESC`.
  Future<ChatPage<P>> fetchPage({PageCursor? before, required int limit});
}
