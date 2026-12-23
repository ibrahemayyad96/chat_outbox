import 'dart:math';

/// Where a message is in its life. Later values outrank earlier ones, except
/// [failed], which only the local outbox sets.
enum MessageStatus {
  /// Could not be sent after every retry. Call `ChatRoom.retry` to try again.
  failed,

  /// Shown optimistically, waiting in the outbox or on the wire.
  sending,

  /// Stored by the server.
  sent,

  /// Reached the other side's device.
  delivered,

  /// Seen by the other side.
  read;

  /// Ordering used when merging: a status never moves backwards.
  int get rank => index;
}

/// One chat message, with payload type [P] (text, a sealed class of message
/// kinds, a map...).
///
/// Identity: [clientId] is created on the sending device and travels with
/// the message forever; the server must store it and use it to ignore
/// duplicate sends. [serverId] and [serverTime] are set by the server.
class ChatMessage<P> {
  /// Creates a message. Most apps build incoming messages with this and let
  /// `ChatRoom.send` build outgoing ones.
  const ChatMessage({
    required this.clientId,
    required this.senderId,
    required this.payload,
    required this.localTime,
    this.serverId,
    this.serverTime,
    this.status = MessageStatus.sent,
    this.deleted = false,
    this.attempts = 0,
    this.error,
  });

  /// Created by the sender's device. Never changes.
  final String clientId;

  /// Assigned by the server, or `null` until acknowledged.
  final String? serverId;

  /// Who wrote it.
  final String senderId;

  /// The content.
  final P payload;

  /// When the sender's device created it. Only used to order messages that
  /// the server hasn't stamped yet.
  final DateTime localTime;

  /// The server's timestamp, the single source of truth for ordering.
  final DateTime? serverTime;

  /// Delivery state.
  final MessageStatus status;

  /// A tombstone: the message was deleted and must not come back.
  final bool deleted;

  /// How many send attempts the outbox made.
  final int attempts;

  /// The last send error, when [status] is [MessageStatus.failed].
  final Object? error;

  /// Whether the server has acknowledged this message.
  bool get isConfirmed => serverTime != null;

  /// A copy with the given fields replaced. Pass `clearError: true` to drop
  /// [error].
  ChatMessage<P> copyWith({
    String? serverId,
    P? payload,
    DateTime? serverTime,
    MessageStatus? status,
    bool? deleted,
    int? attempts,
    Object? error,
    bool clearError = false,
  }) =>
      ChatMessage<P>(
        clientId: clientId,
        senderId: senderId,
        payload: payload ?? this.payload,
        localTime: localTime,
        serverId: serverId ?? this.serverId,
        serverTime: serverTime ?? this.serverTime,
        status: status ?? this.status,
        deleted: deleted ?? this.deleted,
        attempts: attempts ?? this.attempts,
        error: clearError ? null : (error ?? this.error),
      );

  /// Merges a newer view of the same message (from the server, a realtime
  /// listener or an acknowledgement) into this one.
  ///
  /// The rules make merging idempotent and order-independent:
  /// server fields fill in and win, status only moves forward, a tombstone
  /// stays a tombstone, and a server confirmation clears a local failure.
  ChatMessage<P> mergedWith(ChatMessage<P> other) {
    final confirmed = other.isConfirmed || isConfirmed;
    var nextStatus = other.status.rank > status.rank ? other.status : status;
    if (confirmed && nextStatus.rank < MessageStatus.sent.rank) {
      nextStatus = MessageStatus.sent;
    }
    return ChatMessage<P>(
      clientId: clientId,
      senderId: senderId,
      payload: other.isConfirmed ? other.payload : payload,
      localTime: localTime,
      serverId: other.serverId ?? serverId,
      serverTime: other.serverTime ?? serverTime,
      status: nextStatus,
      deleted: deleted || other.deleted,
      attempts: attempts > other.attempts ? attempts : other.attempts,
      error: nextStatus == MessageStatus.failed ? (other.error ?? error) : null,
    );
  }

  /// The order of a conversation: confirmed messages by server time (then
  /// server ID to break ties), followed by unconfirmed ones in the order
  /// they were written.
  static int compare(ChatMessage<Object?> a, ChatMessage<Object?> b) {
    final at = a.serverTime, bt = b.serverTime;
    if (at != null && bt != null) {
      final c = at.compareTo(bt);
      if (c != 0) return c;
      return (a.serverId ?? a.clientId).compareTo(b.serverId ?? b.clientId);
    }
    if (at != null) return -1;
    if (bt != null) return 1;
    final c = a.localTime.compareTo(b.localTime);
    return c != 0 ? c : a.clientId.compareTo(b.clientId);
  }

  @override
  String toString() => 'ChatMessage($clientId, server: $serverId, '
      '${status.name}${deleted ? ', deleted' : ''}, $payload)';
}

final _random = Random.secure();

/// A random 128-bit ID as 32 hex characters. The default client ID.
String randomClientId() {
  final buffer = StringBuffer();
  for (var i = 0; i < 4; i++) {
    buffer.write(_random.nextInt(1 << 32).toRadixString(16).padLeft(8, '0'));
  }
  return buffer.toString();
}
