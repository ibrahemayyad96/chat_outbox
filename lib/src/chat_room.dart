import 'dart:async';
import 'dart:math' as math;

import 'chat_message.dart';
import 'outbox_storage.dart';
import 'transport.dart';

/// One conversation: the ordered message list, the outbox that sends your
/// messages, and the merge point for everything the server tells you.
///
/// ```dart
/// final room = ChatRoom<String>(transport: myTransport, selfId: 'me');
/// await room.restore();          // unsent messages from last time
/// await room.loadOlder();        // first page
/// realtime.onMessage(room.upsert);
/// room.send('Hello!');           // shows instantly, sent in order
/// ```
class ChatRoom<P> {
  /// Creates a room.
  ///
  /// [isRetryable] decides which send errors are retried; by default all
  /// are. Retries use exponential backoff from [retryInitial] up to
  /// [retryMax], at most [maxAttempts] attempts per message, after which the
  /// message is marked [MessageStatus.failed] and the outbox moves on.
  ChatRoom({
    required this.transport,
    required this.selfId,
    this.storage,
    this.pageSize = 30,
    this.maxAttempts = 5,
    this.retryInitial = const Duration(seconds: 1),
    this.retryMax = const Duration(seconds: 30),
    this.isRetryable,
    String Function()? idGenerator,
    DateTime Function()? clock,
  })  : assert(pageSize > 0),
        assert(maxAttempts > 0),
        _newId = idGenerator ?? randomClientId,
        _now = clock ?? DateTime.now;

  /// Your backend.
  final ChatTransport<P> transport;

  /// The current user's sender ID.
  final String selfId;

  /// Where unsent messages are kept across restarts. Optional.
  final OutboxStorage<P>? storage;

  /// Messages per history page.
  final int pageSize;

  /// Send attempts per message before it is marked failed.
  final int maxAttempts;

  /// First retry delay.
  final Duration retryInitial;

  /// Largest retry delay.
  final Duration retryMax;

  /// Which send errors are worth retrying. `null` retries every error.
  final bool Function(Object error)? isRetryable;

  final String Function() _newId;
  final DateTime Function() _now;

  final _byClientId = <String, ChatMessage<P>>{};
  final _clientIdByServerId = <String, String>{};
  final _queue = <String>[]; // client IDs waiting to be sent, in order
  final _controller = StreamController<List<ChatMessage<P>>>.broadcast();

  List<ChatMessage<P>> _sorted = const [];
  bool _hasMore = true;
  Future<void>? _loading;
  bool _paused = false;
  bool _draining = false;
  bool _disposed = false;
  Completer<void>? _wake;
  Timer? _retryTimer;

  /// Every change to the visible list. Broadcast; read [messages] for the
  /// current value.
  Stream<List<ChatMessage<P>>> get changes => _controller.stream;

  /// The visible messages, oldest first, tombstones excluded. Unmodifiable.
  List<ChatMessage<P>> get messages => _sorted;

  /// Whether older history may exist on the server.
  bool get hasMore => _hasMore;

  /// Whether a page is being loaded.
  bool get isLoading => _loading != null;

  /// Whether the outbox is paused.
  bool get isPaused => _paused;

  /// Messages the outbox still has to send, in order.
  List<ChatMessage<P>> get pending =>
      [for (final id in _queue) _byClientId[id]!];

  /// Looks a message up by client or server ID.
  ChatMessage<P>? find(String id) =>
      _byClientId[id] ?? _byClientId[_clientIdByServerId[id]];

  // ---------------------------------------------------------------- sending

  /// Adds a message from the current user. It appears at once with
  /// [MessageStatus.sending] and the outbox sends it after the ones before
  /// it. Returns the optimistic message.
  ChatMessage<P> send(P payload) {
    _checkNotDisposed();
    final message = ChatMessage<P>(
      clientId: _newId(),
      senderId: selfId,
      payload: payload,
      localTime: _now(),
      status: MessageStatus.sending,
    );
    _put(message);
    _queue.add(message.clientId);
    _changed(persist: true);
    _drain();
    return message;
  }

  /// Sends a failed message again.
  void retry(String clientId) {
    final m = _byClientId[clientId];
    if (m == null || m.status != MessageStatus.failed) return;
    _put(m.copyWith(
        status: MessageStatus.sending, attempts: 0, clearError: true));
    _queue.add(clientId);
    _changed(persist: true);
    _drain();
  }

  /// Removes a message that the server never confirmed (a failed or queued
  /// one). Returns whether it was removed.
  bool discard(String clientId) {
    final m = _byClientId[clientId];
    if (m == null || m.isConfirmed) return false;
    _byClientId.remove(clientId);
    _queue.remove(clientId);
    _changed(persist: true);
    return true;
  }

  /// Stops sending, for example while offline. Messages keep queueing.
  void pause() => _paused = true;

  /// Resumes sending and skips any pending retry wait.
  void resume() {
    if (!_paused && _retryTimer == null) return;
    _paused = false;
    _retryTimer?.cancel();
    _retryTimer = null;
    _wakeUp();
    _drain();
  }

  /// Loads unsent messages saved by [storage] and queues them again.
  /// Call once, before sending anything.
  Future<void> restore() async {
    final store = storage;
    if (store == null) return;
    final saved = await store.load();
    for (final m in saved) {
      if (_byClientId.containsKey(m.clientId)) continue;
      final failed = m.status == MessageStatus.failed;
      _put(failed ? m : m.copyWith(status: MessageStatus.sending));
      if (!failed) _queue.add(m.clientId);
    }
    _changed();
    _drain();
  }

  Future<void> _drain() async {
    if (_draining) return;
    _draining = true;
    try {
      while (!_disposed && !_paused && _queue.isNotEmpty) {
        final id = _queue.first;
        final message = _byClientId[id];
        if (message == null || message.isConfirmed) {
          _queue.removeAt(0);
          continue;
        }
        final attempt = message.attempts + 1;
        _put(message.copyWith(attempts: attempt));
        try {
          final receipt = await transport.send(_byClientId[id]!);
          if (_disposed) return;
          _queue.remove(id);
          final current = _byClientId[id];
          if (current != null) {
            _merge(current.copyWith(
              serverId: receipt.serverId,
              serverTime: receipt.serverTime,
              status: MessageStatus.sent,
              clearError: true,
            ));
          }
          _changed(persist: true);
        } catch (error) {
          if (_disposed) return;
          final retryable = isRetryable?.call(error) ?? true;
          final current = _byClientId[id];
          if (current == null || current.isConfirmed) {
            // Confirmed meanwhile by a realtime update: nothing to retry.
            _queue.remove(id);
            _changed(persist: true);
            continue;
          }
          if (!retryable || attempt >= maxAttempts) {
            _queue.remove(id);
            _put(current.copyWith(status: MessageStatus.failed, error: error));
            _changed(persist: true);
            continue;
          }
          _put(current.copyWith(error: error));
          _changed();
          await _sleep(_retryDelay(attempt));
        }
      }
    } finally {
      _draining = false;
    }
  }

  Duration _retryDelay(int attempt) {
    final micros =
        retryInitial.inMicroseconds * math.pow(2, attempt - 1).toDouble();
    return Duration(
        microseconds:
            math.min(micros, retryMax.inMicroseconds.toDouble()).round());
  }

  Future<void> _sleep(Duration d) {
    final wake = _wake = Completer<void>();
    _retryTimer = Timer(d, () {
      _retryTimer = null;
      _wakeUp();
    });
    return wake.future;
  }

  void _wakeUp() {
    final wake = _wake;
    if (wake != null && !wake.isCompleted) wake.complete();
  }

  // ---------------------------------------------------------------- merging

  /// Merges a message from the server or a realtime listener.
  ///
  /// Safe to call any number of times, in any order, with the same message:
  /// it is matched by client ID or server ID, merged with
  /// [ChatMessage.mergedWith], and never duplicated. An echo of your own
  /// optimistic message replaces it in place. A tombstone (`deleted: true`)
  /// removes the message for good.
  void upsert(ChatMessage<P> incoming) {
    _checkNotDisposed();
    if (_merge(incoming)) _changed(persist: true);
  }

  /// Merges several messages with a single change notification.
  void upsertAll(Iterable<ChatMessage<P>> incoming) {
    _checkNotDisposed();
    var changed = false;
    for (final m in incoming) {
      changed = _merge(m) || changed;
    }
    if (changed) _changed(persist: true);
  }

  /// Moves one message's status forward (a delivery or read receipt).
  /// Ignored when the message is unknown or already further along.
  void markStatus(String id, MessageStatus status) {
    final m = find(id);
    if (m == null || status.rank <= m.status.rank) return;
    _put(m.copyWith(status: status));
    _changed();
  }

  /// Marks every confirmed message from [senderId] stamped at or before
  /// [upTo] as at least [status]. One call per "read up to" receipt.
  void markUpTo(String senderId, DateTime upTo,
      {MessageStatus status = MessageStatus.read}) {
    var changed = false;
    for (final m in _byClientId.values.toList()) {
      final t = m.serverTime;
      if (m.senderId == senderId &&
          t != null &&
          !t.isAfter(upTo) &&
          m.status.rank < status.rank) {
        _put(m.copyWith(status: status));
        changed = true;
      }
    }
    if (changed) _changed();
  }

  bool _merge(ChatMessage<P> incoming) {
    final existing = find(incoming.clientId) ??
        (incoming.serverId == null ? null : find(incoming.serverId!));
    if (existing == null) {
      _put(incoming);
      return true;
    }
    final merged = existing.mergedWith(incoming);
    if (_same(existing, merged)) return false;
    _put(merged);
    if (merged.isConfirmed) _queue.remove(merged.clientId);
    return true;
  }

  static bool _same(ChatMessage<Object?> a, ChatMessage<Object?> b) =>
      a.serverId == b.serverId &&
      a.serverTime == b.serverTime &&
      a.status == b.status &&
      a.deleted == b.deleted &&
      a.payload == b.payload &&
      a.attempts == b.attempts &&
      a.error == b.error;

  // ------------------------------------------------------------- pagination

  /// Loads the next page of older messages. Concurrent calls share one
  /// request. Does nothing once [hasMore] is false.
  Future<void> loadOlder() {
    _checkNotDisposed();
    if (!_hasMore) return Future.value();
    return _loading ??= _loadPage().whenComplete(() => _loading = null);
  }

  Future<void> _loadPage() async {
    final page =
        await transport.fetchPage(before: _oldestCursor(), limit: pageSize);
    if (_disposed) return;
    _hasMore = page.hasMore && page.messages.isNotEmpty;
    for (final m in page.messages) {
      _merge(m);
    }
    _changed(); // always notify, so listeners see hasMore change
  }

  PageCursor? _oldestCursor() {
    ChatMessage<P>? oldest;
    for (final m in _byClientId.values) {
      if (m.serverTime == null || m.serverId == null) continue;
      if (oldest == null || ChatMessage.compare(m, oldest) < 0) oldest = m;
    }
    return oldest == null
        ? null
        : PageCursor(
            serverTime: oldest.serverTime!, serverId: oldest.serverId!);
  }

  // -------------------------------------------------------------- internals

  void _put(ChatMessage<P> m) {
    _byClientId[m.clientId] = m;
    final serverId = m.serverId;
    if (serverId != null) _clientIdByServerId[serverId] = m.clientId;
  }

  void _changed({bool persist = false}) {
    if (_disposed) return;
    final visible = _byClientId.values.where((m) => !m.deleted).toList()
      ..sort(ChatMessage.compare);
    _sorted = List.unmodifiable(visible);
    _controller.add(_sorted);
    if (persist) _persist();
  }

  void _persist() {
    final store = storage;
    if (store == null) return;
    final unsent = _byClientId.values
        .where((m) => m.senderId == selfId && !m.isConfirmed && !m.deleted)
        .toList()
      ..sort(ChatMessage.compare);
    unawaited(store.save(unsent));
  }

  void _checkNotDisposed() {
    if (_disposed) throw StateError('ChatRoom used after dispose()');
  }

  /// Stops the outbox and closes [changes]. Unsent messages stay in
  /// [storage].
  Future<void> dispose() async {
    _disposed = true;
    _retryTimer?.cancel();
    _wakeUp();
    await _controller.close();
  }
}
