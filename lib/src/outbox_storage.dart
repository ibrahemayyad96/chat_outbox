import 'chat_message.dart';

/// Keeps unsent messages across app restarts.
///
/// `ChatRoom` saves the full list of unconfirmed outgoing messages every time
/// it changes, and loads it once in `ChatRoom.restore`. Back it with
/// shared_preferences, Hive, sqflite or a file; you choose how to encode
/// payloads.
abstract interface class OutboxStorage<P> {
  /// Returns the messages saved last time, or an empty list.
  Future<List<ChatMessage<P>>> load();

  /// Replaces the saved messages with [pending].
  Future<void> save(List<ChatMessage<P>> pending);
}

/// An [OutboxStorage] that lives in memory. Useful for tests and for apps
/// that don't need unsent messages to survive a restart.
class InMemoryOutboxStorage<P> implements OutboxStorage<P> {
  /// Creates empty storage.
  InMemoryOutboxStorage();

  List<ChatMessage<P>> _saved = const [];

  /// What was saved last.
  List<ChatMessage<P>> get saved => _saved;

  @override
  Future<List<ChatMessage<P>>> load() async => _saved;

  @override
  Future<void> save(List<ChatMessage<P>> pending) async {
    _saved = List.unmodifiable(pending);
  }
}
