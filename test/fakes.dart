import 'dart:async';

import 'package:chat_outbox/chat_outbox.dart';

/// An in-memory server that dedupes by client ID, like a real one should.
class FakeServer implements ChatTransport<String> {
  FakeServer({DateTime? start}) : _clock = start ?? DateTime.utc(2026, 1, 1);

  DateTime _clock;
  int _nextId = 1;
  final stored = <String, ChatMessage<String>>{}; // by clientId
  final sendCalls = <String>[];
  final pageCalls = <PageCursor?>[];

  /// Errors to throw on the next sends, one per call.
  final failures = <Object>[];

  /// When set, sends wait for this before answering.
  Completer<void>? gate;

  ChatMessage<String> addFromOther(String text, {String sender = 'bob'}) {
    _clock = _clock.add(const Duration(seconds: 1));
    final id = 's${_nextId++}';
    final m = ChatMessage<String>(
      clientId: 'c-$id',
      serverId: id,
      senderId: sender,
      payload: text,
      localTime: _clock,
      serverTime: _clock,
    );
    stored[m.clientId] = m;
    return m;
  }

  @override
  Future<SendReceipt> send(ChatMessage<String> message) async {
    sendCalls.add(message.clientId);
    await gate?.future;
    if (failures.isNotEmpty) throw failures.removeAt(0);
    final existing = stored[message.clientId];
    if (existing != null) {
      return SendReceipt(
          serverId: existing.serverId!, serverTime: existing.serverTime!);
    }
    _clock = _clock.add(const Duration(seconds: 1));
    final id = 's${_nextId++}';
    stored[message.clientId] = message.copyWith(
        serverId: id, serverTime: _clock, status: MessageStatus.sent);
    return SendReceipt(serverId: id, serverTime: _clock);
  }

  @override
  Future<ChatPage<String>> fetchPage(
      {PageCursor? before, required int limit}) async {
    pageCalls.add(before);
    final all = stored.values.toList()..sort(ChatMessage.compare);
    final older = before == null
        ? all
        : all.where((m) {
            final c = m.serverTime!.compareTo(before.serverTime);
            return c < 0 ||
                (c == 0 && m.serverId!.compareTo(before.serverId) < 0);
          }).toList();
    final start = older.length > limit ? older.length - limit : 0;
    return ChatPage(messages: older.sublist(start), hasMore: start > 0);
  }
}
