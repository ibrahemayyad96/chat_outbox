// A full send / receive / page cycle against an in-memory backend:
//   dart run example/main.dart
import 'dart:async';
import 'dart:math';

import 'package:chat_outbox/chat_outbox.dart';

/// Stands in for your REST API or Firebase. Flaky on purpose: the first
/// send times out, to show retries.
class DemoBackend implements ChatTransport<String> {
  final _stored = <String, ChatMessage<String>>{};
  final _random = Random(7);
  var _time = DateTime.utc(2026, 12, 1, 9);
  var _id = 0;
  var _failNext = true;

  /// Messages pushed by "the server" in real time.
  final realtime = StreamController<ChatMessage<String>>.broadcast();

  void seed(int count) {
    for (var i = 1; i <= count; i++) {
      _store(ChatMessage(
        clientId: 'seed-$i',
        senderId: 'sara',
        payload: 'old message $i',
        localTime: _time,
      ));
    }
  }

  ChatMessage<String> _store(ChatMessage<String> m) {
    _time = _time.add(Duration(seconds: 1 + _random.nextInt(5)));
    final stored = m.copyWith(
        serverId: 'msg-${++_id}',
        serverTime: _time,
        status: MessageStatus.sent);
    return _stored[m.clientId] = stored;
  }

  @override
  Future<SendReceipt> send(ChatMessage<String> message) async {
    await Future<void>.delayed(const Duration(milliseconds: 50));
    if (_failNext) {
      _failNext = false;
      throw TimeoutException('first send times out');
    }
    // Idempotent on clientId: a retry never stores a second copy.
    final stored = _stored[message.clientId] ?? _store(message);
    realtime.add(stored); // the echo every realtime backend sends
    return SendReceipt(
        serverId: stored.serverId!, serverTime: stored.serverTime!);
  }

  @override
  Future<ChatPage<String>> fetchPage(
      {PageCursor? before, required int limit}) async {
    final all = _stored.values.toList()..sort(ChatMessage.compare);
    final older = before == null
        ? all
        : all.where((m) => m.serverTime!.isBefore(before.serverTime)).toList();
    final start = max(0, older.length - limit);
    return ChatPage(messages: older.sublist(start), hasMore: start > 0);
  }
}

Future<void> main() async {
  final backend = DemoBackend()..seed(8);
  final room = ChatRoom<String>(
    transport: backend,
    selfId: 'me',
    pageSize: 4,
    retryInitial: const Duration(milliseconds: 200),
  );
  backend.realtime.stream.listen(room.upsert);

  await room.loadOlder();
  print('First page: ${room.messages.map((m) => m.payload).toList()}');

  room.send('Hi Sara!');
  room.send('Are we still on for Thursday?');
  print('Right after send: ${_describe(room)}');

  await Future<void>.delayed(const Duration(seconds: 1));
  print('After the outbox ran: ${_describe(room)}');

  room.markUpTo('me', room.messages.last.serverTime!);
  print('After Sara read them: ${_describe(room)}');

  await room.loadOlder();
  print('${room.messages.length} messages loaded, more: ${room.hasMore}');
  await room.dispose();
  await backend.realtime.close();
}

String _describe(ChatRoom<String> room) => room.messages
    .where((m) => m.senderId == 'me')
    .map((m) => '"${m.payload}" ${m.status.name}')
    .join(', ');
