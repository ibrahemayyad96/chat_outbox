import 'dart:async';

import 'package:chat_outbox/chat_outbox.dart';
import 'package:fake_async/fake_async.dart';
import 'package:test/test.dart';

import 'fakes.dart';

void main() {
  late FakeServer server;
  var ids = 0;

  ChatRoom<String> room(
          {OutboxStorage<String>? storage, int maxAttempts = 5}) =>
      ChatRoom<String>(
        transport: server,
        selfId: 'me',
        storage: storage,
        pageSize: 3,
        maxAttempts: maxAttempts,
        idGenerator: () => 'local-${++ids}',
        clock: () => DateTime.utc(2026, 6, 1, 12, 0, ids),
      );

  List<String> texts(ChatRoom<String> r) =>
      [for (final m in r.messages) m.payload];

  setUp(() {
    server = FakeServer();
    ids = 0;
  });

  test('send shows the message at once, then confirms it', () async {
    final r = room();
    final m = r.send('hi');
    expect(r.messages.single.status, MessageStatus.sending);
    expect(m.clientId, 'local-1');
    await pumpEventQueue();
    final confirmed = r.messages.single;
    expect(confirmed.status, MessageStatus.sent);
    expect(confirmed.serverId, 's1');
    expect(confirmed.isConfirmed, isTrue);
    expect(r.pending, isEmpty);
  });

  test('outbox sends in the order written', () async {
    final r = room();
    server.gate = Completer();
    r
      ..send('one')
      ..send('two')
      ..send('three');
    expect(server.sendCalls, ['local-1'], reason: 'one at a time');
    server.gate!.complete();
    await pumpEventQueue();
    expect(server.sendCalls, ['local-1', 'local-2', 'local-3']);
    expect(texts(r), ['one', 'two', 'three']);
    final times = [for (final m in r.messages) m.serverTime!];
    expect(times, orderedEquals([...times]..sort()));
  });

  test('realtime echo of my own message does not duplicate it', () async {
    final r = room();
    server.gate = Completer();
    final m = r.send('hello');
    // The realtime listener sees the stored message before the ack returns.
    r.upsert(m.copyWith(
        serverId: 's9',
        serverTime: DateTime.utc(2026, 6, 1, 13),
        status: MessageStatus.sent));
    expect(r.messages, hasLength(1));
    expect(r.messages.single.serverId, 's9');
    server.gate!.complete();
    await pumpEventQueue();
    expect(r.messages, hasLength(1));
  });

  test('upsert is idempotent and order-independent', () {
    final r = room();
    final a = server.addFromOther('a');
    final delivered = a.copyWith(status: MessageStatus.delivered);
    final read = a.copyWith(status: MessageStatus.read);
    r.upsertAll([read, a, delivered, a, read]);
    expect(r.messages, hasLength(1));
    expect(r.messages.single.status, MessageStatus.read,
        reason: 'status never moves backwards');
  });

  test('matches by server id when client id differs', () {
    final r = room();
    final a = server.addFromOther('a');
    r.upsert(a);
    r.upsert(ChatMessage<String>(
      clientId: 'other',
      serverId: a.serverId,
      senderId: 'bob',
      payload: 'a (edited)',
      localTime: a.localTime,
      serverTime: a.serverTime,
    ));
    expect(texts(r), ['a (edited)']);
  });

  test('tombstones remove a message for good', () {
    final r = room();
    final a = server.addFromOther('a');
    r.upsert(a);
    r.upsert(a.copyWith(deleted: true));
    expect(r.messages, isEmpty);
    r.upsert(a); // a late, stale copy
    expect(r.messages, isEmpty);
  });

  test('orders by server time, pending messages last', () async {
    final r = room();
    server.gate = Completer();
    r.send('mine, pending');
    final b = server.addFromOther('from bob');
    r.upsert(b);
    expect(texts(r), ['from bob', 'mine, pending']);
    server.gate!.complete();
    await pumpEventQueue();
    expect(texts(r), ['from bob', 'mine, pending']);
  });

  test('retries transient errors with backoff, keeping order', () {
    fakeAsync((async) {
      final r = room();
      server.failures.addAll([StateError('timeout'), StateError('timeout')]);
      r
        ..send('one')
        ..send('two');
      async.flushMicrotasks();
      expect(server.sendCalls, ['local-1']);
      async.elapse(const Duration(seconds: 1)); // 1st retry
      expect(server.sendCalls, ['local-1', 'local-1']);
      async.elapse(const Duration(seconds: 2)); // 2nd retry succeeds
      expect(server.sendCalls, ['local-1', 'local-1', 'local-1', 'local-2']);
      expect(r.messages.map((m) => m.status), everyElement(MessageStatus.sent));
    });
  });

  test('a retry after a lost ack does not create a duplicate', () async {
    // The server stored the message but the answer never arrived.
    final r = room();
    final m = r.send('once');
    await pumpEventQueue();
    server.sendCalls.clear();
    final again = await server.send(m);
    expect(again.serverId, r.messages.single.serverId);
    expect(server.stored, hasLength(1));
  });

  test('gives up after maxAttempts, then retry() sends again', () {
    fakeAsync((async) {
      final r = room(maxAttempts: 2);
      server.failures.addAll([StateError('x'), StateError('y')]);
      r
        ..send('lost')
        ..send('next');
      async.elapse(const Duration(seconds: 5));
      final lost = r.find('local-1')!;
      expect(lost.status, MessageStatus.failed);
      expect(lost.error, isA<StateError>());
      expect(r.find('local-2')!.status, MessageStatus.sent,
          reason: 'the outbox moved on');
      r.retry('local-1');
      async.elapse(const Duration(seconds: 1));
      expect(r.find('local-1')!.status, MessageStatus.sent);
    });
  });

  test('non-retryable errors fail at once', () {
    fakeAsync((async) {
      final r = ChatRoom<String>(
        transport: server,
        selfId: 'me',
        isRetryable: (e) => e is! ArgumentError,
      );
      server.failures.add(ArgumentError('too long'));
      final m = r.send('x' * 10);
      async.flushMicrotasks();
      expect(r.find(m.clientId)!.status, MessageStatus.failed);
      expect(server.sendCalls, hasLength(1));
    });
  });

  test('pause queues, resume sends', () async {
    final r = room()..pause();
    r
      ..send('a')
      ..send('b');
    await pumpEventQueue();
    expect(server.sendCalls, isEmpty);
    expect(r.pending, hasLength(2));
    r.resume();
    await pumpEventQueue();
    expect(server.sendCalls, hasLength(2));
  });

  test('discard removes an unsent message', () async {
    final r = room()..pause();
    final m = r.send('oops');
    expect(r.discard(m.clientId), isTrue);
    expect(r.messages, isEmpty);
    r.resume();
    await pumpEventQueue();
    expect(server.sendCalls, isEmpty);
  });

  test('unsent messages survive a restart', () async {
    final storage = InMemoryOutboxStorage<String>();
    final first = room(storage: storage)..pause();
    first
      ..send('draft 1')
      ..send('draft 2');
    await pumpEventQueue();
    expect(storage.saved.map((m) => m.payload), ['draft 1', 'draft 2']);
    await first.dispose();

    final second = room(storage: storage);
    await second.restore();
    await pumpEventQueue();
    expect(server.sendCalls, ['local-1', 'local-2']);
    expect(
        second.messages.map((m) => m.status), everyElement(MessageStatus.sent));
    expect(storage.saved, isEmpty);
  });

  test('keyset pagination loads older pages without gaps or repeats', () async {
    for (var i = 1; i <= 7; i++) {
      server.addFromOther('m$i');
    }
    final r = room();
    await r.loadOlder();
    expect(texts(r), ['m5', 'm6', 'm7']);
    expect(server.pageCalls.single, isNull);
    // A new message arrives between pages: offsets would now be wrong.
    r.upsert(server.addFromOther('m8'));
    await r.loadOlder();
    expect(texts(r), ['m2', 'm3', 'm4', 'm5', 'm6', 'm7', 'm8']);
    expect(server.pageCalls.last!.serverId, 's5');
    expect(r.hasMore, isTrue);
    await r.loadOlder();
    expect(texts(r).first, 'm1');
    expect(r.hasMore, isFalse);
    await r.loadOlder();
    expect(server.pageCalls, hasLength(3), reason: 'no call once exhausted');
  });

  test('concurrent loadOlder calls share one request', () async {
    for (var i = 1; i <= 5; i++) {
      server.addFromOther('m$i');
    }
    final r = room();
    await Future.wait([r.loadOlder(), r.loadOlder(), r.loadOlder()]);
    expect(server.pageCalls, hasLength(1));
  });

  test('read receipts: markStatus and markUpTo only move forward', () async {
    final r = room();
    r
      ..send('a')
      ..send('b')
      ..send('c');
    await pumpEventQueue();
    final b = r.messages[1];
    r.markStatus(r.messages[0].serverId!, MessageStatus.delivered);
    r.markUpTo('me', b.serverTime!);
    expect(r.messages.map((m) => m.status), [
      MessageStatus.read,
      MessageStatus.read,
      MessageStatus.sent,
    ]);
    r.markStatus(r.messages[0].clientId, MessageStatus.delivered);
    expect(r.messages[0].status, MessageStatus.read);
  });

  test('changes stream emits sorted snapshots', () async {
    final r = room();
    final seen = <List<String>>[];
    r.changes.listen((list) => seen.add([for (final m in list) m.payload]));
    r.send('x');
    await pumpEventQueue();
    expect(seen.first, ['x']);
    expect(() => r.messages.add(r.messages.first), throwsUnsupportedError);
  });

  test('dispose stops the outbox', () async {
    final r = room()..pause();
    r.send('later');
    await r.dispose();
    expect(() => r.send('x'), throwsStateError);
  });
}
