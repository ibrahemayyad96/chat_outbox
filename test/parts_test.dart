import 'package:chat_outbox/chat_outbox.dart';
import 'package:fake_async/fake_async.dart';
import 'package:test/test.dart';

void main() {
  group('ChatMessage.mergedWith', () {
    final base = ChatMessage<String>(
      clientId: 'c1',
      senderId: 'me',
      payload: 'hi',
      localTime: DateTime.utc(2026),
      status: MessageStatus.failed,
      error: 'timeout',
    );

    test('server confirmation clears a local failure', () {
      final merged = base.mergedWith(base.copyWith(
          serverId: 's1',
          serverTime: DateTime.utc(2026, 1, 2),
          status: MessageStatus.sending));
      expect(merged.status, MessageStatus.sent);
      expect(merged.error, isNull);
      expect(merged.serverId, 's1');
    });

    test('merging is idempotent', () {
      final server = base.copyWith(
          serverId: 's1',
          serverTime: DateTime.utc(2026, 1, 2),
          status: MessageStatus.delivered);
      final once = base.mergedWith(server);
      final twice = once.mergedWith(server);
      expect(twice.status, once.status);
      expect(twice.serverId, once.serverId);
    });
  });

  test('randomClientId is 32 hex chars and unique', () {
    final ids = {for (var i = 0; i < 1000; i++) randomClientId()};
    expect(ids, hasLength(1000));
    expect(ids.first, matches(RegExp(r'^[0-9a-f]{32}$')));
  });

  test('compare: equal times break ties by server id', () {
    final t = DateTime.utc(2026);
    ChatMessage<String> m(String id) => ChatMessage(
        clientId: 'c$id',
        serverId: id,
        senderId: 'x',
        payload: id,
        localTime: t,
        serverTime: t);
    final list = [m('b'), m('a'), m('c')]..sort(ChatMessage.compare);
    expect(list.map((e) => e.serverId), ['a', 'b', 'c']);
  });

  group('TypingThrottle', () {
    test('throttles true and sends false after idle', () {
      fakeAsync((async) {
        var now = DateTime.utc(2026);
        final signals = <bool>[];
        final t = TypingThrottle(onTyping: signals.add, clock: () => now);
        for (var i = 0; i < 10; i++) {
          t.keystroke();
          now = now.add(const Duration(milliseconds: 500));
          async.elapse(const Duration(milliseconds: 500));
        }
        expect(signals, [true, true], reason: 'once per 3 s over 5 s');
        async.elapse(const Duration(seconds: 4));
        expect(signals, [true, true, false]);
        expect(t.isTyping, isFalse);
      });
    });

    test('stop sends false once', () {
      final signals = <bool>[];
      final t = TypingThrottle(onTyping: signals.add)..keystroke();
      t
        ..stop()
        ..stop();
      expect(signals, [true, false]);
      t.dispose();
    });
  });
}
