import 'dart:async';

/// Sends "typing" signals without flooding the backend.
///
/// Call [keystroke] on every text change. The throttle calls [onTyping]
/// with `true` at most once per [interval] while the user types, and with
/// `false` once they stop for [idle] or you call [stop] (for example after
/// sending).
class TypingThrottle {
  /// Creates a throttle.
  TypingThrottle({
    required this.onTyping,
    this.interval = const Duration(seconds: 3),
    this.idle = const Duration(seconds: 4),
    DateTime Function()? clock,
  }) : _now = clock ?? DateTime.now;

  /// Receives the signal to publish.
  final void Function(bool typing) onTyping;

  /// Minimum gap between two `true` signals.
  final Duration interval;

  /// Silence after which `false` is sent.
  final Duration idle;

  final DateTime Function() _now;
  DateTime? _lastSent;
  Timer? _idleTimer;
  bool _typing = false;

  /// Whether a `true` signal is currently in effect.
  bool get isTyping => _typing;

  /// Records a keystroke.
  void keystroke() {
    final now = _now();
    final last = _lastSent;
    if (!_typing || last == null || now.difference(last) >= interval) {
      _typing = true;
      _lastSent = now;
      onTyping(true);
    }
    _idleTimer?.cancel();
    _idleTimer = Timer(idle, stop);
  }

  /// Sends `false` now if typing was signalled.
  void stop() {
    _idleTimer?.cancel();
    _idleTimer = null;
    if (!_typing) return;
    _typing = false;
    _lastSent = null;
    onTyping(false);
  }

  /// Cancels the timer without sending anything.
  void dispose() => _idleTimer?.cancel();
}
