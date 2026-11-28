import 'dart:async';

/// A cooperative cancellation scope with parent-to-child propagation.
final class CancellationScope {
  CancellationScope([CancellationScope? parent]) : _parent = parent {
    if (parent != null) (parent._children ??= <CancellationScope>{}).add(this);
    if (parent?.isCancelled ?? false) cancel(parent!.reason);
  }

  final CancellationScope? _parent;
  Set<CancellationScope>? _children;
  Set<void Function(Object?)>? _listeners;
  bool _isCancelled = false;
  Object? _reason;

  /// Whether cancellation has been requested.
  bool get isCancelled => _isCancelled || (_parent?.isCancelled ?? false);

  /// The cancellation reason, if any.
  Object? get reason => _reason ?? _parent?.reason;

  /// Throws the cancellation reason when this scope has been cancelled.
  void throwIfCancelled() {
    if (isCancelled) {
      Error.throwWithStackTrace(
        reason ?? StateError('Operation cancelled'),
        StackTrace.current,
      );
    }
  }

  /// Waits for [duration] unless this scope is cancelled first.
  Future<void> delay(Duration duration) async {
    throwIfCancelled();
    final cancelled = Completer<void>();
    Timer? timer;
    final remove = onCancel((_) {
      timer?.cancel();
      if (!cancelled.isCompleted) cancelled.complete();
    });
    try {
      timer = Timer(duration, () {
        if (!cancelled.isCompleted) cancelled.complete();
      });
      await cancelled.future;
      throwIfCancelled();
    } finally {
      timer?.cancel();
      remove();
    }
  }

  /// Registers [listener] until cancellation or the returned cleanup runs.
  void Function() onCancel(void Function(Object?) listener) {
    if (isCancelled) {
      listener(reason);
      return () {};
    }
    (_listeners ??= <void Function(Object?)>{}).add(listener);
    return () => _listeners?.remove(listener);
  }

  /// Requests cancellation and notifies children and listeners once.
  void cancel([Object? reason]) {
    if (_isCancelled) return;
    _isCancelled = true;
    _reason = reason;
    for (final child in List<CancellationScope>.of(_children ?? const {})) {
      child.cancel(reason);
    }
    for (final listener in List<void Function(Object?)>.of(
      _listeners ?? const {},
    )) {
      listener(reason);
    }
    _listeners?.clear();
    _parent?._children?.remove(this);
    _children?.clear();
  }
}
