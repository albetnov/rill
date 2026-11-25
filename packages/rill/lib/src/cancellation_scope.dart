/// A cooperative cancellation scope with parent-to-child propagation.
final class CancellationScope {
  CancellationScope([CancellationScope? parent]) : _parent = parent {
    parent?._children.add(this);
    if (parent?.isCancelled ?? false) cancel(parent!.reason);
  }

  final CancellationScope? _parent;
  final Set<CancellationScope> _children = {};
  final Set<void Function(Object?)> _listeners = {};
  bool _isCancelled = false;
  Object? _reason;

  /// Whether cancellation has been requested.
  bool get isCancelled => _isCancelled || (_parent?.isCancelled ?? false);

  /// The cancellation reason, if any.
  Object? get reason => _reason ?? _parent?.reason;

  /// Registers [listener] until cancellation or the returned cleanup runs.
  void Function() onCancel(void Function(Object?) listener) {
    if (isCancelled) {
      listener(reason);
      return () {};
    }
    _listeners.add(listener);
    return () => _listeners.remove(listener);
  }

  /// Requests cancellation and notifies children and listeners once.
  void cancel([Object? reason]) {
    if (_isCancelled) return;
    _isCancelled = true;
    _reason = reason;
    for (final child in List<CancellationScope>.of(_children)) {
      child.cancel(reason);
    }
    for (final listener in List<void Function(Object?)>.of(_listeners)) {
      listener(reason);
    }
    _listeners.clear();
    _parent?._children.remove(this);
    _children.clear();
  }
}
