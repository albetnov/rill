part of 'tracked.dart';

/// Private boundary around Alien Signals' low-level Element tracking hooks.
final class _AlienSignalsBuildTracker {
  _AlienSignalsBuildTracker(this._element);

  final ComponentElement _element;
  late final EffectNode<void> _subscriber = EffectNode<void>(
    flags: ReactiveFlags.watching | ReactiveFlags.recursedCheck,
    fn: _onDependencyChanged,
  );

  void _onDependencyChanged() {
    // Alien Signals unlinks a subscriber before calling it. Restore the old
    // links until Flutter can legally rebuild and collect the next dependency set.
    final dependencies = <ReactiveNode>[];
    for (var node = _subscriber.deps; node != null; node = node.nextDep) {
      dependencies.add(node.dep);
    }
    for (final dependency in dependencies) {
      link(dependency, _subscriber, cycle);
    }
    scheduleMicrotask(() {
      if (_element.mounted) _element.markNeedsBuild();
    });
  }

  void track(Widget Function() build) {
    purgeDeps(_subscriber);
    _subscriber.flags = ReactiveFlags.watching | ReactiveFlags.recursedCheck;
    final previous = setActiveSub(_subscriber);
    try {
      build();
    } finally {
      setActiveSub(previous);
      _subscriber.flags &= ~ReactiveFlags.recursedCheck;
    }
  }

  void dispose() => stop(_subscriber);
}
