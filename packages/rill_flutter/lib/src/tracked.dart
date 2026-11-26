import 'dart:async';

import 'package:alien_signals/preset.dart'
    show EffectNode, cycle, link, purgeDeps, setActiveSub, stop;
import 'package:alien_signals/system.dart' show ReactiveFlags, ReactiveNode;
import 'package:flutter/widgets.dart';

/// A stateless widget whose synchronous [build] reads are tracked.
abstract class TrackedWidget extends StatelessWidget {
  const TrackedWidget({super.key});

  @override
  TrackedStatelessElement createElement() => TrackedStatelessElement(this);
}

/// A stateful widget whose [State.build] reads are tracked.
abstract class TrackedStatefulWidget extends StatefulWidget {
  const TrackedStatefulWidget({super.key});

  @override
  TrackedStatefulElement createElement() => TrackedStatefulElement(this);
}

/// A small tracked boundary for a subtree of an otherwise ordinary widget.
class TrackedBuilder extends StatelessWidget {
  const TrackedBuilder({super.key, required this.builder})
    : child = null,
      childBuilder = null,
      assert(builder != null);

  /// Creates a tracked builder with a normal [WidgetBuilder].
  const TrackedBuilder.child({
    super.key,
    required this.child,
    required TransitionBuilder builder,
  }) : builder = null,
       childBuilder = builder;

  final WidgetBuilder? builder;
  final Widget? child;
  final TransitionBuilder? childBuilder;

  @override
  TrackedBuilderElement createElement() => TrackedBuilderElement(this);

  @override
  Widget build(BuildContext context) =>
      builder?.call(context) ?? childBuilder!(context, child);
}

mixin _Tracking on ComponentElement {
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
      if (mounted) markNeedsBuild();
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

  void disposeTracking() => stop(_subscriber);
}

/// Element implementation used by [TrackedWidget].
class TrackedStatelessElement extends StatelessElement with _Tracking {
  TrackedStatelessElement(super.widget);

  @override
  Widget build() {
    Widget? result;
    track(() => result = super.build());
    return result!;
  }

  @override
  void unmount() {
    disposeTracking();
    super.unmount();
  }
}

/// Element implementation used by [TrackedStatefulWidget].
class TrackedStatefulElement extends StatefulElement with _Tracking {
  TrackedStatefulElement(super.widget);

  @override
  Widget build() {
    Widget? result;
    track(() => result = super.build());
    return result!;
  }

  @override
  void unmount() {
    disposeTracking();
    super.unmount();
  }
}

/// Element implementation used by [TrackedBuilder].
class TrackedBuilderElement extends StatelessElement with _Tracking {
  TrackedBuilderElement(super.widget);

  @override
  Widget build() {
    Widget? result;
    track(() => result = super.build());
    return result!;
  }

  @override
  void unmount() {
    disposeTracking();
    super.unmount();
  }
}
