import 'dart:async';

import 'package:alien_signals/preset.dart'
    show EffectNode, cycle, link, purgeDeps, setActiveSub, stop;
import 'package:alien_signals/system.dart' show ReactiveFlags, ReactiveNode;
import 'package:flutter/widgets.dart';

part 'alien_signals_build_tracker.dart';

/// A stateless widget whose synchronous [build] reads are tracked.
abstract class TrackedWidget extends StatelessWidget {
  const TrackedWidget({super.key});

  @override
  StatelessElement createElement() => _TrackedStatelessElement(this);
}

/// A stateful widget whose [State.build] reads are tracked.
abstract class TrackedStatefulWidget extends StatefulWidget {
  const TrackedStatefulWidget({super.key});

  @override
  StatefulElement createElement() => _TrackedStatefulElement(this);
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
  StatelessElement createElement() => _TrackedBuilderElement(this);

  @override
  Widget build(BuildContext context) =>
      builder?.call(context) ?? childBuilder!(context, child);
}

class _TrackedStatelessElement extends StatelessElement {
  _TrackedStatelessElement(super.widget);

  late final _AlienSignalsBuildTracker _tracker = _AlienSignalsBuildTracker(
    this,
  );

  @override
  Widget build() {
    Widget? result;
    _tracker.track(() => result = super.build());
    return result!;
  }

  @override
  void unmount() {
    _tracker.dispose();
    super.unmount();
  }
}

class _TrackedStatefulElement extends StatefulElement {
  _TrackedStatefulElement(super.widget);

  late final _AlienSignalsBuildTracker _tracker = _AlienSignalsBuildTracker(
    this,
  );

  @override
  Widget build() {
    Widget? result;
    _tracker.track(() => result = super.build());
    return result!;
  }

  @override
  void unmount() {
    _tracker.dispose();
    super.unmount();
  }
}

class _TrackedBuilderElement extends StatelessElement {
  _TrackedBuilderElement(super.widget);

  late final _AlienSignalsBuildTracker _tracker = _AlienSignalsBuildTracker(
    this,
  );

  @override
  Widget build() {
    Widget? result;
    _tracker.track(() => result = super.build());
    return result!;
  }

  @override
  void unmount() {
    _tracker.dispose();
    super.unmount();
  }
}
