import 'package:alien_signals/preset.dart' show SignalNode;
import 'package:alien_signals/alien_signals.dart' show Signal;
import 'package:alien_signals/system.dart' show Link, ReactiveFlags;

import 'async_state.dart';

/// A published async state node that participates in Alien Signals' graph.
final class ObservableAsyncState<T> extends SignalNode<AsyncState<T>>
    implements Signal<AsyncState<T>> {
  ObservableAsyncState(
    AsyncState<T> initial, {
    required this.onObserversChanged,
  }) : super(
         flags: ReactiveFlags.mutable,
         currentValue: initial,
         pendingValue: initial,
       );

  /// Called when the node changes between zero and one-or-more subscribers.
  final void Function(bool hasObservers) onObserversChanged;

  @override
  AsyncState<T> call() => get();

  Link? _subscribers;

  @override
  Link? get subs => _subscribers;

  @override
  set subs(Link? value) {
    final hadObservers = _subscribers != null;
    _subscribers = value;
    final hasObservers = value != null;
    if (hadObservers != hasObservers) onObserversChanged(hasObservers);
  }
}
