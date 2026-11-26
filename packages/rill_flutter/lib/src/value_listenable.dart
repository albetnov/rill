import 'package:alien_signals/alien_signals.dart' show Effect, effect;
import 'package:flutter/foundation.dart';
import 'package:rill/rill.dart' show AsyncAction, AsyncSource, AsyncState;

final Expando<Object> _adapters = Expando<Object>('rill source listenables');

/// Converts a source into a lazily observed [ValueListenable].
///
/// The returned adapter is stable for the lifetime of this source handle. It
/// starts observing on the first listener and releases observation on the last.
extension AsyncSourceValueListenable<T> on AsyncSource<T> {
  /// Returns the stable adapter for this source handle.
  ValueListenable<AsyncState<T>> asValueListenable() => _forHandle(this, call);
}

/// Exposes action state without making observation execute the action.
extension AsyncActionValueListenable<I, O> on AsyncAction<I, O> {
  /// Returns the stable adapter for this action handle.
  ValueListenable<AsyncState<O>> asValueListenable() => _forHandle(this, call);
}

ValueListenable<AsyncState<T>> _forHandle<T>(
  Object handle,
  AsyncState<T> Function() read,
) {
  final cached = _adapters[handle];
  if (cached != null) return cached as ValueListenable<AsyncState<T>>;
  final adapter = _HandleListenable<T>(read);
  _adapters[handle] = adapter;
  return adapter;
}

class _HandleListenable<T> extends ChangeNotifier
    implements ValueListenable<AsyncState<T>> {
  _HandleListenable(this._read);

  final AsyncState<T> Function() _read;
  Effect? _stopEffect;
  AsyncState<T> _value = AsyncState<T>();

  @override
  AsyncState<T> get value => _value;

  @override
  void addListener(VoidCallback listener) {
    final wasEmpty = !hasListeners;
    super.addListener(listener);
    if (wasEmpty) _start();
  }

  @override
  void removeListener(VoidCallback listener) {
    super.removeListener(listener);
    if (!hasListeners) _stop();
  }

  void _start() {
    _stopEffect = effect(() {
      final next = _read();
      if (!identical(next, _value)) {
        _value = next;
        notifyListeners();
      }
    });
  }

  void _stop() {
    _stopEffect?.call();
    _stopEffect = null;
  }

  @override
  void dispose() {
    _stop();
    super.dispose();
  }
}
