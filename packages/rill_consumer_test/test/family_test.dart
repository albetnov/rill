import 'package:rill/rill.dart';
import 'package:test/test.dart';

void main() {
  test('public family factories preserve typed records and key equality', () {
    final users = source.family<({int tenant, int user}), String>(
      (key) => '${key.tenant}/${key.user}',
    );
    final user = users((tenant: 4, user: 9));
    expect(users((tenant: 4, user: 9)), same(user));

    final feeds = source.streamFamily<String, int>(
      (_) => const Stream<int>.empty(),
    );
    expect(feeds('room'), same(feeds('room')));

    final profiles = resource
        .family<
          String,
          String,
          ({
            AsyncAction<String, String> rename,
            AsyncAction<int, String> setAge,
          })
        >(
          (key) => resource(
            source: source(() => key),
            actions: (bind) => (
              rename: bind<String, String>(
                (name) => name,
                affect: unchanged<String, String, String>(),
              ),
              setAge: bind<int, String>(
                (age) => '$key:$age',
                affect: unchanged<String, int, String>(),
              ),
            ),
          ),
        );
    final profile = profiles('me');
    expect(profile.actions.rename, isA<AsyncAction<String, String>>());
    expect(profile.actions.setAge, isA<AsyncAction<int, String>>());

    users.dispose();
    feeds.dispose();
    profiles.dispose();
  });
}
