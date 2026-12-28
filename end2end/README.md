# End-to-end tests of dalgo

End-to-end tests are using [Firebase Local Emulator Suite](https://firebase.google.com/docs/emulator-suite).

## Source code

End-to-end tests are initialized at [e2e_test.go](e2e_test.go).

Install a Java runtime supported by the Firestore emulator. The tests use the
newest Firestore emulator JAR in the Firebase cache. With an empty cache they
use `firebase setup:emulators:firestore` to download it. Set
`FIRESTORE_EMULATOR_BINARY_PATH` to select an installed JAR explicitly.

Each test runs its own Java process with a disposable demo project and loopback
ports for Firestore and its WebSocket. On Unix, cleanup requests graceful
shutdown, then terminates any remaining processes in the test's own group.

